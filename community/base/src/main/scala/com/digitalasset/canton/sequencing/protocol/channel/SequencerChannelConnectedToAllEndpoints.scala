// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.sequencing.protocol.channel

import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.sequencer.api.v30
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.version.*

/** @param maxRequestSize
  *   Largest serialized channel request, in bytes, that the sequencer accepts on the channel.
  */
final case class SequencerChannelConnectedToAllEndpoints(maxRequestSize: NonNegativeInt)(
    override val representativeProtocolVersion: RepresentativeProtocolVersion[
      SequencerChannelConnectedToAllEndpoints.type
    ]
) extends HasProtocolVersionedWrapper[SequencerChannelConnectedToAllEndpoints] {
  @transient override protected lazy val companionObj
      : SequencerChannelConnectedToAllEndpoints.type =
    SequencerChannelConnectedToAllEndpoints

  def toProtoV30: v30.SequencerChannelConnectedToAllEndpoints =
    v30.SequencerChannelConnectedToAllEndpoints(maxRequestSize.unwrap)
}

object SequencerChannelConnectedToAllEndpoints
    extends VersioningCompanion[SequencerChannelConnectedToAllEndpoints] {
  override val name: String = "SequencerChannelConnectedToAllEndpoints"

  val versioningTable: VersioningTable = VersioningTable(
    ProtoVersion(-1) -> UnsupportedProtoCodec(),
    ProtoVersion(30) -> VersionedProtoCodec(ProtocolVersion.v38)(
      v30.SequencerChannelConnectedToAllEndpoints
    )(
      supportedProtoVersion(_)(fromProtoV30),
      _.toProtoV30,
    ),
  )

  def apply(
      maxRequestSize: NonNegativeInt,
      protocolVersion: ProtocolVersion,
  ): SequencerChannelConnectedToAllEndpoints =
    SequencerChannelConnectedToAllEndpoints(maxRequestSize)(
      protocolVersionRepresentativeFor(protocolVersion)
    )

  def fromProtoV30(
      sequencerChannelConnectedToAllEndpointsP: v30.SequencerChannelConnectedToAllEndpoints
  ): ParsingResult[SequencerChannelConnectedToAllEndpoints] = {
    val v30.SequencerChannelConnectedToAllEndpoints(maxRequestSizeP) =
      sequencerChannelConnectedToAllEndpointsP
    for {
      maxRequestSize <- ProtoConverter
        .parsePositiveInt("max_request_size", maxRequestSizeP)
        .map(_.toNonNegative)
      rpv <- protocolVersionRepresentativeFor(ProtoVersion(30))
    } yield SequencerChannelConnectedToAllEndpoints(maxRequestSize)(rpv)
  }
}
