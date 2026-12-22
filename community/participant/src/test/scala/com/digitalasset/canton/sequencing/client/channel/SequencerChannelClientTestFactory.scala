// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.sequencing.client.channel

import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.crypto.SynchronizerCryptoClient
import com.digitalasset.canton.logging.NamedLoggerFactory
import com.digitalasset.canton.protocol.StaticSynchronizerParameters
import com.digitalasset.canton.sequencing.client.transports.GrpcSequencerClientAuth
import com.digitalasset.canton.topology.{Member, SequencerId}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.nonempty.NonEmpty
import io.grpc.ManagedChannel

import scala.concurrent.ExecutionContext

/** Builds a real channel client over test-controlled gRPC channels. */
object SequencerChannelClientTestFactory {
  def create(
      member: Member,
      sequencerId: SequencerId,
      channel: ManagedChannel,
      auth: GrpcSequencerClientAuth,
      crypto: SynchronizerCryptoClient,
      parameters: StaticSynchronizerParameters,
      timeouts: ProcessingTimeout,
      loggerFactory: NamedLoggerFactory,
  )(implicit ec: ExecutionContext, traceContext: TraceContext): SequencerChannelClient =
    createForSequencers(
      member,
      NonEmpty(Map, sequencerId -> channel),
      auth,
      crypto,
      parameters,
      timeouts,
      loggerFactory,
    )

  /** Builds a channel client with one transport per sequencer, each over its own gRPC channel. */
  def createForSequencers(
      member: Member,
      channels: NonEmpty[Map[SequencerId, ManagedChannel]],
      auth: GrpcSequencerClientAuth,
      crypto: SynchronizerCryptoClient,
      parameters: StaticSynchronizerParameters,
      timeouts: ProcessingTimeout,
      loggerFactory: NamedLoggerFactory,
  )(implicit ec: ExecutionContext, traceContext: TraceContext): SequencerChannelClient =
    new SequencerChannelClient(
      member,
      new SequencerChannelClientState(
        channels.map { case (sequencerId, channel) =>
          sequencerId -> new SequencerChannelClientTransport(
            channel,
            auth,
            timeouts,
            loggerFactory,
          )
        }.toMap,
        timeouts,
        loggerFactory,
      ),
      crypto,
      parameters,
      timeouts,
      loggerFactory,
    )
}
