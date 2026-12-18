// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules

import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.BftNodeId
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.{
  Env,
  Module,
  ModuleRef,
}
import com.digitalasset.canton.synchronizer.sequencing.sequencer.bftordering.v30.BftOrderingMessage
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.validation.ProtoValidation
import com.digitalasset.canton.version.{ProtocolVersion, ProtocolVersionValidation}

trait P2PNetworkIn[E <: Env[E]] extends Module[E, BftOrderingMessage] {
  def availability: ModuleRef[Availability.Message[E]]
  def consensus: ModuleRef[Consensus.Message[E]]
}

object P2PNetworkIn {

  /** Parses the ordering metadata, i.e. the fields that both the gRPC receiver and the P2P network
    * input module need before they can process the message.
    */
  def parseOrderingMetadata(
      pvv: ProtocolVersionValidation,
      message: BftOrderingMessage,
  ): ParsingResult[(BftNodeId, TraceContext)] =
    for {
      sentBy <- ProtoValidation
        .validateAfter(
          message.sentBy,
          "BftOrderingMessage.sentBy",
          pvv,
          ProtocolVersion.v38,
        )
        .map(BftNodeId(_))
      traceParent <- ProtoValidation
        .validateAfter(
          message.traceContext,
          "BftOrderingMessage.traceContext",
          pvv,
          ProtocolVersion.v38,
        )
    } yield sentBy -> TraceContext.fromW3CTraceParent(traceParent)
}
