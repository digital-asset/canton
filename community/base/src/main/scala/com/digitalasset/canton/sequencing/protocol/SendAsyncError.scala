// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.sequencing.protocol

import cats.syntax.eq.*
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.networking.grpc.GrpcError
import com.digitalasset.canton.networking.grpc.GrpcError.GrpcRequestRefusedByServer
import com.digitalasset.canton.synchronizer.sequencer.errors.SequencerError.ExceededMaxSequencingTime

/** Synchronous error returned by a sequencer. */
sealed trait SendAsyncError extends PrettyPrintingFromCompanion {

  protected val message: String

  /** One line summary based on decoded error code if it exists */
  def shortMessage: String

  override def prettyCompanion: PrettyPrintingCompanion[SendAsyncError] = SendAsyncError

  /** The Sequencer is overloaded and declined to handle the request */
  def isOverload: Boolean

  def isMaxSequencingTimeTooFar: Boolean

  /** The max sequencing time has elapsed and the request was refused */
  def hasMaxSequencingTimeElapsed: Boolean

}

object SendAsyncError extends PrettyPrintingCompanion[SendAsyncError] {
  override protected val pretty: Pretty[SendAsyncError] = prettyOfClass(
    unnamedParam(_.message.unquoted)
  )

  /** Implementation of [[SendAsyncError]]s for gRPC transports */
  final case class SendAsyncErrorGrpc(error: GrpcError) extends SendAsyncError {
    override val message: String = error.toString

    override def shortMessage: String =
      error.decodedCantonError
        .map(c => c.code.toMsg(c.cause, c.correlationId, limit = None))
        .getOrElse(message)

    override def isOverload: Boolean = error match {
      case _: GrpcRequestRefusedByServer =>
        error.decodedCantonError.exists { decoded =>
          decoded.code.id === SequencerErrors.Overloaded.id
        }
      case _ => false
    }

    /** The max sequencing time has elapsed and the request was refused */
    override def hasMaxSequencingTimeElapsed: Boolean = error match {
      case _: GrpcRequestRefusedByServer =>
        error.decodedCantonError.exists { decoded =>
          decoded.code.id === ExceededMaxSequencingTime.id
        }
      case _ => false
    }

    override def isMaxSequencingTimeTooFar: Boolean = error match {
      case _: GrpcRequestRefusedByServer =>
        error.decodedCantonError.exists { decoded =>
          decoded.code.id === SequencerErrors.MaxSequencingTimeTooFar.id
        }
      case _ => false
    }

  }

  /** Implementation of [[SendAsyncError]]s for direct transports */
  final case class SendAsyncErrorDirect(override val message: String) extends SendAsyncError {

    override def shortMessage: String = message

    override def isOverload: Boolean = false

    override def hasMaxSequencingTimeElapsed: Boolean =
      message.contains(ExceededMaxSequencingTime.id)

    // Only used for amplification, but direct sequencer transport doesn't use amplification
    override def isMaxSequencingTimeTooFar: Boolean = false

  }
}
