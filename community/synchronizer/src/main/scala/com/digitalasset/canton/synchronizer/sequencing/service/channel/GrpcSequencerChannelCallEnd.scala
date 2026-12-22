// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencing.service.channel

import com.digitalasset.canton.discard.Implicits.DiscardOps
import io.grpc.*

import scala.concurrent.{Future, Promise}

/** Tells the sequencer channel service when gRPC has ended a call.
  *
  * Closing a call does not end it: gRPC ends a call only after it has sent the call's responses. So
  * the channel pool holds a call's slot until gRPC has ended the call, and its limits cover the
  * memory of all calls.
  */
private[synchronizer] object GrpcSequencerChannelCallEnd {

  private[channel] val Key: Context.Key[Future[Unit]] =
    Context.key("canton-sequencer-channel-call-end")

  /** Completes once gRPC has ended the current call. `None` if the [[Interceptor]] does not
    * intercept the current call.
    */
  def current(): Option[Future[Unit]] = Option(Key.get())

  /** Must intercept every call of the sequencer channel service. */
  final class Interceptor extends ServerInterceptor {
    override def interceptCall[ReqT, RespT](
        call: ServerCall[ReqT, RespT],
        headers: Metadata,
        next: ServerCallHandler[ReqT, RespT],
    ): ServerCall.Listener[ReqT] = {
      val ended = Promise[Unit]()
      val listener =
        Contexts.interceptCall(Context.current().withValue(Key, ended.future), call, headers, next)
      // gRPC calls exactly one of these, once it has ended the call
      new ForwardingServerCallListener.SimpleForwardingServerCallListener[ReqT](listener) {
        override def onComplete(): Unit =
          try super.onComplete()
          finally ended.trySuccess(()).discard

        override def onCancel(): Unit =
          try super.onCancel()
          finally ended.trySuccess(()).discard
      }
    }
  }
}
