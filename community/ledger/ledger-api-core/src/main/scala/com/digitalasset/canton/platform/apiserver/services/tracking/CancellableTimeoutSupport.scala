// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.apiserver.services.tracking

import com.daml.ledger.resources.ResourceOwner
import com.digitalasset.canton.concurrent.Threading
import com.digitalasset.canton.config
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.tracing.TraceContext

import java.util.concurrent.{ScheduledExecutorService, TimeUnit}
import scala.concurrent.Promise
import scala.util.Try
import scala.util.control.NonFatal

trait CancellableTimeoutSupport {
  def scheduleOnce[T](
      duration: config.NonNegativeFiniteDuration,
      promise: Promise[T],
      onTimeout: => Try[T],
  )(implicit traceContext: TraceContext): AutoCloseable
}

object CancellableTimeoutSupport {
  def owner(
      timerThreadName: String,
      loggerFactory: NamedLoggerFactory,
  ): ResourceOwner[CancellableTimeoutSupport] =
    ResourceOwner
      .forExecutorService(() => newScheduler(timerThreadName, loggerFactory))
      .map(new CancellableTimeoutSupportImpl(_, loggerFactory))

  /** Creates a scheduler that removes cancelled timeouts from its queue immediately. Without this,
    * every cancelled timeout stays in memory until its (possibly client-controlled) deadline.
    */
  private[tracking] def newScheduler(
      threadName: String,
      loggerFactory: NamedLoggerFactory,
  ): ScheduledExecutorService =
    Threading.singleThreadScheduledExecutor(
      threadName,
      loggerFactory.getLogger(classOf[CancellableTimeoutSupport]),
      removeOnCancel = true,
    )
}

private[tracking] class CancellableTimeoutSupportImpl(
    scheduler: ScheduledExecutorService,
    val loggerFactory: NamedLoggerFactory,
) extends CancellableTimeoutSupport
    with NamedLogging {
  override def scheduleOnce[T](
      duration: config.NonNegativeFiniteDuration,
      promise: Promise[T],
      onTimeout: => Try[T],
  )(implicit traceContext: TraceContext): AutoCloseable = {
    val timeoutTask: Runnable = () =>
      try {
        promise.tryComplete(onTimeout).discard
      } catch {
        case NonFatal(e) =>
          val exceptionMessage =
            "Exception thrown in complete. Resources might have not been appropriately cleaned"
          logger.error(exceptionMessage, e)
      }
    val scheduled =
      scheduler.schedule(timeoutTask, duration.underlying.toMillis, TimeUnit.MILLISECONDS)
    () => scheduled.cancel(false).discard
  }
}
