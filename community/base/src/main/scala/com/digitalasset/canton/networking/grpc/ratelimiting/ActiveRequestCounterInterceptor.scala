// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.networking.grpc.ratelimiting

import com.daml.metrics.api.MetricHandle.Gauge
import com.daml.metrics.api.MetricsContext
import com.daml.metrics.grpc.DamlGrpcServerMetrics
import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.networking.grpc.ratelimiting.ActiveRequestCounterInterceptor.Limited
import com.digitalasset.canton.networking.grpc.ratelimiting.LimitResult.FullMethodName
import com.digitalasset.canton.networking.grpc.{CantonGrpcUtil, GrpcAddressHelper}
import com.digitalasset.canton.tracing.{TraceContext, TraceContextGrpc}
import com.digitalasset.canton.util.TryUtil
import com.digitalasset.canton.util.TryUtil.ForFailedOps
import io.grpc.*
import io.grpc.ForwardingServerCallListener.SimpleForwardingServerCallListener
import org.slf4j.LoggerFactory

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}

/** Count and enforce limit for selected endpoints
  *
  * Works for both, streams and requests. Limits the number of pending requests. For each enforced
  * method, the count and limits are reported as metrics.
  *
  * @param api
  *   The API name for metrics labelling and ensuring that the metric counts don't conflict
  * @param warnOnUnconfiguredLimits
  *   if true, then each method without a configured limit will be logged as warning
  */
class ActiveRequestCounterInterceptor(
    api: String,
    initialLimits: Map[FullMethodName, NonNegativeInt],
    warnOnUnconfiguredLimits: Boolean,
    maxLoggingRatePerSecond: NonNegativeInt,
    metrics: DamlGrpcServerMetrics,
    val loggerFactory: NamedLoggerFactory,
) extends ServerInterceptor
    with NamedLogging {

  private val notified = new AtomicReference[Set[FullMethodName]](Set.empty)
  private val limits = new AtomicReference[Map[FullMethodName, Limited]](Map.empty)
  // Cache to hold the static, pre-calculated (Status, Metadata) pair for each method
  private val cachedRejectionResponses =
    new ConcurrentHashMap[FullMethodName, (io.grpc.Status, io.grpc.Metadata)]()
  initialLimits.foreach { case (method, limit) =>
    updateLimits(method, Some(limit))
  }

  def updateLimits(key: FullMethodName, newLimit: Option[NonNegativeInt]): Unit = {
    logger.info(s"Setting limit of $key to $newLimit")(TraceContext.empty)
    limits
      .updateAndGet(
        _.updatedWith(key)(cur =>
          newLimit.map { limit =>
            cur.fold {
              // reset counters when creating a new limit
              val (active, limitGauge) = metrics.getActiveAndLimitGauge(api, key)
              active.updateValue(0)
              limitGauge.updateValue(limit.value)
              Limited(new AtomicInteger(0), active, limitGauge, metrics.mkContext(api, key))
            } { cur =>
              cur.limitGauge.updateValue(limit.value)
              cur
            }
          }
        )
      )
      .discard
  }

  override def interceptCall[ReqT, RespT](
      call: ServerCall[ReqT, RespT],
      headers: Metadata,
      next: ServerCallHandler[ReqT, RespT],
  ): ServerCall.Listener[ReqT] = {

    val fullMethodName = call.getMethodDescriptor.getFullMethodName
    val result = check(fullMethodName)

    result match {
      // accept if not monitored
      case None =>
        next.startCall(call, headers)
      // monitor completion if monitored and under limit
      case Some((true, limit)) =>
        try {
          val delegate = next.startCall(call, headers)
          new OnCloseCallListener(
            delegate,
            runOnceOnTermination = () => limit.adjust(-1).discard,
          )
        } catch {
          case ex: Throwable =>
            // decrement if we failed to construct the listener because next.startCall failed
            limit.adjust(-1).discard
            throw ex
        }
      // reject if over limit
      case Some((false, limit)) =>
        // Note: ip may contain a leading '/' if extracted from a direct gRPC connection,
        // because of the behaviour of java.net.INetSocketAddress.toString
        val ip = GrpcAddressHelper.extractClientIP(call, headers)

        // Trigger the server-side logging with the correct ip address
        errorFactory(fullMethodName, ip)(
          TraceContextGrpc.fromGrpcContextOrNew("ActiveRequestCounterInterceptor")
        )
        // increment the rejections
        metrics.rejections.inc()(limit.metricsContext)

        // Retrieve (or, if first time, compute) the cached rejection error
        val (grpcStatus, trailers) = cachedRejectionResponses.computeIfAbsent(
          fullMethodName,
          { _ =>
            // Use an empty trace context to prevent injecting the first rejected caller's Trace ID
            // into the globally cached gRPC trailers.
            implicit val traceContext: TraceContext = TraceContext.empty
            // we create a dummy error with "redacted-ip" ip address.
            // We use the very first `error` object we see so that the stack
            // trace is filled exactly once and not for every request.
            // With this trick, we avoid expensive stack trace filling operations caused by
            // ErrorCode.asGrpcError which calls StatusProto.toStatusRuntimeException(status).
            val sanitizedError = CantonGrpcUtil.GrpcErrors.Overloaded
              .TooManyConcurrentRequests(fullMethodName, "redacted-ip")
              .toCantonRpcError

            val ex = sanitizedError.asGrpcError
            (ex.getStatus, ex.getTrailers)
          },
        )
        call.close(grpcStatus, trailers)
        new ServerCall.Listener[ReqT]() {}
    }

  }

  // System.nanoTime() uses a fixed but arbitrary origin time, possibly in the future, so values may be negative.
  // So, it is critical to initialize properly so that the difference reflects the time elapsed.
  private val logFrequency = new AtomicReference[(Double, Long)]((0.0, System.nanoTime()))
  private val logSuspended = new AtomicBoolean(false)

  // Implements a Leaky Bucket algorithm for log suppression.
  // TODO(#39634) extract this into a shared helper, IpAwareRateLimitInterceptor.logRejection has
  //  the same bucket
  private[ratelimiting] def errorFactory(methodName: FullMethodName, ip: String)(implicit
      traceContext: TraceContext
  ): Unit = if (maxLoggingRatePerSecond.value > 0) {
    // A rate of zero means that no rejection is logged at all. The leaky bucket below cannot
    // express that: its cap would be -1, every count would stay below the rate, and so every
    // single rejection would be logged.
    val err = CantonGrpcUtil.GrpcErrors.Overloaded
      .TooManyConcurrentRequests(methodName, ip)
    val (count, _) = logFrequency.updateAndGet { case (count, lastLogged) =>
      val newLastLogged = System.nanoTime()

      // Set a max cap for the count to ensure that logs are not silenced for more than 5 minutes
      // (the minimum recovery time after a log count of C_T is given by
      // (1 + C_T - maxLoggingRatePerSecond)/maxLoggingRatePerSecond).
      // For maxLoggingRatePerSecond = 10, countCap= 3009
      val countCap =
        (5.0 * 60.0 * maxLoggingRatePerSecond.value.toDouble) + maxLoggingRatePerSecond.value.toDouble - 1.0

      // number of "leaked" or "drained" logs in the elapsed time
      val drainAmount = (maxLoggingRatePerSecond.value / 1e9) * (newLastLogged - lastLogged)

      // remaining level (capped at 0)
      val levelAfterDrain = Math.max(0.0, count - drainAmount)

      // add 1 to the count corresponding to the present request
      // and cap the count value at countCap
      val newCount = Math.min(1.0 + levelAfterDrain, countCap)

      (newCount, newLastLogged)
    }
    val suspendLogs = count > maxLoggingRatePerSecond.value
    if (suspendLogs && !logSuspended.getAndSet(true)) {
      err.log()
      logger.warn(
        s"Suspending detailed overload logging for excessive rejections until rate drops below $maxLoggingRatePerSecond"
      )
    } else if (count <= maxLoggingRatePerSecond.value) {
      logSuspended.set(false)
      err.log()
    }
  }

  /** check if limit has been reached for the given method
    *
    * @return
    *   returns None if the method is not monitored. otherwise returns a tuple where the first
    *   element indicates if the request is accepted and the second element is the limit object for
    *   further adjustments
    */
  private def check(methodName: FullMethodName): Option[(Boolean, Limited)] =
    limits.get().get(methodName) match {
      case Some(limit) =>
        val current = limit.adjust(+1)
        // reject if we are already at capacity
        if (current > limit.enforcedLimit) {
          limit.adjust(-1).discard
          Some((false, limit))
        } else {
          Some((true, limit))
        }
      case None =>
        if (
          !notified.get().contains(methodName) && !RateLimitingInterceptor.doNotLimit.contains(
            methodName
          )
        ) {
          val setBeforeUpdate = notified.getAndUpdate(_ + methodName)
          if (!setBeforeUpdate.contains(methodName)) {
            val msg = s"No upper active stream limit configured for $methodName"
            val tc = TraceContextGrpc.fromGrpcContextOrNew("ActiveRequestCounterInterceptor")
            if (warnOnUnconfiguredLimits)
              logger.warn(msg)(tc)
            else
              logger.info(msg)(tc)
          }
        }
        None
    }

  private class OnCloseCallListener[RespT](
      delegate: ServerCall.Listener[RespT],
      runOnceOnTermination: () => Unit,
  ) extends SimpleForwardingServerCallListener[RespT](delegate) {

    private val logger = LoggerFactory.getLogger(getClass)
    private val onTerminationCalled = new AtomicBoolean()

    private def runOnClose(): Unit =
      if (onTerminationCalled.compareAndSet(false, true)) {
        TryUtil
          .tryCatchAll(runOnceOnTermination())
          .forFailed(logger.warn(s"Exception calling onClose method", _))
      }

    override def onCancel(): Unit = {
      runOnClose()
      super.onCancel()
    }

    override def onComplete(): Unit = {
      runOnClose()
      super.onComplete()
    }

  }

}

object ActiveRequestCounterInterceptor {
  private final case class Limited(
      active: AtomicInteger,
      activeGauge: Gauge[Int],
      limitGauge: Gauge[Int],
      metricsContext: MetricsContext,
  ) {
    def enforcedLimit: Int = limitGauge.getValue
    def adjust(delta: Int): Int = {
      // Note: a race condition between threads executing the below two actions can lead to
      // small and temporary inaccuracies in the monitoring dashboard.
      val newActive = active.updateAndGet(_ + delta)
      activeGauge.updateValue(newActive)
      newActive
    }

  }
}
