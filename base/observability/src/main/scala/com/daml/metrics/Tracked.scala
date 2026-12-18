// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.daml.metrics

import com.daml.metrics.api.MetricHandle.{Counter, Meter}
import com.daml.metrics.api.MetricsContext
import com.daml.metrics.api.MetricsContext.withEmptyMetricsContext

import scala.concurrent.{ExecutionContext, Future}

object Tracked {

  def value[T](counter: Counter, value: => T): T = withEmptyMetricsContext {
    implicit metricContext =>
      counter.inc()
      val result = value
      counter.dec()
      result
  }

  @SuppressWarnings(
    Array("com.digitalasset.canton.GlobalExecutionContext", "com.digitalasset.canton.FutureAndThen")
  ) // this module does not depend on executors (DirectExecutionContext)
  def future[T](counter: Counter, future: => Future[T]): Future[T] = {
    counter.inc()
    future.andThen { case _ => counter.dec() }(ExecutionContext.parasitic)
  }

  @SuppressWarnings(
    Array("com.digitalasset.canton.GlobalExecutionContext", "com.digitalasset.canton.FutureAndThen")
  ) // this module does not depend on executors (DirectExecutionContext)
  def future[T](startMeter: Meter, completedMeter: Meter, future: => Future[T])(implicit
      metricsContext: MetricsContext
  ): Future[T] = {
    startMeter.mark()
    completedMeter.mark(0)
    future.andThen { case _ => completedMeter.mark() }(
      ExecutionContext.parasitic
    )
  }
}
