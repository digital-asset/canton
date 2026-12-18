// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.server

import com.daml.metrics.api.MetricHandle.Gauge.{CloseableGauge, SimpleCloseableGauge}
import com.daml.metrics.api.MetricQualification.Saturation
import com.daml.metrics.api.noop.NoOpMetricsFactory
import com.daml.metrics.api.{MetricInfo, MetricName, MetricsContext}
import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.lifecycle.ShutdownFailedException
import org.scalatest.wordspec.AnyWordSpec

import java.util.concurrent.atomic.AtomicInteger

class GaugeTrackingMetricsFactoryTest extends AnyWordSpec with BaseTest {

  private val gaugeInfo = MetricInfo(MetricName("test_gauge"), "a gauge", Saturation)

  "GaugeTrackingMetricsFactory" should {

    "close the closeable gauges it handed out" in {
      val closed = new AtomicInteger()
      val delegate = new NoOpMetricsFactory {
        override def closeableGaugeWithSupplier[T](
            info: MetricInfo,
            gaugeSupplier: () => T,
        )(implicit metricsContext: MetricsContext): CloseableGauge =
          SimpleCloseableGauge(info, () => closed.incrementAndGet().discard)
      }
      val factory = new GaugeTrackingMetricsFactory(delegate, logger)

      factory.closeableGaugeWithSupplier(gaugeInfo, () => 1L)(MetricsContext.Empty).discard
      factory.closeableGaugeWithSupplier(gaugeInfo, () => 2L)(MetricsContext.Empty).discard
      closed.get() shouldBe 0

      factory.close()
      closed.get() shouldBe 2

      // closing twice must not close the same gauge again
      factory.close()
      closed.get() shouldBe 2
    }

    "close the remaining gauges when one of them throws" in {
      val closed = new AtomicInteger()
      val delegate = new NoOpMetricsFactory {
        override def closeableGaugeWithSupplier[T](
            info: MetricInfo,
            gaugeSupplier: () => T,
        )(implicit metricsContext: MetricsContext): CloseableGauge =
          SimpleCloseableGauge(
            info,
            () =>
              if (closed.incrementAndGet() == 1) throw new RuntimeException("cannot close this one"),
          )
      }
      val factory = new GaugeTrackingMetricsFactory(delegate, logger)

      (1 to 3).foreach(i =>
        factory.closeableGaugeWithSupplier(gaugeInfo, () => i.toLong)(MetricsContext.Empty).discard
      )

      // every gauge is closed and the failure is reported, rather than the first failure
      // stranding the gauges after it
      loggerFactory.suppressWarningsAndErrors(
        intercept[ShutdownFailedException](factory.close())
      )
      closed.get() shouldBe 3
    }
  }
}
