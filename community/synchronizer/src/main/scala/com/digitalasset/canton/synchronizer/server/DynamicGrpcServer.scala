// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.server

import com.daml.metrics.api.MetricHandle.Gauge.CloseableGauge
import com.daml.metrics.api.MetricHandle.LabeledMetricsFactory
import com.daml.metrics.api.{MetricHandle, MetricInfo, MetricsContext}
import com.daml.metrics.grpc.DamlGrpcServerMetrics
import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.environment.HasGeneralCantonNodeParameters
import com.digitalasset.canton.health.{
  DependenciesHealthService,
  GrpcHealthReporter,
  ServiceHealthStatusManager,
}
import com.digitalasset.canton.lifecycle.LifeCycle
import com.digitalasset.canton.lifecycle.LifeCycle.CloseableServer
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging, TracedLogger}
import com.digitalasset.canton.metrics.RateLimitMetrics
import com.digitalasset.canton.networking.grpc.CantonServerBuilder
import com.digitalasset.canton.networking.grpc.ratelimiting.{
  ActiveRequestCounterInterceptor,
  IpAwareRateLimitInterceptor,
}
import com.digitalasset.canton.protocol.SynchronizerParameters.MaxRequestSize
import com.digitalasset.canton.synchronizer.config.PublicServerConfig
import com.digitalasset.canton.synchronizer.sequencer.SequencerRuntime
import com.google.common.annotations.VisibleForTesting
import io.grpc.protobuf.services.ProtoReflectionServiceV1

import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.ExecutionContextExecutorService

/** Creates a dynamic public server to which services can be added at a later time, while providing
  * a gRPC health service from the start. This is useful to bring up the sequencer node endpoint
  * with health service, prior to being initialized.
  */
class DynamicGrpcServer(
    val loggerFactory: NamedLoggerFactory,
    maxRequestSize: MaxRequestSize,
    nodeParameters: HasGeneralCantonNodeParameters,
    serverConfig: PublicServerConfig,
    grpcMetrics: DamlGrpcServerMetrics,
    openTelemetryMetricsFactory: LabeledMetricsFactory,
    grpcHealthReporter: GrpcHealthReporter,
    healthService: DependenciesHealthService,
)(implicit executionContext: ExecutionContextExecutorService)
    extends NamedLogging {
  private lazy val grpcHealthManager =
    ServiceHealthStatusManager(
      "Health API",
      new io.grpc.protobuf.services.HealthStatusManager(),
      Set(healthService),
    )

  grpcHealthReporter.registerHealthManager(grpcHealthManager)

  // Upon initialization, register all gRPC services into their dynamic slot
  def initialize(runtime: SequencerRuntime): DynamicGrpcServer = {
    // Before registering the services, so that every channel can report the limit.
    runtime.setSequencerChannelMaxRequestSize(maxInboundMessageSize)
    runtime.sequencerServices.foreach(registry.addServiceU(_))
    this
  }

  @VisibleForTesting
  def activeRequestCounter: Option[ActiveRequestCounterInterceptor] = registry.activeRequestCounter

  @VisibleForTesting
  def rateLimiter: Option[IpAwareRateLimitInterceptor] = registry.rateLimiter

  // The limiter is built here rather than in CantonServerBuilder, because the sequencer public api
  // is the only api that offers the `rate-limiting` section and because the limiter needs the
  // node's metrics factory, which the builder is not given.
  // The caches that the limiter builds register gauges of their own, and those are only closeable
  // through the handles that this factory keeps, see GaugeTrackingMetricsFactory.
  private val rateLimitMetricsFactory: Option[GaugeTrackingMetricsFactory] =
    serverConfig.rateLimiting.map(_ =>
      new GaugeTrackingMetricsFactory(openTelemetryMetricsFactory, logger)
    )

  private val rateLimitMetrics: Option[RateLimitMetrics] =
    rateLimitMetricsFactory.map(factory => RateLimitMetrics(factory, logger)(MetricsContext.Empty))

  private val rateLimitInterceptor: Option[IpAwareRateLimitInterceptor] =
    serverConfig.rateLimiting.zip(rateLimitMetrics).map { case (rateLimiting, metrics) =>
      new IpAwareRateLimitInterceptor(
        rateLimiting,
        rateLimiting.throttleLoggingRatePerSecond,
        metrics,
        loggerFactory,
      )
    }

  // Overriding the dummy setting from PublicServerConfig.
  // To avoid being locked out if the dynamic synchronizer parameter maxRequestSize is too small.
  private val maxInboundMessageSize: NonNegativeInt =
    DynamicGrpcServer.maxInboundMessageSize(serverConfig, maxRequestSize)

  private val (grpcServer, registry) = {
    val serverBuilder = CantonServerBuilder
      .forConfig(
        config = serverConfig,
        executor = executionContext,
        loggerFactory = loggerFactory,
        apiLoggingConfig = nodeParameters.loggingConfig.api,
        tracing = nodeParameters.tracing,
        grpcMetrics = grpcMetrics,
        rateLimiter = rateLimitInterceptor,
      )
      .maxInboundMessageSize(maxInboundMessageSize)

    val registry = serverBuilder.mutableHandlerRegistry()

    serverBuilder
      .addService(grpcHealthManager.manager.getHealthService.bindService())
      .addService(ProtoReflectionServiceV1.newInstance().bindService(), withLogging = false)
      .discard[CantonServerBuilder]

    // The rate limiter registers a gauge per configured limit, which has to be deregistered when
    // the server goes away, so closing the server closes its metrics too. Every caller already
    // closes `publicServer` and none of them knows about the limiter.
    val closeableServer =
      new CloseableServer(serverBuilder.build.start(), logger, "PublicServer") {
        override def close(): Unit = {
          val rateLimitCloseables: Seq[AutoCloseable] =
            rateLimitMetrics.toList ++ rateLimitMetricsFactory.toList
          try super.close()
          finally LifeCycle.close(rateLimitCloseables*)(logger)
        }
      }

    (closeableServer, registry)
  }

  val publicServer: CloseableServer = grpcServer
}

/** Delegates to `delegate` and keeps the handles of the closeable gauges created through it, so
  * that they can be deregistered together.
  *
  * The rate limiter builds a [[com.digitalasset.canton.caching.CaffeineCache]] per configured
  * limit, and the cache registers a size and a weight gauge through
  * [[com.daml.metrics.CacheMetrics]], which drops the handles it gets back. Without this wrapper
  * those gauges stay registered after the server is gone, and a node that restarts its public
  * server registers them a second time.
  */
private[server] final class GaugeTrackingMetricsFactory(
    delegate: LabeledMetricsFactory,
    logger: TracedLogger,
) extends LabeledMetricsFactory
    with AutoCloseable {

  private val gaugesToClose = new ConcurrentLinkedQueue[CloseableGauge]()

  override def closeableGaugeWithSupplier[T](
      info: MetricInfo,
      gaugeSupplier: () => T,
  )(implicit context: MetricsContext): CloseableGauge = {
    val gauge = delegate.closeableGaugeWithSupplier(info, gaugeSupplier)
    gaugesToClose.add(gauge).discard
    gauge
  }

  override def timer(info: MetricInfo)(implicit context: MetricsContext): MetricHandle.Timer =
    delegate.timer(info)

  override def gauge[T](info: MetricInfo, initial: T)(implicit
      context: MetricsContext
  ): MetricHandle.Gauge[T] = delegate.gauge(info, initial)

  override def gaugeWithSupplier[T](info: MetricInfo, gaugeSupplier: () => T)(implicit
      context: MetricsContext
  ): Unit = delegate.gaugeWithSupplier(info, gaugeSupplier)

  override def meter(info: MetricInfo)(implicit context: MetricsContext): MetricHandle.Meter =
    delegate.meter(info)

  override def counter(info: MetricInfo)(implicit context: MetricsContext): MetricHandle.Counter =
    delegate.counter(info)

  override def histogram(info: MetricInfo)(implicit
      context: MetricsContext
  ): MetricHandle.Histogram = delegate.histogram(info)

  override def closeAcquired(): Unit = delegate.closeAcquired()

  override def close(): Unit = {
    val gauges =
      Iterator.continually(Option(gaugesToClose.poll())).takeWhile(_.nonEmpty).flatten.toSeq
    LifeCycle.close(gauges*)(logger)
  }
}

object DynamicGrpcServer {

  /** The inbound message size limit of the server, which sequencer channels report to their
    * members.
    */
  @VisibleForTesting
  def maxInboundMessageSize(
      serverConfig: PublicServerConfig,
      maxRequestSize: MaxRequestSize,
  ): NonNegativeInt =
    serverConfig.overrideMaxRequestSize.getOrElse(maxRequestSize.value)
}
