// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.networking.grpc

import cats.syntax.eq.*
import com.daml.tls.TlsClientConfig
import com.daml.tls.TlsServerConfig.logTlsProtocolsAndCipherSuites
import com.daml.tls.TlsVersion.TlsVersion
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveInt}
import com.digitalasset.canton.config.{ClientConfig, KeepAliveClientConfig}
import com.digitalasset.canton.crypto.ValidatedPemCertificate
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.networking.Endpoint
import com.digitalasset.canton.tracing.TracingConfig.Propagation
import com.digitalasset.canton.tracing.{TraceContextGrpc, TracingConfig}
import com.digitalasset.canton.util.ResourceUtil.withResource
import io.grpc.ManagedChannelBuilder
import io.grpc.netty.shaded.io.grpc.netty.{GrpcSslContexts, NettyChannelBuilder}
import io.grpc.netty.shaded.io.netty.handler.ssl.{SslContext, SslContextBuilder}

import java.util.concurrent.{Executor, TimeUnit}
import scala.jdk.CollectionConverters.*

/** @param flowControlWindow
  *   Switches to manual gRPC flow control and sets its window; if `None`, then it is not configured
  *   and the implementation default is used. At most one of `flowControlWindow` and
  *   `initialFlowControlWindow` can be set.
  * @param initialFlowControlWindow
  *   Switches to automatic gRPC flow control and sets its initial window; if `None`, then it is not
  *   configured and the implementation default is used. At most one of `flowControlWindow` and
  *   `initialFlowControlWindow` can be set.
  */
final case class ClientChannelParams(
    maxInboundMessageSize: NonNegativeInt,
    keepAliveClient: Option[KeepAliveClientConfig],
    flowControlWindow: Option[PositiveInt],
    initialFlowControlWindow: Option[PositiveInt],
    traceContextPropagation: Propagation,
)

object ClientChannelParams {
  lazy val ForTesting =
    ClientChannelParams(
      maxInboundMessageSize = DefaultMaxInboundMessageSize,
      keepAliveClient = None,
      flowControlWindow = ClientChannelParams.DefaultFlowControlWindow,
      initialFlowControlWindow = ClientChannelParams.DefaultInitialFlowControlWindow,
      TracingConfig.Propagation.Enabled,
    )
  lazy val Default =
    ClientChannelParams(
      maxInboundMessageSize = DefaultMaxInboundMessageSize,
      keepAliveClient = Some(KeepAliveClientConfig()),
      flowControlWindow = ClientChannelParams.DefaultFlowControlWindow,
      initialFlowControlWindow = ClientChannelParams.DefaultInitialFlowControlWindow,
      TracingConfig.Propagation.Enabled,
    )
  // Unset, i.e. impl. (Netty) defaults, unless overridden by initial flow control window
  val DefaultFlowControlWindow: Option[PositiveInt] = None
  // Explicit auto flow control with 1MB initial window size
  val DefaultInitialFlowControlWindow: Option[PositiveInt] =
    Some(PositiveInt.tryCreate(1024 * 1024))
  val DefaultMaxInboundMessageSize: NonNegativeInt = NonNegativeInt.tryCreate(128 * 1024 * 1024)
}

/** Construct a GRPC channel to be used by a client within canton. */
class ClientChannelBuilder private (protected val loggerFactory: NamedLoggerFactory)
    extends NamedLogging {

  /** Create the initial netty channel builder before customizing settings */
  private def createNettyChannelBuilder(endpoint: Endpoint): NettyChannelBuilder =
    NettyChannelBuilder.forAddress(endpoint.host, endpoint.port.unwrap)

  /** Set implementation specific channel settings */
  private def additionalChannelBuilderSettings(
      builder: NettyChannelBuilder,
      loadBalancingPolicy: Option[String],
      healthCheck: Boolean,
  ): Unit = {
    loadBalancingPolicy.map(builder.defaultLoadBalancingPolicy).discard
    if (healthCheck) {
      // enable health checking as a basis for round-robin failover
      import scala.jdk.CollectionConverters.*
      builder
        .defaultServiceConfig(
          Map(
            "healthCheckConfig" -> Map(
              "serviceName" -> CantonGrpcUtil.sequencerHealthCheckServiceName
            ).asJava
          ).asJava
        )
        .discard
    }
  }

  def create(
      endpoint: Endpoint,
      useTls: Boolean,
      executor: Executor,
      trustCertificate: Option[ValidatedPemCertificate],
      params: ClientChannelParams,
      loadBalancingPolicy: Option[String] = Some("round_robin"),
      healthCheck: Boolean = true,
      channelCustomizer: NettyChannelBuilder => Unit = _ => (),
  ): NettyChannelBuilder = {
    // the bulk of this channel builder is the same between community and enterprise
    // we only extract the bits that are different into calls to the protected implementation specific methods

    // the builder calls mutate this instance so is fine to assign to a val
    val builder = createNettyChannelBuilder(endpoint)
    additionalChannelBuilderSettings(builder, loadBalancingPolicy, healthCheck)

    builder.executor(executor)
    builder.maxInboundMessageSize(params.maxInboundMessageSize.value)
    ClientChannelBuilder.configureKeepAlive(params.keepAliveClient, builder).discard

    params.flowControlWindow.foreach { flowControlWindow =>
      builder.flowControlWindow(flowControlWindow.value).discard
    }

    params.initialFlowControlWindow.foreach { initialFlowControlWindow =>
      builder.initialFlowControlWindow(initialFlowControlWindow.value).discard
    }

    if (params.traceContextPropagation === Propagation.Enabled)
      builder.intercept(TraceContextGrpc.clientInterceptor()).discard

    // TODO(#33984) Apply default TLS cipher suites to the gRPC client
    if (useTls) {
      builder
        .useTransportSecurity() // this is strictly unnecessary as is the default for the channel builder, but can't hurt either

      // add certificates if provided
      trustCertificate.foreach { certChain =>
        val sslContext = withResource(certChain.pem.newInput()) { inputStream =>
          GrpcSslContexts.forClient().trustManager(inputStream).build()
        }

        builder.sslContext(sslContext)
      }

    } else
      builder.usePlaintext().discard

    // Apply implementation-specific channel customizations (e.g. transport-level instrumentation)
    channelCustomizer(builder)

    builder
  }

}

object ClientChannelBuilder {

  def apply(loggerFactory: NamedLoggerFactory): ClientChannelBuilder =
    // Create through the companion object to ensure we register the multi-host name resolver
    new ClientChannelBuilder(loggerFactory)

  private def sslContextBuilder(tls: TlsClientConfig): SslContextBuilder = {
    val builder = GrpcSslContexts
      .forClient()
    val trustBuilder = tls.trustCollectionFile.fold(builder)(trustCollection =>
      builder.trustManager(trustCollection.pemStream)
    )
    tls.clientCert
      .fold(trustBuilder)(cc =>
        trustBuilder.keyManager(cc.certChainFile.pemStream, cc.privateKeyFile.pemStream)
      )
  }

  def sslContext(
      tls: TlsClientConfig,
      logTlsProtocolAndCipherSuites: Boolean = false,
  ): SslContext = {
    val sslContext = sslContextBuilder(tls).build()
    if (logTlsProtocolAndCipherSuites)
      logTlsProtocolsAndCipherSuites(sslContext, isServer = false)
    sslContext
  }

  def sslContext(
      tls: TlsClientConfig,
      enabledProtocols: Seq[TlsVersion],
  ): SslContext =
    sslContextBuilder(tls)
      .protocols(enabledProtocols.map(_.version).asJava)
      .build()

  private def configureKeepAlive[T <: ManagedChannelBuilder[T]](
      keepAlive: Option[KeepAliveClientConfig],
      builder: ManagedChannelBuilder[T],
  ): ManagedChannelBuilder[T] =
    keepAlive.fold(builder) { opt =>
      val time = opt.time.unwrap
      val timeout = opt.timeout.unwrap
      val idleTimeout = opt.idleTimeout.unwrap
      builder
        .keepAliveTime(time.toMillis, TimeUnit.MILLISECONDS)
        .keepAliveTimeout(timeout.toMillis, TimeUnit.MILLISECONDS)
        .keepAliveWithoutCalls(opt.keepAliveWithoutCalls)
        .idleTimeout(idleTimeout.toMillis, TimeUnit.MILLISECONDS)
    }

  /** Simple channel construction for test and console clients. `maxInboundMessageSize` is 2GB; so
    * don't use this to connect to an untrusted server.
    */
  def createChannelBuilderToTrustedServer(
      clientConfig: ClientConfig
  )(implicit executor: Executor): ManagedChannelBuilderProxy =
    createChannelBuilder(clientConfig, maxInboundMessageSize = Some(Int.MaxValue))

  private def createChannelBuilder(
      clientConfig: ClientConfig,
      maxInboundMessageSize: Option[Int],
  )(implicit executor: Executor): ManagedChannelBuilderProxy = {
    val config = clientConfig.channel
    val builder = // Mutable builder
      NettyChannelBuilder
        .forAddress(clientConfig.address, clientConfig.port.unwrap)
        .executor(executor)
        .maxInboundMessageSize(
          maxInboundMessageSize.getOrElse(config.maxInboundMessageSize.value)
        )

    // Leveraging mutable builder for conciseness
    config.flowControlWindow.map(_.value).map(builder.flowControlWindow).discard
    config.initialFlowControlWindow.map(_.value).map(builder.initialFlowControlWindow).discard

    if (config.traceContextPropagation === Propagation.Enabled)
      builder
        .intercept(TraceContextGrpc.clientInterceptor())
        .discard

    // Apply TLS settings
    clientConfig.tlsConfig
      .flatMap(tls =>
        Option.when(tls.enabled) {
          builder
            .useTransportSecurity()
            .sslContext(sslContext(tls))
        }
      )
      .getOrElse(builder.usePlaintext())
      .discard

    // apply keep alive settings
    ManagedChannelBuilderProxy(
      configureKeepAlive(config.keepAliveClient, builder)
    )
  }
}
