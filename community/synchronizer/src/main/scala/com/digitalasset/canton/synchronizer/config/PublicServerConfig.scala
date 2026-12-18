// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.config

import com.daml.jwt.JwtTimestampLeeway
import com.daml.tls.{BaseServerTlsConfig, TlsClientConfigOnlyTrustFile}
import com.digitalasset.canton.config
import com.digitalasset.canton.config.*
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, Port, PositiveInt}
import com.digitalasset.canton.networking.grpc.CantonServerBuilder
import com.digitalasset.canton.topology.UniqueIdentifier
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContext

import scala.concurrent.duration.Duration

/** The public server configuration ServerConfig used by the synchronizer.
  *
  * @param nonceExpirationInterval
  *   Expiration interval for a nonce that is generated for an authentication challenge. As an
  *   authentication request is expected to be followed up with almost immediately to generate an
  *   authentication token the nonce expiry should be short. The nonce is automatically invalided on
  *   use.
  * @param maxTokenExpirationInterval
  *   Expiration time interval for authentication tokens. Tokens are used to authenticate
  *   participants. Choose a shorter interval for better security and a longer interval for better
  *   performance.
  * @param maxAuthTokensPerMember
  *   How many auth tokens can a member have concurrently. Older ones are being dropped. Generally,
  *   members should only have one or two (during renewal or restart)
  * @param useExponentialRandomTokenExpiration
  *   If enabled, the token expiration interval will be exponentially distributed with the following
  *   parameters:
  *   - `scale` of `0.75 * maxTokenExpirationInterval`;
  *   - value is re-sampled to fit into the interval [maxTokenExpirationInterval / 2,
  *     maxTokenExpirationInterval]. This is useful to avoid the thundering herd problem when many
  *     tokens expire at the same time and should result in nearly uniform distribution of token
  *     expiration intervals. If disabled, the token expiration interval will be constant.
  * @param overrideMaxRequestSize
  *   overrides the default maximum request size in bytes on the sequencer node
  * @param limits
  *   optional stream limit config
  * @param rateLimiting
  *   optional rate limits per gRPC method and per client IP. `None`, the default, means that the
  *   api is not rate limited. This is the only api that offers the section, and
  *   [[com.digitalasset.canton.synchronizer.server.DynamicGrpcServer]] builds the interceptor from
  *   it and hands it to [[com.digitalasset.canton.networking.grpc.CantonServerBuilder.forConfig]]
  */
// Client authentication over TLS is not supported, because clients authenticate with a token
// based protocol.
final case class PublicServerConfig(
    override val address: String = "127.0.0.1",
    override val internalPort: Option[Port] = None,
    tls: Option[BaseServerTlsConfig] = None,
    override val keepAliveServer: Option[BasicKeepAliveServerConfig] = Some(
      BasicKeepAliveServerConfig()
    ),
    nonceExpirationInterval: NonNegativeFiniteDuration =
      PublicServerConfig.defaultNonceExpirationInterval,
    maxTokenExpirationInterval: NonNegativeFiniteDuration =
      PublicServerConfig.defaultMaxTokenExpirationInterval,
    override val flowControlWindow: Option[PositiveInt] = ServerConfig.defaultFlowControlWindow,
    override val initialFlowControlWindow: Option[PositiveInt] =
      ServerConfig.defaultInitialFlowControlWindow,
    override val maxConcurrentCallsPerConnection: NonNegativeInt =
      ServerConfig.defaultMaxConcurrentCallsPerConnection,
    maxAuthTokensPerMember: PositiveInt = PublicServerConfig.defaultMaxAuthTokensPerMember,
    maxSubscriptionsPerMember: PositiveInt = PublicServerConfig.defaultMaxSubscriptionsPerMember,
    useExponentialRandomTokenExpiration: Boolean = false,
    overrideMaxRequestSize: Option[NonNegativeInt] = None,
    override val maxTokenLifetime: NonNegativeDuration = config.NonNegativeDuration(Duration.Inf),
    override val jwksCacheConfig: JwksCacheConfig = JwksCacheConfig(),
    limits: Option[ActiveRequestLimitsConfig] = None,
    auth: SequencerPublicApiAuthConfig = SequencerPublicApiAuthConfig(),
    rateLimiting: Option[RateLimitersConfig] = None,
) extends ServerConfig {

  override val name: String = "sequencer-api"

  override def authServices: Seq[AuthServiceConfig] = Seq.empty

  override def jwtTimestampLeeway: Option[JwtTimestampLeeway] = None

  override def adminTokenConfig: AdminTokenConfig = AdminTokenConfig()

  lazy val clientConfig: SequencerApiClientConfig = SequencerApiClientConfig(
    address,
    port,
    tls.map(c => TlsClientConfigOnlyTrustFile(Some(c.certChainFile))),
  )

  override def sslContext: Option[SslContext] = tls.map(CantonServerBuilder.baseSslContext)

  override def serverCertChainFile: Option[PemFileOrString] = tls.map(_.certChainFile)

  /** This setting has no effect. Therefore hardcoding it to 0.
    */
  override final def maxInboundMessageSize: NonNegativeInt = NonNegativeInt.tryCreate(0)
  def connection: String = {
    val scheme = tls.fold("http")(_ => "https")
    s"$scheme://$address:$port"
  }
}

/** Local login policy for the sequencer public API.
  *
  * @param allowLogin
  *   UIDs whose loginAfter restriction is ignored for authentication and subscriptions. All other
  *   topology membership and key checks still apply. Submission admission always respects
  *   loginAfter.
  * @param denyLogin
  *   UIDs denied authentication and subscriptions regardless of loginAfter. Takes precedence over
  *   allowLogin.
  */
final case class SequencerPublicApiAuthConfig(
    allowLogin: Set[UniqueIdentifier] = Set.empty,
    denyLogin: Set[UniqueIdentifier] = Set.empty,
)

object PublicServerConfig {
  private val defaultMaxAuthTokensPerMember: PositiveInt = PositiveInt.tryCreate(25)
  private val defaultMaxSubscriptionsPerMember: PositiveInt = PositiveInt.tryCreate(5)
  private val defaultNonceExpirationInterval: NonNegativeFiniteDuration =
    NonNegativeFiniteDuration.ofMinutes(1)
  private val defaultMaxTokenExpirationInterval: NonNegativeFiniteDuration =
    NonNegativeFiniteDuration.ofHours(1)
}
