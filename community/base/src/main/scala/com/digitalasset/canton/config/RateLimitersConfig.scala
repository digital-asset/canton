// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.config

import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.networking.grpc.ratelimiting.TokenBucketRateLimiter

/** A rate limit, expressed as a burst rate together with an optional sustained rate enforced over a
  * longer window.
  *
  * Ported from `SpliceRateLimitConfig` in splice's
  * `apps/common/src/main/scala/org/lfdecentralizedtrust/splice/util/SpliceRateLimiter.scala`,
  * renamed for a splice-agnostic home. The shape (including `enabled` and the zero-rate "reject
  * everything" semantics implemented by
  * [[com.digitalasset.canton.networking.grpc.ratelimiting.TokenBucketRateLimiter]]) is unchanged,
  * so splice can migrate onto this type without adapting its own config values.
  */
trait RateLimitConfig {

  def enabled: Boolean

  def ratePerSecond: Double

  def sustainedRatePerSecond: Option[Double]

  def sustainedWindowSeconds: Long
}

object RateLimitConfig {

  final case class Simple(
      enabled: Boolean = true,
      ratePerSecond: Double,
      sustainedRatePerSecond: Option[Double] = None,
      sustainedWindowSeconds: Long = TokenBucketRateLimiter.DefaultSustainedWindowSeconds,
  ) extends RateLimitConfig

  def apply(
      enabled: Boolean = true,
      ratePerSecond: Double,
      sustainedRatePerSecond: Option[Double] = None,
      sustainedWindowSeconds: Long = TokenBucketRateLimiter.DefaultSustainedWindowSeconds,
  ): Simple =
    Simple(enabled, ratePerSecond, sustainedRatePerSecond, sustainedWindowSeconds)
}

/** Rate limits requests per value of some attribute (e.g. the client IP), with optional overrides
  * for specific attribute values.
  *
  * Ported from `PerAttributeRateLimitConfig` in splice's
  * `apps/common/src/main/scala/org/lfdecentralizedtrust/splice/util/SpliceRateLimiter.scala`,
  * unchanged.
  *
  * @param maxAttributeValues
  *   the maximum number of distinct attribute values to track limiter state for at once
  * @param attributeOverrides
  *   overrides keyed by attribute value. When used for a client IP (see
  *   [[com.digitalasset.canton.networking.grpc.ratelimiting.IpCidrRateLimits]]), a key is an IP
  *   network in CIDR notation. A bare IPv4 address denotes a single host, whereas a client IPv6
  *   address is rate limited per `/64`, so an IPv6 key has to be a `/64` or wider and a bare IPv6
  *   address (a `/128`) is rejected when the config is validated
  */
final case class PerAttributeRateLimitConfig(
    enabled: Boolean = true,
    limit: RateLimitConfig.Simple = PerAttributeRateLimitConfig.DefaultLimit,
    maxAttributeValues: Long = 10000,
    attributeOverrides: Map[String, RateLimitConfig.Simple] = Map.empty,
)

object PerAttributeRateLimitConfig {

  val DefaultLimit: RateLimitConfig.Simple = RateLimitConfig(ratePerSecond = 10)

  def disabled: PerAttributeRateLimitConfig =
    PerAttributeRateLimitConfig(enabled = false)
}

/** An overall rate limit that additionally limits per client IP.
  *
  * Ported from splice's
  * `apps/common/src/main/scala/org/lfdecentralizedtrust/splice/config/RateLimitersConfig.scala`
  * (`PerClientIpRateLimitConfig`), unchanged.
  *
  * The `attributeOverrides` of `perClientIp` (`attribute-overrides` in the configuration file) are
  * keyed by an IP network in CIDR notation, e.g. `{ "10.0.0.0/8" = { rate-per-second = 100 } }`. A
  * bare IPv4 address denotes a single host, while an IPv6 key has to be a `/64` or wider, see
  * [[PerAttributeRateLimitConfig]]. Such a key contains dots and slashes, which HOCON reads as path
  * separators, so it has to be quoted. The same holds for the gRPC method names keying
  * `rateLimiters`.
  */
final case class PerClientIpRateLimitConfig(
    enabled: Boolean = true,
    ratePerSecond: Double,
    sustainedRatePerSecond: Option[Double] = None,
    sustainedWindowSeconds: Long = TokenBucketRateLimiter.DefaultSustainedWindowSeconds,
    perClientIp: PerAttributeRateLimitConfig = PerAttributeRateLimitConfig.disabled,
) extends RateLimitConfig

/** Configuration for a rate limiter with a global limit, per-operation overrides, and an optional
  * per-client-IP dimension on each of those.
  *
  * Ported from splice's
  * `apps/common/src/main/scala/org/lfdecentralizedtrust/splice/config/RateLimitersConfig.scala`,
  * unchanged. That way splice's
  * `apps/common/src/main/scala/org/lfdecentralizedtrust/splice/http/HttpRateLimiter.scala` and
  * canton's `IpAwareRateLimitInterceptor` can both be configured the same way from the same type.
  *
  * @param default
  *   Overall rate limiter applied per operation (per gRPC method, for
  *   `IpAwareRateLimitInterceptor`). Used when there is no operation-specific override in
  *   `rateLimiters`. The embedded `perClientIp` limiter is disabled by default; enable it to
  *   additionally limit per client IP.
  * @param rateLimiters
  *   Per-operation overrides of the overall `default` rate limiter.
  * @param clientIpHeaders
  *   Names of the headers from which the client IP used for per-client-IP rate limiting is
  *   extracted, in order of precedence: the first header that is present and whose value (or, for
  *   comma separated lists such as `X-Forwarded-For`, whose first entry) parses as an IP literal is
  *   used. What an empty list means depends on the consumer:
  *   - canton (`ConfigValidations`): at least one header has to be named, a node whose
  *     `rate-limiting` section names none refuses to start.
  *   - splice (`ClientIpDirectives.extractClientIp`): no header is read -> no fallback, the IP
  *     stays `None` -> `markRun(None)` admits everything -> per-client-IP limiting is off.
  *
  * Per-client-IP rate limiting is turned off with `per-client-ip.enabled = false` on every
  * [[PerClientIpRateLimitConfig]], i.e. on `global`, on `default`, and on each entry of
  * `rate-limiters`, not by clearing this list.
  *
  * Note that the default headers are client-controlled and can hence be spoofed unless they are
  * overwritten by infrastructure the client cannot bypass. In deployments with a trusted reverse
  * proxy, configure the (non-spoofable) header set by that proxy instead, e.g.
  * `["x-envoy-external-address"]` behind an Envoy proxy.
  *
  * @param throttleLoggingRatePerSecond
  *   maximum rate for logging rejections for requests exceeding the limit (prevents DOS on logs).
  *   Named and defaulted as `limits.throttle-logging-rate-per-second` of
  *   [[ActiveRequestLimitsConfig]], which throttles the same kind of logging for the same reason.
  *   This field is canton's own, splice's copy of this config does not have it.
  */
final case class RateLimitersConfig(
    default: PerClientIpRateLimitConfig = PerClientIpRateLimitConfig(ratePerSecond = 200),
    rateLimiters: Map[String, PerClientIpRateLimitConfig] = Map.empty,
    global: PerClientIpRateLimitConfig = RateLimitersConfig.DefaultGlobal,
    clientIpHeaders: Seq[String] = RateLimitersConfig.DefaultClientIpHeaders,
    throttleLoggingRatePerSecond: NonNegativeInt = NonNegativeInt.tryCreate(10),
) {
  def forRateLimiter(name: String): PerClientIpRateLimitConfig =
    rateLimiters.getOrElse(name, default)
}

object RateLimitersConfig {

  /** The commonly used client IP headers, in order of precedence. Both are set by clients or
    * reverse proxies and are hence only trustworthy if a proxy the client cannot bypass overwrites
    * them.
    */
  val DefaultClientIpHeaders: Seq[String] = Seq("x-forwarded-for", "x-real-ip")

  private val DefaultGlobal: PerClientIpRateLimitConfig =
    PerClientIpRateLimitConfig(
      ratePerSecond = 200,
      perClientIp = PerAttributeRateLimitConfig(),
    )
}
