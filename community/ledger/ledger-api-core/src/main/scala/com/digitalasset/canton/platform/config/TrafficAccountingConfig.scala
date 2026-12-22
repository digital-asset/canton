// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.config

import com.digitalasset.canton.config.CantonRequireTypes.InstanceName
import com.digitalasset.canton.config.PositiveFiniteDuration
import com.digitalasset.canton.config.RequireTypes.{
  NonNegativeLong,
  Port,
  PositiveDouble,
  PositiveInt,
}
import com.digitalasset.canton.config.TopologyConfigConverters.*
import com.digitalasset.canton.tea.AccountId
import com.digitalasset.canton.topology.{PartyId, SynchronizerId}
import com.digitalasset.nonempty.NonEmpty
import com.digitalasset.nonempty.NonEmptyUtil.instances.*
import pureconfig.configurable.{genericMapReader, genericMapWriter}
import pureconfig.error.CannotConvert
import pureconfig.generic.ProductHint
import pureconfig.generic.semiauto.{
  deriveEnumerationReader,
  deriveEnumerationWriter,
  deriveReader,
  deriveWriter,
}
import pureconfig.{ConfigReader, ConfigWriter}

/** Base configuration for the user traffic enforcement in the participant node. Currently, only the
  * internal, in-process server variant is supported, allowing for later an external TEA server to
  * be configured as well.
  *
  * @param enabled
  *   Whether to enable the traffic enforcement feature. Note: This feature is experimental,
  *   unstable and is disabled by default. Enabling it in production environments is not
  *   recommended. Disabled by default
  * @param enforceCostOnSubmissions
  *   Whether to reject submissions when the account balance can't cover the expected traffic cost.
  *   For transactions needing reassignments, we check the estimated request cost once before
  *   sending. We don't check the balance again for the reassignments or transaction, so it can go
  *   negative. When enforcement is off, we still store the account to debit before sending.
  *   Disabled by default.
  * @param rejectMultiPartySubmissions
  *   Whether to reject submissions that have several actAs parties and no `account_id`. By default
  *   the participant stores a no-account marker for such a submission, and it isn't debited (an
  *   informational message is logged). TEA records its completion as uncharged. When enabled, such
  *   submissions are rejected instead. Submissions that set `account_id` aren't affected. Disabled
  *   by default.
  * @param allowSubmissionsOnDegradation
  *   Whether to allow a submission to proceed without a balance check when the account lookup or
  *   the write of the submission's account fails, for example due to a database outage. The write
  *   may still commit even if the response is lost, in which case TEA charges the completion as
  *   usual. If it doesn't commit, TEA has no stored account and records any positive-cost
  *   completion as uncharged, with a missing-correlation warning. Doesn't apply when the traffic
  *   service refuses the request or reports a conflicting earlier submission. No-account marker
  *   writes are best effort regardless of what this is set to. A bypassed check is logged at WARN.
  *   Disabled by default, so a failed lookup or write fails the submission.
  * @param debitRejectedCompletions
  *   Whether to charge rejected completions. They can still have a positive cost if the sequencer
  *   consumed traffic, for example when a charged request returns as a `DeliverError`. When
  *   disabled, TEA records these completions as uncharged. Enabled by default.
  * @param estimateMultiplier
  *   Scales the estimated traffic cost used for balance checks during interactive preparation and
  *   before the first send of a transaction that needs reassignments. Also scales the estimates
  *   returned by preparation. Increase it if estimates are too low and submissions leave a negative
  *   balance. Must be positive and finite. Defaults to `1.0`.
  * @param trafficEnforcementServer
  *   The configuration for the connection to the traffic server. Currently, only the internal,
  *   in-process server variant is supported.
  * @param accountSynchronizerPermissions
  *   Restricts which synchronizers an account can use. Keys are full account IDs, values an
  *   `allowlist` or `denylist` of logical synchronizer IDs. An empty allowlist allows none, while
  *   an empty denylist or no rule allows all. Submissions are rejected if a synchronizer they need
  *   isn't allowed and has traffic control enabled. Applies whenever traffic accounting is enabled,
  *   even if `enforceCostOnSubmissions` is off. Submissions using the admin fallback or no account
  *   aren't checked. Changes require a restart. Rules match exact IDs, so a mistyped account ID or
  *   denylisted synchronizer ID leaves the account unrestricted. Prefer allowlists.
  */
final case class TrafficAccountingConfig(
    enabled: Boolean = false,
    enforceCostOnSubmissions: Boolean = false,
    rejectMultiPartySubmissions: Boolean = false,
    allowSubmissionsOnDegradation: Boolean = false,
    debitRejectedCompletions: Boolean = true,
    estimateMultiplier: PositiveDouble = PositiveDouble.tryCreate(1.0),
    trafficEnforcementServer: TrafficEnforcementServerConfig =
      TrafficEnforcementServerConfig.Internal(),
    accountSynchronizerPermissions: Map[AccountId, AccountSynchronizerRule] = Map.empty,
) {
  // PositiveDouble accepts infinity and NaN.
  require(
    estimateMultiplier.value.isFinite,
    s"estimateMultiplier ($estimateMultiplier) must be finite",
  )

  /** Returns true if traffic accounting and DamlCredit top-up is enabled.
    */
  def damlTopUpEnabled: Boolean =
    enabled && (trafficEnforcementServer match {
      case internal: TrafficEnforcementServerConfig.Internal =>
        internal.topUp match {
          case TopUpConfig.Disabled => false
          case _: TopUpConfig.DamlCredit => true
        }
    })
}

final case class AccountSynchronizerRule(
    mode: AccountSynchronizerRule.Mode,
    synchronizers: Set[SynchronizerId],
) {
  def permits(synchronizerId: SynchronizerId): Boolean = mode match {
    case AccountSynchronizerRule.Allowlist => synchronizers.contains(synchronizerId)
    case AccountSynchronizerRule.Denylist => !synchronizers.contains(synchronizerId)
  }
}

object AccountSynchronizerRule {
  sealed trait Mode extends Product with Serializable
  case object Allowlist extends Mode
  case object Denylist extends Mode

  private implicit val modeReader: ConfigReader[Mode] = deriveEnumerationReader[Mode]
  private implicit val modeWriter: ConfigWriter[Mode] = deriveEnumerationWriter[Mode]
  private implicit val hint: ProductHint[AccountSynchronizerRule] =
    ProductHint(allowUnknownKeys = false)

  implicit val reader: ConfigReader[AccountSynchronizerRule] = deriveReader
  implicit val writer: ConfigWriter[AccountSynchronizerRule] = deriveWriter

  implicit val mapReader: ConfigReader[Map[AccountId, AccountSynchronizerRule]] =
    genericMapReader[AccountId, AccountSynchronizerRule](key =>
      AccountId.create(key).left.map(CannotConvert(key, "AccountId", _))
    )
  implicit val mapWriter: ConfigWriter[Map[AccountId, AccountSynchronizerRule]] =
    genericMapWriter[AccountId, AccountSynchronizerRule](_.unwrap)
}

sealed trait TrafficEnforcementServerConfig

object TrafficEnforcementServerConfig {

  /** Configuration for the internal, in-process traffic enforcement server.
    *
    * @param inProcessTeaServerName
    *   The name of the in-process gRPC serving the traffic service API of the traffic enforcement
    *   server
    * @param databaseQueryTimeout
    *   Per-attempt deadline for the database read backing `GetAccount` and the write backing
    *   `RegisterSubmission`. Enforced on PostgreSQL via `SET LOCAL statement_timeout`, which is
    *   expressed in whole milliseconds, so this must be at least one millisecond. Has no effect on
    *   H2 (no millisecond-level query timeout setting).
    * @param accountLookupTimeout
    *   Total per-call budget for the `GetAccount` RPC, covering the client's retries around
    *   `databaseQueryTimeout`. Must be strictly greater than `databaseQueryTimeout`, so a timed-out
    *   query leaves enough time for a retry. Also limits the `RegisterSubmission` and
    *   `ReleaseSubmission` calls, including client retries. The store only retries the registration
    *   write if the HA write pool has no free connection, leaving enough time to finish before
    *   `accountLookupTimeout`.
    * @param topUp
    *   How traffic top-ups are ingested. Disabled by default.
    */
  final case class Internal(
      inProcessTeaServerName: String = "TeaGrpcInProcServer",
      projection: ProjectionConfig = ProjectionConfig(),
      databaseQueryTimeout: PositiveFiniteDuration = PositiveFiniteDuration.ofSeconds(1),
      accountLookupTimeout: PositiveFiniteDuration = PositiveFiniteDuration.ofSeconds(20),
      topUp: TopUpConfig = TopUpConfig.Disabled,
  ) extends TrafficEnforcementServerConfig {
    require(
      databaseQueryTimeout.underlying.toMillis > 0,
      s"databaseQueryTimeout ($databaseQueryTimeout) must be at least one millisecond",
    )
    require(
      databaseQueryTimeout.duration < accountLookupTimeout.duration,
      s"databaseQueryTimeout ($databaseQueryTimeout) must be strictly less than accountLookupTimeout" +
        s" ($accountLookupTimeout)",
    )

    def processServerNameForInstance(instance: InstanceName, ledgerApiPort: Port): String =
      s"$inProcessTeaServerName-${instance.unwrap}-${ledgerApiPort.unwrap}"
  }

  /** Config of the pekko projection in the internal traffic enforcement component
    *
    * The projection restart settings apply to handler failures and non-retryable ingestion stream
    * failures. Retryable Ledger API errors (e.g. UNAVAILABLE while the Ledger API server is not up
    * yet) are retried within the ingestion stream with an exponential backoff (100ms up to 5s, not
    * configurable here). These retries never give up and don't count towards
    * `projectionMaxRestarts`: they are logged at INFO, and at WARN from the 66th consecutive
    * attempt on.
    *
    * @param maxHandlerRetries
    *   max number of retries on projection handler failure
    * @param handlerRetryDelay
    *   delay between restarts of retrying a failed event processing
    * @param minProjectionRestartBackoff
    *   minimum amount of time before retrying the projection on failure
    * @param maxProjectionRestartBackoff
    *   maximum amount of time before between retries of the projection on failure
    * @param projectionMaxRestarts
    *   max number of consecutive projection restarts before the projection gives up. The count
    *   resets once a restarted projection runs for longer than `minProjectionRestartBackoff`
    *   without failing. When the limit is reached, the projection stops processing events, so the
    *   traffic balances it maintains are no longer updated until the participant is restarted.
    * @param initialCompletionOffsetBeginExclusive
    *   the first ever time the TEA is started it will have no prior offset to start its completion
    *   stream from. By default, it will start at ledgerEnd. Use this config to override the offset
    *   at which it will start.
    */
  final case class ProjectionConfig(
      maxHandlerRetries: PositiveInt = PositiveInt.MaxValue,
      handlerRetryDelay: PositiveFiniteDuration = PositiveFiniteDuration.ofSeconds(1),
      minProjectionRestartBackoff: PositiveFiniteDuration = PositiveFiniteDuration.ofSeconds(1),
      maxProjectionRestartBackoff: PositiveFiniteDuration = PositiveFiniteDuration.ofSeconds(30),
      projectionRestartRandomFactor: Double = 0.2d,
      projectionMaxRestarts: Int = Int.MaxValue,
      initialCompletionOffsetBeginExclusive: Option[Long] = None,
  )
}

/** How the traffic enforcement server ingests traffic top-ups. */
sealed trait TopUpConfig extends Product with Serializable

object TopUpConfig {

  /** No top-ups are ingested. Accounts can only be credited through the TEA API. */
  case object Disabled extends TopUpConfig {
    lazy implicit val configReader: ConfigReader[Disabled.type] = deriveReader
    lazy implicit val configWriter: ConfigWriter[Disabled.type] = deriveWriter
  }

  /** Top-ups are ingested from exercises of the `PublishCredit` choice of the
    * `TrafficCreditReporter` interface in the `canton-api-traffic-credit-v1` Daml package. The
    * participant uploads that package before it starts ingesting top-ups and vets it on every
    * synchronizer it connects to. With `parameters.admin-workflow.auto-load-dar` disabled, the
    * operator has to upload and vet it instead.
    *
    * @param paymasters
    *   parties whose credits are trusted: only credits published with the authority of one of these
    *   parties, as the paymaster of the issuing contract, are ingested. The parties must be hosted
    *   on this participant.
    * @param initialOffsetBeginExclusive
    *   the first ever time the TEA is started it will have no prior offset to start its top-up
    *   stream from. By default, it will start from the current participant pruned up to offset. Use
    *   this config to override the offset at which it will start.
    * @param selfFundedPurchases
    *   whether a send whose balance doesn't cover its cost may count the traffic its own
    *   transaction credits to the same account. The same holds for the check of a transaction's
    *   estimated cost during interactive preparation and before routing. Disabled by default.
    */
  final case class DamlCredit(
      paymasters: NonEmpty[Set[PartyId]],
      initialOffsetBeginExclusive: Option[Long] = None,
      selfFundedPurchases: SelfFundedPurchases = SelfFundedPurchases(enabled = false),
  ) extends TopUpConfig

  object DamlCredit {
    lazy implicit val configReader: ConfigReader[DamlCredit] = deriveReader
    lazy implicit val configWriter: ConfigWriter[DamlCredit] = deriveWriter
  }

  /** A send whose available balance doesn't cover its cost is let through if the traffic its
    * transaction credits to the same account covers the rest.
    *
    * @param maxOverdraft
    *   how far below zero the available balance may go by such a send: the available balance minus
    *   the cost must stay at or above `-maxOverdraft`. Bounds what an account can spend ahead of
    *   its credits being booked. An account below the limit is recovered by a credit through a
    *   top-up from another account or the TEA API.
    */
  final case class SelfFundedPurchases(
      enabled: Boolean,
      maxOverdraft: NonNegativeLong = NonNegativeLong.tryCreate(100_000),
  )

  object SelfFundedPurchases {
    lazy implicit val configReader: ConfigReader[SelfFundedPurchases] = deriveReader
    lazy implicit val configWriter: ConfigWriter[SelfFundedPurchases] = deriveWriter
  }

  lazy implicit val configReader: ConfigReader[TopUpConfig] = deriveReader
  lazy implicit val configWriter: ConfigWriter[TopUpConfig] = deriveWriter
}
