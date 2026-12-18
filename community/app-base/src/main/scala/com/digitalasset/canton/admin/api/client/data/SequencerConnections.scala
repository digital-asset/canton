// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.admin.api.client.data

import cats.syntax.either.*
import cats.syntax.foldable.*
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveDouble, PositiveInt}
import com.digitalasset.canton.console.ConsoleEnvironment
import com.digitalasset.canton.crypto.ValidatedPemCertificate
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.sequencing.{
  PenaltyValues as PenaltyValuesInternal,
  SequencerConnectionPenaltyConfig as SequencerConnectionPenaltyConfigInternal,
  SequencerConnectionPoolDelays as SequencerConnectionPoolDelaysInternal,
  SequencerConnectionValidation as SequencerConnectionValidationInternal,
  SequencerConnections as SequencerConnectionsInternal,
  SubmissionRequestAmplification as SubmissionRequestAmplificationInternal,
  SubscriptionLivenessLimits as SubscriptionLivenessLimitsInternal,
}
import com.digitalasset.canton.topology.SequencerId
import com.digitalasset.canton.{SequencerAlias, config}
import com.digitalasset.nonempty.NonEmpty
import io.scalaland.chimney.Transformer
import io.scalaland.chimney.dsl.*
import shapeless.ops.coproduct.Inject
import shapeless.{:+:, CNil, Coproduct, Poly1}

import java.net.URI

final case class SequencerConnections(
    aliasToConnection: NonEmpty[Map[SequencerAlias, SequencerConnection]],
    sequencerTrustThreshold: PositiveInt,
    sequencerLivenessMargin: NonNegativeInt,
    submissionRequestAmplification: SubmissionRequestAmplification,
    sequencerConnectionPoolDelays: SequencerConnectionPoolDelays,
    subscriptionLivenessLimits: SubscriptionLivenessLimits,
    sequencerConnectionPenaltyConfig: SequencerConnectionPenaltyConfig,
) extends PrettyPrintingFromCompanion {
  require(
    aliasToConnection.sizeIs >= sequencerTrustThreshold.unwrap,
    s"sequencerTrustThreshold cannot be greater than number of sequencer connections. Found threshold of $sequencerTrustThreshold and ${aliasToConnection.size} sequencer connections",
  )

  aliasToConnection.foreach { case (alias, connection) =>
    require(
      alias == connection.sequencerAlias,
      "SequencerAlias in the Map must match SequencerConnection.sequencerAlias",
    )
  }

  def default: SequencerConnection = aliasToConnection.head1._2

  def connections: NonEmpty[Seq[SequencerConnection]] = aliasToConnection.map(_._2).toSeq

  def modify(
      sequencerAlias: SequencerAlias,
      m: SequencerConnection => SequencerConnection,
  ): Either[String, SequencerConnections] = modifyE(sequencerAlias, c => Right(m(c)))

  def modify(
      sequencerId: SequencerId,
      m: SequencerConnection => SequencerConnection,
  ): Either[String, SequencerConnections] =
    aliasForSequencerId(sequencerId).flatMap(modify(_, m))

  /** Modifies the sequencer connection selected by either [[SequencerAlias]] or
    * [[com.digitalasset.canton.topology.SequencerId]].
    */
  def modifySelected[S](
      sequencerSelector: S,
      m: SequencerConnection => SequencerConnection,
  )(implicit
      inj: Inject[SequencerConnections.SequencerSelector, S]
  ): Either[String, SequencerConnections] =
    Coproduct[SequencerConnections.SequencerSelector](sequencerSelector)
      .fold(SequencerConnections.modifySelectedConnection)
      .apply(this, m)

  private def aliasForSequencerId(sequencerId: SequencerId): Either[String, SequencerAlias] =
    aliasToConnection.collect {
      case (alias, connection) if connection.sequencerId.contains(sequencerId) => alias
    } match {
      case Seq(alias) => Right(alias)
      case Seq() => Left(s"Sequencer id $sequencerId not found in the sequencer connections")
      case aliases =>
        Left(
          s"Multiple sequencer connections found with sequencer id $sequencerId: ${aliases.mkString(", ")}"
        )
    }

  private def modifyE(
      sequencerAlias: SequencerAlias,
      modify: SequencerConnection => Either[String, SequencerConnection],
  ): Either[String, SequencerConnections] =
    aliasToConnection
      .get(sequencerAlias)
      .toRight(s"Sequencer alias $sequencerAlias not found in the sequencer connections")
      .flatMap { connection =>
        modify(connection).map { newSequencerConnection =>
          this.copy(
            aliasToConnection.updated(
              sequencerAlias,
              newSequencerConnection,
            )
          )
        }
      }

  def addEndpoints(
      sequencerAlias: SequencerAlias,
      connection: URI,
      additionalConnections: URI*
  ): Either[String, SequencerConnections] =
    (Seq(connection) ++ additionalConnections).foldLeftM(this) { case (acc, elem) =>
      acc.modifyE(sequencerAlias, c => c.addEndpoints(elem))
    }

  def addEndpoints(
      sequencerAlias: SequencerAlias,
      connection: SequencerConnection,
      additionalConnections: SequencerConnection*
  ): Either[String, SequencerConnections] =
    (Seq(connection) ++ additionalConnections).foldLeftM(this) { case (acc, elem) =>
      acc.modifyE(sequencerAlias, c => c.addEndpoints(elem))
    }

  def withCertificates(
      sequencerAlias: SequencerAlias,
      certificates: ValidatedPemCertificate,
  ): Either[String, SequencerConnections] =
    modify(sequencerAlias, _.withCertificates(certificates))

  def withSubmissionRequestAmplification(
      submissionRequestAmplification: SubmissionRequestAmplification
  ): SequencerConnections =
    this.copy(submissionRequestAmplification = submissionRequestAmplification)

  def withSequencerConnectionPenaltyConfig(
      sequencerConnectionPenaltyConfig: SequencerConnectionPenaltyConfig
  ): SequencerConnections =
    this.copy(sequencerConnectionPenaltyConfig = sequencerConnectionPenaltyConfig)

  def withSequencerTrustThreshold(
      sequencerTrustThreshold: PositiveInt
  ): Either[String, SequencerConnections] =
    Either.cond(
      aliasToConnection.sizeIs >= sequencerTrustThreshold.unwrap,
      this.copy(sequencerTrustThreshold = sequencerTrustThreshold),
      s"Sequencer trust threshold $sequencerTrustThreshold cannot be greater than number of sequencer connections ${aliasToConnection.size}",
    )

  def withLivenessMargin(sequencerLivenessMargin: NonNegativeInt): SequencerConnections =
    this.copy(sequencerLivenessMargin = sequencerLivenessMargin)

  override def prettyCompanion: PrettyPrintingCompanion[SequencerConnections] =
    SequencerConnections

  private[canton] def toInternal: SequencerConnectionsInternal =
    SequencerConnectionsInternal
      .many(
        aliasToConnection.toSeq.map { case (_, connection) => connection.toInternal },
        sequencerTrustThreshold,
        sequencerLivenessMargin,
        submissionRequestAmplification.toInternal,
        sequencerConnectionPoolDelays.toInternal,
        subscriptionLivenessLimits.toInternal,
        sequencerConnectionPenaltyConfig.toInternal,
      )
      .valueOr(err => throw new IllegalArgumentException(s"Invariants not respected: $err"))
}

object SequencerConnections extends PrettyPrintingCompanion[SequencerConnections] {

  /** Union type of SequencerAlias and SequencerId used to select a sequencer connection.
    *
    * Allows a client to pass either of the above types to select the sequencer connection while
    * preserving type safety and exhaustiveness check.
    */
  type SequencerSelector = SequencerAlias :+: SequencerId :+: CNil

  private type SelectedConnectionModifier =
    (
        SequencerConnections,
        SequencerConnection => SequencerConnection,
    ) => Either[String, SequencerConnections]

  private object modifySelectedConnection extends Poly1 {
    implicit def caseSequencerAlias: Case.Aux[SequencerAlias, SelectedConnectionModifier] =
      at[SequencerAlias](sequencerAlias => _.modify(sequencerAlias, _))

    implicit def caseSequencerId: Case.Aux[SequencerId, SelectedConnectionModifier] =
      at[SequencerId](sequencerId => _.modify(sequencerId, _))
  }

  override protected val pretty: Pretty[SequencerConnections] =
    prettyOfClass(
      param("connections", _.aliasToConnection.forgetNE),
      param("sequencer trust threshold", _.sequencerTrustThreshold),
      param("sequencer liveness margin", _.sequencerLivenessMargin),
      param("submission request amplification", _.submissionRequestAmplification),
      param("sequencer connection pool delays", _.sequencerConnectionPoolDelays),
      param("subscription liveness limits", _.subscriptionLivenessLimits),
      param("sequencer connection penalty", _.sequencerConnectionPenaltyConfig),
    )

  implicit private[data] def sequencerConnectionsToInternalTransformer
      : Transformer[SequencerConnections, SequencerConnectionsInternal] = _.toInternal

  implicit private[data] def sequencerConnectionsFromInternalTransformer
      : Transformer[SequencerConnectionsInternal, SequencerConnections] = fromInternal(_)

  def single(
      connection: SequencerConnection
  ): SequencerConnections =
    new SequencerConnections(
      aliasToConnection = NonEmpty(Map, connection.sequencerAlias -> connection),
      sequencerTrustThreshold = PositiveInt.one,
      sequencerLivenessMargin = NonNegativeInt.zero,
      submissionRequestAmplification = SubmissionRequestAmplification.NoAmplification,
      sequencerConnectionPoolDelays = SequencerConnectionPoolDelays.default,
      subscriptionLivenessLimits = SubscriptionLivenessLimits.default,
      sequencerConnectionPenaltyConfig = SequencerConnectionPenaltyConfig.default,
    )

  def many(
      connections: NonEmpty[Seq[SequencerConnection]],
      sequencerTrustThreshold: PositiveInt,
      sequencerLivenessMargin: NonNegativeInt,
      submissionRequestAmplification: SubmissionRequestAmplification,
      sequencerConnectionPoolDelays: SequencerConnectionPoolDelays,
      subscriptionLivenessLimits: SubscriptionLivenessLimits,
      sequencerConnectionPenaltyConfig: SequencerConnectionPenaltyConfig,
  ): Either[String, SequencerConnections] = {
    val repeatedAliases = connections.groupBy(_.sequencerAlias).filter { case (_, connections) =>
      connections.lengthCompare(1) > 0
    }
    for {
      _ <- Either.cond(
        repeatedAliases.isEmpty,
        (),
        s"Repeated sequencer aliases found: $repeatedAliases",
      )
      sequencerConnections <- Either
        .catchOnly[IllegalArgumentException](
          new SequencerConnections(
            connections.map(conn => (conn.sequencerAlias, conn)).toMap,
            sequencerTrustThreshold,
            sequencerLivenessMargin,
            submissionRequestAmplification,
            sequencerConnectionPoolDelays,
            subscriptionLivenessLimits,
            sequencerConnectionPenaltyConfig,
          )
        )
        .leftMap(_.getMessage)
    } yield sequencerConnections
  }

  def many(
      connections: Seq[SequencerConnection],
      sequencerTrustThreshold: PositiveInt,
      sequencerLivenessMargin: NonNegativeInt,
      submissionRequestAmplification: SubmissionRequestAmplification,
      sequencerConnectionPoolDelays: SequencerConnectionPoolDelays,
      subscriptionLivenessLimits: SubscriptionLivenessLimits,
      sequencerConnectionPenaltyConfig: SequencerConnectionPenaltyConfig,
  ): Either[String, SequencerConnections] =
    for {
      connectionsNE <- NonEmpty.from(connections).toRight("connections should not be empty")
      result <- many(
        connectionsNE,
        sequencerTrustThreshold,
        sequencerLivenessMargin,
        submissionRequestAmplification,
        sequencerConnectionPoolDelays,
        subscriptionLivenessLimits,
        sequencerConnectionPenaltyConfig,
      )
    } yield result

  def tryMany(
      connections: Seq[SequencerConnection],
      sequencerTrustThreshold: PositiveInt,
      sequencerLivenessMargin: NonNegativeInt,
      submissionRequestAmplification: SubmissionRequestAmplification =
        SubmissionRequestAmplification.NoAmplification,
      sequencerConnectionPoolDelays: SequencerConnectionPoolDelays =
        SequencerConnectionPoolDelays.default,
      subscriptionLivenessLimits: SubscriptionLivenessLimits = SubscriptionLivenessLimits.default,
      sequencerConnectionPenaltyConfig: SequencerConnectionPenaltyConfig =
        SequencerConnectionPenaltyConfig.default,
  )(implicit consoleEnvironment: ConsoleEnvironment): SequencerConnections =
    many(
      connections,
      sequencerTrustThreshold,
      sequencerLivenessMargin,
      submissionRequestAmplification,
      sequencerConnectionPoolDelays,
      subscriptionLivenessLimits,
      sequencerConnectionPenaltyConfig,
    ).valueOr(consoleEnvironment.raiseError)

  private[canton] def fromInternal(internal: SequencerConnectionsInternal): SequencerConnections =
    SequencerConnections
      .many(
        internal.aliasToConnection.toSeq.map { case (_, connection) =>
          SequencerConnection.fromInternal(connection)
        },
        internal.sequencerTrustThreshold,
        internal.sequencerLivenessMargin,
        SubmissionRequestAmplification.fromInternal(internal.submissionRequestAmplification),
        SequencerConnectionPoolDelays.fromInternal(internal.sequencerConnectionPoolDelays),
        SubscriptionLivenessLimits.fromInternal(internal.subscriptionLivenessLimits),
        SequencerConnectionPenaltyConfig.fromInternal(internal.sequencerConnectionPenaltyConfig),
      )
      .valueOr(err =>
        throw new IllegalStateException(
          s"Invariants of the sequencers connections don't hold: $err"
        )
      )
}

sealed trait SequencerConnectionValidation {
  private[canton] def toInternal: SequencerConnectionValidationInternal =
    this.transformInto[SequencerConnectionValidationInternal]
}

object SequencerConnectionValidation {
  object Disabled extends SequencerConnectionValidation
  object All extends SequencerConnectionValidation
  object Active extends SequencerConnectionValidation
  object ThresholdActive extends SequencerConnectionValidation
}

/** Configures the submission request amplification. Amplification makes sequencer clients send
  * eligible submission requests to multiple sequencers to overcome message loss in faulty
  * sequencers.
  *
  * @param factor
  *   The maximum number of times the submission request shall be sent.
  * @param patience
  *   How long the sequencer client should wait after an acknowledged submission to a sequencer to
  *   observe the receipt or error before it attempts to send the submission request again (possibly
  *   to a different sequencer).
  * @param confirmationResponseFactorO
  *   If defined, overrides [[factor]] when sending confirmation responses.
  * @param confirmationResponsePatienceO
  *   If defined, overrides [[patience]] when sending confirmation responses.
  */
final case class SubmissionRequestAmplification(
    factor: PositiveInt,
    patience: config.NonNegativeFiniteDuration,
    confirmationResponseFactorO: Option[PositiveInt] = None,
    confirmationResponsePatienceO: Option[config.NonNegativeFiniteDuration] = None,
) extends PrettyPrintingFromCompanion {
  override def prettyCompanion: PrettyPrintingCompanion[SubmissionRequestAmplification] =
    SubmissionRequestAmplification

  private[canton] def toInternal: SubmissionRequestAmplificationInternal =
    this.transformInto[SubmissionRequestAmplificationInternal]
}

object SubmissionRequestAmplification
    extends PrettyPrintingCompanion[SubmissionRequestAmplification] {
  override protected val pretty: Pretty[SubmissionRequestAmplification] = prettyOfClass(
    param("factor", _.factor),
    param("patience", _.patience),
    paramIfDefined("confirmationResponseFactor", _.confirmationResponseFactorO),
    paramIfDefined("confirmationResponsePatience", _.confirmationResponsePatienceO),
  )

  val NoAmplification: SubmissionRequestAmplification =
    SubmissionRequestAmplificationInternal.NoAmplification
      .transformInto[SubmissionRequestAmplification]

  private[canton] def fromInternal(
      internal: SubmissionRequestAmplificationInternal
  ): SubmissionRequestAmplification =
    internal.transformInto[SubmissionRequestAmplification]
}

/** Configures the various delays used by the sequencer connection pool.
  *
  * @param minRestartDelay
  *   Initial delay before a failed sequencer connection is restarted.
  * @param maxRestartDelay
  *   Maximum delay before a failed sequencer connection is restarted. The delay doubles at every
  *   restart up to this value, and goes back to `min_restart_delay` once a connection has stayed
  *   validated for at least `min_stable_duration`.
  * @param minStableDuration
  *   Minimum duration a sequencer connection must stay validated for its restart delay to go back
  *   to `min_restart_delay` when it fails. A connection that fails sooner keeps backing off.
  * @param warnValidationDelay
  *   The duration after which a warning is issued if a started connection still fails validation.
  * @param subscriptionRequestDelay
  *   Delay between the attempts to obtain new sequencer connections for the sequencer subscription
  *   pool, when the current number of subscriptions is below `trustThreshold` + `livenessMargin`.
  */
final case class SequencerConnectionPoolDelays(
    minRestartDelay: config.NonNegativeFiniteDuration,
    maxRestartDelay: config.NonNegativeFiniteDuration,
    minStableDuration: config.NonNegativeFiniteDuration,
    warnValidationDelay: config.NonNegativeFiniteDuration,
    subscriptionRequestDelay: config.NonNegativeFiniteDuration,
) extends PrettyPrintingFromCompanion {
  override def prettyCompanion: PrettyPrintingCompanion[SequencerConnectionPoolDelays] =
    SequencerConnectionPoolDelays

  def withWarnValidationDelay(
      delay: config.NonNegativeFiniteDuration
  ): SequencerConnectionPoolDelays =
    copy(warnValidationDelay = delay)

  def withMinStableDuration(
      duration: config.NonNegativeFiniteDuration
  ): SequencerConnectionPoolDelays =
    copy(minStableDuration = duration)

  private[canton] def toInternal: SequencerConnectionPoolDelaysInternal =
    this.transformInto[SequencerConnectionPoolDelaysInternal]
}

object SequencerConnectionPoolDelays
    extends PrettyPrintingCompanion[SequencerConnectionPoolDelays] {
  override protected val pretty: Pretty[SequencerConnectionPoolDelays] = prettyOfClass(
    param("minRestartDelay", _.minRestartDelay),
    param("maxRestartDelay", _.maxRestartDelay),
    param("minStableDuration", _.minStableDuration),
    param("warnValidationDelay", _.warnValidationDelay),
    param("subscriptionRequestDelay", _.subscriptionRequestDelay),
  )

  val default: SequencerConnectionPoolDelays =
    SequencerConnectionPoolDelaysInternal.default.transformInto[SequencerConnectionPoolDelays]

  private[canton] def fromInternal(
      internal: SequencerConnectionPoolDelaysInternal
  ): SequencerConnectionPoolDelays =
    internal.transformInto[SequencerConnectionPoolDelays]
}

/** Configuration to determine subscription liveness. Both limits must be exceeded for a
  * subscription to be considered silent.
  *
  * @param maxTimestampDelta
  *   Maximum difference between the latest aggregated event and the latest event provided by a
  *   subscription.
  * @param maxOrdinalDelta
  *   Maximum difference between the ordinal of the latest aggregated event and the ordinal of the
  *   latest event provided by a subscription.
  *
  * Setting both [[maxTimestampDelta]] and [[maxOrdinalDelta]] to 0 disables the silent subscription
  * detection.
  */
final case class SubscriptionLivenessLimits(
    maxTimestampDelta: config.NonNegativeFiniteDuration,
    maxOrdinalDelta: NonNegativeInt,
) extends PrettyPrintingFromCompanion {
  override def prettyCompanion: PrettyPrintingCompanion[SubscriptionLivenessLimits] =
    SubscriptionLivenessLimits

  private[canton] def toInternal: SubscriptionLivenessLimitsInternal =
    this.transformInto[SubscriptionLivenessLimitsInternal]
}

object SubscriptionLivenessLimits extends PrettyPrintingCompanion[SubscriptionLivenessLimits] {
  override protected val pretty: Pretty[SubscriptionLivenessLimits] = prettyOfClass(
    param("maxTimestampDelta", _.maxTimestampDelta),
    param("maxOrdinalDelta", _.maxOrdinalDelta),
  )

  val default: SubscriptionLivenessLimits =
    SubscriptionLivenessLimitsInternal.default.transformInto[SubscriptionLivenessLimits]

  private[canton] def fromInternal(
      internal: SubscriptionLivenessLimitsInternal
  ): SubscriptionLivenessLimits =
    internal.transformInto[SubscriptionLivenessLimits]
}

/** Configuration of the penalty mechanism for sequencer connections.
  *
  * @param enabled
  *   Whether the penalty mechanism is enabled. If disabled, penalties are still tracked but ignored
  *   when selecting sequencers.
  * @param decayInterval
  *   Interval at which the penalties of the sequencers in the connection pool are decayed.
  * @param halfLife
  *   Half-life of a sequencer's penalty. The penalty is reduced by half over this duration.
  * @param zeroThreshold
  *   Decayed penalties below this value are reset to 0 so that a sequencer whose penalty has been
  *   increased can start over after a bounded number of decays.
  * @param penaltyValues
  *   The penalty values applied to a sequencer for each kind of adverse event.
  */
final case class SequencerConnectionPenaltyConfig(
    enabled: Boolean,
    decayInterval: config.PositiveFiniteDuration,
    halfLife: config.PositiveFiniteDuration,
    zeroThreshold: PositiveDouble,
    penaltyValues: PenaltyValues,
) extends PrettyPrintingFromCompanion {
  override def prettyCompanion: PrettyPrintingCompanion[SequencerConnectionPenaltyConfig] =
    SequencerConnectionPenaltyConfig

  def withDecayInterval(
      interval: config.PositiveFiniteDuration
  ): SequencerConnectionPenaltyConfig =
    copy(decayInterval = interval)

  def withHalfLife(halfLife: config.PositiveFiniteDuration): SequencerConnectionPenaltyConfig =
    copy(halfLife = halfLife)

  def withZeroThreshold(zeroThreshold: PositiveDouble): SequencerConnectionPenaltyConfig =
    copy(zeroThreshold = zeroThreshold)

  def withPenaltyValues(penaltyValues: PenaltyValues): SequencerConnectionPenaltyConfig =
    copy(penaltyValues = penaltyValues)

  private[canton] def toInternal: SequencerConnectionPenaltyConfigInternal =
    this.transformInto[SequencerConnectionPenaltyConfigInternal]
}

object SequencerConnectionPenaltyConfig
    extends PrettyPrintingCompanion[SequencerConnectionPenaltyConfig] {
  override protected val pretty: Pretty[SequencerConnectionPenaltyConfig] = prettyOfClass(
    param("enabled", _.enabled),
    param("decayInterval", _.decayInterval),
    param("halfLife", _.halfLife),
    param("zeroThreshold", _.zeroThreshold),
    param("penaltyValues", _.penaltyValues),
  )

  val default: SequencerConnectionPenaltyConfig =
    SequencerConnectionPenaltyConfigInternal.default.transformInto[SequencerConnectionPenaltyConfig]

  val disabled: SequencerConnectionPenaltyConfig = default.copy(enabled = false)

  private[canton] def fromInternal(
      internal: SequencerConnectionPenaltyConfigInternal
  ): SequencerConnectionPenaltyConfig =
    internal.transformInto[SequencerConnectionPenaltyConfig]
}

/** Penalty values applied to a sequencer for each kind of adverse event. A higher value makes the
  * sequencer less preferred for longer. All values must be positive.
  *
  * @param sequencerOverloaded
  *   The sequencer refused a submission request because it is overloaded.
  * @param subscriptionError
  *   The subscription to the sequencer failed with an error.
  * @param subscriptionPermissionDenied
  *   The subscription to the sequencer failed because permission was denied.
  * @param subscriptionInactive
  *   The subscription to the sequencer became inactive.
  * @param subscriptionAggregationError
  *   The sequencer's events caused an error in the aggregation of the subscriptions.
  * @param subscriptionHandlerException
  *   The handling of the sequencer's events raised an exception.
  * @param subscriptionRetriableFailure
  *   The subscription to the sequencer failed with a retriable failure.
  * @param subscriptionNonRetriableFailure
  *   The subscription to the sequencer failed with a non-retriable failure.
  */
final case class PenaltyValues(
    sequencerOverloaded: PositiveInt,
    subscriptionError: PositiveInt,
    subscriptionPermissionDenied: PositiveInt,
    subscriptionInactive: PositiveInt,
    subscriptionAggregationError: PositiveInt,
    subscriptionHandlerException: PositiveInt,
    subscriptionRetriableFailure: PositiveInt,
    subscriptionNonRetriableFailure: PositiveInt,
) extends PrettyPrintingFromCompanion {
  override def prettyCompanion: PrettyPrintingCompanion[PenaltyValues] = PenaltyValues
}

object PenaltyValues extends PrettyPrintingCompanion[PenaltyValues] {
  override protected val pretty: Pretty[PenaltyValues] = prettyOfClass(
    param("sequencerOverloaded", _.sequencerOverloaded),
    param("subscriptionError", _.subscriptionError),
    param("subscriptionPermissionDenied", _.subscriptionPermissionDenied),
    param("subscriptionInactive", _.subscriptionInactive),
    param("subscriptionAggregationError", _.subscriptionAggregationError),
    param("subscriptionHandlerException", _.subscriptionHandlerException),
    param("subscriptionRetriableFailure", _.subscriptionRetriableFailure),
    param("subscriptionNonRetriableFailure", _.subscriptionNonRetriableFailure),
  )

  val default: PenaltyValues = PenaltyValuesInternal.default.transformInto[PenaltyValues]
}
