// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.synchronizer

import cats.Eq
import cats.syntax.either.*
import cats.syntax.eq.*
import cats.syntax.option.*
import cats.syntax.traverse.*
import com.digitalasset.canton.ProtoDeserializationError.InvariantViolation
import com.digitalasset.canton.SynchronizerAlias
import com.digitalasset.canton.admin.participant.v30
import com.digitalasset.canton.config.SynchronizerTimeTrackerConfig
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.sequencing.{GrpcSequencerConnection, SequencerConnections}
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.time.NonNegativeFiniteDuration
import com.digitalasset.canton.topology.PhysicalSynchronizerId
import com.digitalasset.canton.util.OptionUtil
import com.digitalasset.canton.version.*
import monocle.syntax.all.*

/** The synchronizer connection configuration object
  *
  * @param synchronizerAlias
  *   alias to be used internally to refer to this synchronizer connection
  * @param sequencerConnections
  *   Configuration for the sequencers. In case of BFT synchronizer - there could be sequencers with
  *   multiple connections. Each sequencer can also support high availability, so multiple endpoints
  *   could be provided for each individual sequencer.
  * @param manualConnect
  *   if set to true (default false), the synchronizer is not connected automatically on startup.
  * @param psid
  *   if the synchronizer id is known, then it can be passed as an argument. during the handshake,
  *   the participant will check that the synchronizer id on the remote port is indeed the one given
  *   in the configuration. the synchronizer id can not be faked by a synchronizer. therefore, this
  *   additional check can be used to really ensure that you are talking to the right synchronizer.
  * @param priority
  *   the priority of this synchronizer connection. if there are more than one synchronizer
  *   connections, the
  *   [[com.digitalasset.canton.participant.protocol.submission.routing.TransactionRoutingProcessor]]
  *   will pick the synchronizer connection with the highest priority if possible.
  * @param initialRetryDelay
  *   synchronizer connections are "resilient". i.e. if a connection is lost, the system will keep
  *   trying to reconnect to a synchronizer.
  * @param maxRetryDelay
  *   control the backoff parameter such that the retry interval does not grow above this value
  * @param timeTracker
  *   the synchronizer time tracker settings. don't change it unless you know what you are doing.
  * @param initializeFromTrustedSynchronizer
  *   if false will automatically generate a SynchronizerTrustCertificate when connecting to a new
  *   synchronizer.
  * @param disableAuthorizedStoreDispatching
  *   if true, the transactions of the authorized store are not pushed to this synchronizer. Set
  *   when the operator provides the onboarding transactions at registration.
  */
final case class SynchronizerConnectionConfig(
    synchronizerAlias: SynchronizerAlias,
    sequencerConnections: SequencerConnections,
    manualConnect: Boolean = false,
    // TODO(#26021) Consider accepting both lsid and psid
    psid: Option[PhysicalSynchronizerId] = None,
    priority: Int = 0,
    initialRetryDelay: Option[NonNegativeFiniteDuration] = None,
    maxRetryDelay: Option[NonNegativeFiniteDuration] = None,
    timeTracker: SynchronizerTimeTrackerConfig = SynchronizerTimeTrackerConfig(),
    initializeFromTrustedSynchronizer: Boolean = false,
    // TODO(#34022): remove once the authorized store is removed
    disableAuthorizedStoreDispatching: Boolean = false,
) extends HasVersionedWrapper[SynchronizerConnectionConfig]
    with PrettyPrintingFromCompanion {

  /** Merges this connection config with provided config, but only if the provided config is
    * subsumed by this config. The provided configuration is considered subsumed, if all its
    * settings are also included in this configuration, with the following exceptions:
    *
    *   - the field `synchronizerId` may be set in either or none of the configs, but if it's set in
    *     both, it must be the same synchronizer id.
    *   - the provided sequencer connections must all be included in this config's sequencer
    *     connections with the same sequencer alias. The SequencerConnections' sequencerId fields
    *     may be set in either or none of the two configs, but if it's set in both, it must be the
    *     same sequencer id.
    *   - the field `disableAuthorizedStoreDispatching` is true in the merged configuration if it is
    *     true in either config.
    * @return
    *   either the merged configuration if the other configuration is subsumed by this
    *   configuration, or an error
    */
  def subsumeMerge(
      other: SynchronizerConnectionConfig
  ): Either[String, SynchronizerConnectionConfig] =
    other match {
      case SynchronizerConnectionConfig(
            `synchronizerAlias`,
            SequencerConnections(
              otherAliasToConnection,
              `sequencerConnections`.sequencerTrustThreshold,
              `sequencerConnections`.`sequencerLivenessMargin`,
              `sequencerConnections`.submissionRequestAmplification,
              `sequencerConnections`.sequencerConnectionPoolDelays,
              `sequencerConnections`.subscriptionLivenessLimits,
              `sequencerConnections`.`sequencerConnectionPenaltyConfig`,
            ),
            `manualConnect`,
            otherSynchronizerId,
            `priority`,
            `initialRetryDelay`,
            `maxRetryDelay`,
            `timeTracker`,
            `initializeFromTrustedSynchronizer`,
            otherDisableAuthorizedStoreDispatching,
          ) =>
        val unknownAliases =
          otherAliasToConnection.keySet.diff(sequencerConnections.aliasToConnection.keySet)
        for {
          updatedSynchronizerId <- mergeOrRequireEqual(psid, otherSynchronizerId)
          _ <- Either.cond(
            unknownAliases.isEmpty,
            (),
            s"new synchronizer connection contains aliases not present in the existing configuration: ${unknownAliases
                .mkString(", ")}",
          )
          updatedConnections <- sequencerConnections.aliasToConnection.toSeq.toNEF
            .traverse { case (_, thisConnection: GrpcSequencerConnection) =>
              otherAliasToConnection
                .get(thisConnection.sequencerAlias)
                .traverse {
                  case GrpcSequencerConnection(
                        otherEndPoints,
                        `thisConnection`.transportSecurity,
                        `thisConnection`.customTrustCertificates,
                        `thisConnection`.sequencerAlias,
                        otherSequencerId,
                      ) =>
                    val unknownEndpoints = otherEndPoints.toSet -- thisConnection.endpoints
                    for {
                      updatedSequencerId <- mergeOrRequireEqual(
                        thisConnection.sequencerId,
                        otherSequencerId,
                      )
                      _ <- Either.cond(
                        unknownEndpoints.isEmpty,
                        (),
                        s"new sequencer connection ${thisConnection.sequencerAlias} contains endpoints that are not present in the existing configuration: ${unknownEndpoints
                            .mkString(", ")}",
                      )
                    } yield thisConnection
                      .focus(_.endpoints)
                      // The check above ensures 'other' only contains existing endpoints.
                      // We use .modify solely to satisfy the NonEmpty type constraints.
                      .modify(_.++(otherEndPoints))
                      .focus(_.sequencerId)
                      .replace(updatedSequencerId)
                  case otherConnection =>
                    Left(
                      s"new sequencer connection $otherConnection does not subsume the previously existing sequencer connection $thisConnection"
                    )
                }
                .map(_.getOrElse(thisConnection))
            }
          updatedSequencerConnections <- SequencerConnections.many(
            updatedConnections,
            sequencerConnections.sequencerTrustThreshold,
            sequencerConnections.sequencerLivenessMargin,
            sequencerConnections.submissionRequestAmplification,
            sequencerConnections.sequencerConnectionPoolDelays,
            sequencerConnections.subscriptionLivenessLimits,
            sequencerConnections.sequencerConnectionPenaltyConfig,
          )
        } yield this.copy(
          psid = updatedSynchronizerId,
          sequencerConnections = updatedSequencerConnections,
          disableAuthorizedStoreDispatching =
            disableAuthorizedStoreDispatching || otherDisableAuthorizedStoreDispatching,
        )
      case _ =>
        Left("the new synchronizer config does not subsume the existing synchronizer config")
    }

  /** If both options are Some, then both need to contain the same value, otherwise return the value
    * that was Some or None, if neither option contains a value.
    */
  private def mergeOrRequireEqual[A: Eq](a: Option[A], b: Option[A]): Either[String, Option[A]] =
    (a, b) match {
      case (Some(aa), Some(bb)) => Either.cond(aa === bb, a, s"Mismatch ($a != $b)")
      case _ => Right(a.orElse(b))
    }

  override protected def companionObj = SynchronizerConnectionConfig

  override def prettyCompanion: PrettyPrintingCompanion[SynchronizerConnectionConfig] =
    SynchronizerConnectionConfig

  def toProtoV30: v30.SynchronizerConnectionConfig =
    v30.SynchronizerConnectionConfig(
      synchronizerAlias = synchronizerAlias.unwrap,
      sequencerConnections = sequencerConnections.toProtoV30.some,
      manualConnect = manualConnect,
      physicalSynchronizerId = psid.fold("")(_.toProtoPrimitive),
      priority = priority,
      initialRetryDelay = initialRetryDelay.map(_.toProtoPrimitive),
      maxRetryDelay = maxRetryDelay.map(_.toProtoPrimitive),
      timeTracker = timeTracker.toProtoV30.some,
      initializeFromTrustedSynchronizer = initializeFromTrustedSynchronizer,
      disableAuthorizedStoreDispatching = disableAuthorizedStoreDispatching,
    )
}

object SynchronizerConnectionConfig
    extends HasVersionedMessageCompanion[SynchronizerConnectionConfig]
    with HasVersionedMessageCompanionDbHelpers[SynchronizerConnectionConfig]
    with PrettyPrintingCompanion[SynchronizerConnectionConfig] {

  implicit val eqSynchronizerConnectionConfig: Eq[SynchronizerConnectionConfig] =
    Eq.fromUniversalEquals

  val supportedProtoVersions: SupportedProtoVersions = SupportedProtoVersions(
    ProtoVersion(30) -> ProtoCodec(
      ProtocolVersion.minimum,
      supportedProtoVersion(v30.SynchronizerConnectionConfig)(fromProtoV30),
      _.toProtoV30,
    )
  )
  override def name: String = "synchronizer connection config"

  def fromProtoV30(
      synchronizerConnectionConfigP: v30.SynchronizerConnectionConfig
  ): ParsingResult[SynchronizerConnectionConfig] = {
    val v30.SynchronizerConnectionConfig(
      synchronizerAlias,
      sequencerConnectionsPO,
      manualConnect,
      synchronizerId,
      priority,
      initialRetryDelayP,
      maxRetryDelayP,
      timeTrackerP,
      initializeFromTrustedSynchronizer,
      disableAuthorizedStoreDispatching,
    ) =
      synchronizerConnectionConfigP
    for {
      alias <- SynchronizerAlias
        .create(synchronizerAlias)
        .leftMap(err => InvariantViolation(s"SynchronizerConnectionConfig.synchronizer_alias", err))
      sequencerConnections <- ProtoConverter
        .required("sequencerConnections", sequencerConnectionsPO)
        .flatMap(SequencerConnections.fromProtoV30)
      psidO <- OptionUtil
        .emptyStringAsNone(synchronizerId)
        .traverse(PhysicalSynchronizerId.fromProtoPrimitive(_, "physical_synchronizer_id"))
      initialRetryDelay <- initialRetryDelayP.traverse(
        NonNegativeFiniteDuration.fromProtoPrimitive("initialRetryDelay")
      )
      maxRetryDelay <- maxRetryDelayP.traverse(
        NonNegativeFiniteDuration.fromProtoPrimitive("maxRetryDelay")
      )
      timeTracker <- ProtoConverter.parseRequired(
        SynchronizerTimeTrackerConfig.fromProto,
        "timeTracker",
        timeTrackerP,
      )
    } yield SynchronizerConnectionConfig(
      alias,
      sequencerConnections,
      manualConnect,
      psidO,
      priority,
      initialRetryDelay,
      maxRetryDelay,
      timeTracker,
      initializeFromTrustedSynchronizer,
      disableAuthorizedStoreDispatching,
    )
  }

  override protected val pretty: Pretty[SynchronizerConnectionConfig] =
    prettyOfClass(
      param("synchronizer", _.synchronizerAlias),
      paramIfDefined("physicalSynchronizerId", _.psid),
      param("sequencerConnections", _.sequencerConnections),
      param("manualConnect", _.manualConnect),
      paramIfDefined("priority", x => Option.when(x.priority =!= 0)(x.priority)),
      paramIfDefined("initialRetryDelay", _.initialRetryDelay),
      paramIfDefined("maxRetryDelay", _.maxRetryDelay),
      paramIfNotDefault("timeTracker", _.timeTracker, SynchronizerTimeTrackerConfig()),
      paramIfNotDefault(
        "initializeFromTrustedSynchronizer",
        _.initializeFromTrustedSynchronizer,
        false,
      ),
      paramIfNotDefault(
        "disableAuthorizedStoreDispatching",
        _.disableAuthorizedStoreDispatching,
        false,
      ),
    )
}
