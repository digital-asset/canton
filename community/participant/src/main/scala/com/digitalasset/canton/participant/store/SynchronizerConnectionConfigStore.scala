// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.store

import cats.Eq
import cats.data.EitherT
import cats.syntax.apply.*
import cats.syntax.either.*
import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.data.{CantonTimestamp, SynchronizerPredecessor}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.logging.{NamedLoggerFactory, TracedLogger}
import com.digitalasset.canton.participant.store.SynchronizerConnectionConfigStore.{
  AtMostOnePhysicalActive,
  AtMostOnePhysicalLsuTarget,
  ConfigIdentifier,
  Error,
  InconsistentPredecessorLogicalSynchronizerIds,
  MissingConfigForSynchronizer,
  NoActiveSynchronizer,
  UnknownAlias,
  UnknownId,
  UnknownPsid,
}
import com.digitalasset.canton.participant.store.db.DbSynchronizerConnectionConfigStore
import com.digitalasset.canton.participant.store.memory.InMemorySynchronizerConnectionConfigStore
import com.digitalasset.canton.participant.synchronizer.{
  SynchronizerAliasResolution,
  SynchronizerConnectionConfig,
}
import com.digitalasset.canton.resource.{DbStorage, MemoryStorage, Storage}
import com.digitalasset.canton.sequencing.SequencerConnections
import com.digitalasset.canton.store.db.DbDeserializationException
import com.digitalasset.canton.topology.{
  ConfiguredPhysicalSynchronizerId,
  KnownPhysicalSynchronizerId,
  PhysicalSynchronizerId,
  SequencerId,
  SynchronizerId,
}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.MonadUtil
import com.digitalasset.canton.version.ReleaseProtocolVersion
import com.digitalasset.canton.{SequencerAlias, SynchronizerAlias}
import com.digitalasset.nonempty.NonEmpty
import slick.jdbc.{GetResult, SetParameter}

import scala.annotation.tailrec
import scala.concurrent.ExecutionContext

/** @param config
  *   Connection config for the synchronizer
  * @param status
  *   Status of the synchronizer
  * @param configuredPsid
  *   Configured physical synchronizer id. Is unknown before the first connect/handshake is made.
  * @param predecessor
  *   Is defined iff the predecessor exists and the participant was connected to it.
  */
final case class StoredSynchronizerConnectionConfig(
    config: SynchronizerConnectionConfig,
    status: SynchronizerConnectionConfigStore.Status,
    configuredPsid: ConfiguredPhysicalSynchronizerId,
    predecessor: Option[SynchronizerPredecessor],
)

/** The configured synchronizers and their connection configuration.
  *
  * Upon initial registration, the physical synchronizer id is unknown. Because of that, many
  * methods take an *optional* physical synchronizer id.
  *
  * Invariant of the store:
  *   - For a given synchronizer alias, all the configurations have the same logical synchronizer ID
  */
trait SynchronizerConnectionConfigStore extends AutoCloseable {
  protected def logger: TracedLogger
  protected implicit def ec: ExecutionContext

  def aliasResolution: SynchronizerAliasResolution

  /** Stores a synchronizer connection config together with the status. Primary identifier is the
    * (synchronizer alias, physical synchronizer id). Will return an
    * [[SynchronizerConnectionConfigStore.ConfigAlreadyExists]] error if a config for that alias and
    * physical synchronizer id already exists.
    */
  def put(
      config: SynchronizerConnectionConfig,
      status: SynchronizerConnectionConfigStore.Status,
      configuredPsid: ConfiguredPhysicalSynchronizerId,
      synchronizerPredecessor: Option[SynchronizerPredecessor],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, Error, Unit]

  /** Deletes the configuration for the given synchronizer psid. Fails if no such configuration can
    * be found.
    */
  def delete(psid: PhysicalSynchronizerId)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, UnknownPsid, Unit]

  /** Replaces the config for the given alias and physical synchronizer id. Will return an
    * [[SynchronizerConnectionConfigStore.MissingConfigForSynchronizer]] error if there is no config
    * for the (alias, physicalSynchronizerId).
    *
    * Should be used only when goal is to completely replace the config (e.g., modify synchronizer
    * of the admin API). For any other usage, [[upsert]] should be preferred.
    */
  def replace(
      configuredPsid: ConfiguredPhysicalSynchronizerId,
      config: SynchronizerConnectionConfig,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, MissingConfigForSynchronizer, Unit]

  /** If no entry exists for the given psid, insert a new config. If a config is found:
    *   - Applies the overrides if defined.
    *   - Sets the expected psid to `psid`
    *
    * @param psid
    *   Physical synchronizer id of the config
    * @param insert
    *   Data to be inserted if no entry is found
    * @param overrideSequencerConnections
    *   If defined, will replace the existing connections
    * @param overridePredecessor
    *   If defined, will replace de predecessor
    */
  def upsert(
      psid: PhysicalSynchronizerId,
      insert: (
          SynchronizerConnectionConfig,
          SynchronizerConnectionConfigStore.Status,
          Option[SynchronizerPredecessor],
      ),
      overrideSequencerConnections: Option[SequencerConnections] = None,
      overridePredecessor: Option[SynchronizerPredecessor] = None,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, Error, StoredSynchronizerConnectionConfig]

  /** Sets the sequencer IDs for the given sequencers of the given synchronizer.
    *
    * Returns an error if the connection does not exist or if a different id already exists for a
    * sequencer.
    *
    * This is better than [[replace]] because [[setSequencerIds]] works well even if there are
    * concurrent calls. Failure can happen only if inconsistent ids are set.
    */
  def setSequencerIds(
      psid: PhysicalSynchronizerId,
      sequencerIds: Map[SequencerAlias, SequencerId],
  )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, Error, Unit]

  def setPhysicalSynchronizerId(
      alias: SynchronizerAlias,
      psid: PhysicalSynchronizerId,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, Error, Unit]

  /** Retrieves the config for a given alias and id. Will return an
    * [[SynchronizerConnectionConfigStore.MissingConfigForSynchronizer]] error if there is no config
    * for the pair (alias, id).
    */
  def get(
      alias: SynchronizerAlias,
      configuredPsid: ConfiguredPhysicalSynchronizerId,
  ): Either[MissingConfigForSynchronizer, StoredSynchronizerConnectionConfig]

  /** Retrieves the config for a given id. Will return an
    * [[SynchronizerConnectionConfigStore.UnknownPsid]] error if there is no config for id.
    */
  def get(
      psid: PhysicalSynchronizerId
  ): Either[UnknownPsid, StoredSynchronizerConnectionConfig]

  def getByAlias(
      alias: SynchronizerAlias
  ): Map[ConfiguredPhysicalSynchronizerId, StoredSynchronizerConnectionConfig]

  /** Retrieves the active connection for `alias`. Return an
    * [[SynchronizerConnectionConfigStore.Error]] if the alias is unknown or if no connection is
    * active. If several active configs are found, returns an
    * [[SynchronizerConnectionConfigStore.AtMostOnePhysicalActive]] error.
    */
  def getActive(
      alias: SynchronizerAlias
  ): Either[SynchronizerConnectionConfigStore.Error, StoredSynchronizerConnectionConfig] =
    for {
      allActive <- getAllFor(alias).map(_.filter(_.status.isActive))
      configs <- NonEmpty.from(allActive).toRight(NoActiveSynchronizer(alias))
      _ <- Either.cond(
        configs.sizeIs == 1,
        (),
        AtMostOnePhysicalActive(alias, configs.map(_.configuredPsid).toSet),
      )
    } yield configs.head1

  /** Retrieves the active connection for `id`. Return an
    * [[SynchronizerConnectionConfigStore.Error]] if the id is unknown or if no connection is
    * active. If several active configs are found, returns an
    * [[SynchronizerConnectionConfigStore.AtMostOnePhysicalActive]] error.
    */
  def getActive(
      id: SynchronizerId
  ): Either[SynchronizerConnectionConfigStore.Error, StoredSynchronizerConnectionConfig] =
    for {
      alias <- aliasResolution.aliasForSynchronizerId(id).toRight(UnknownId(id))
      config <- getActive(alias)
    } yield config

  /** If the given logical synchronizer is currently active or targeted by an LSU migration, find
    * the config of the physical synchronizer in the predecessor lineage whose config upgrade time
    * (if any) is before the given `timestamp` and whose successor config upgrade time (if any) is
    * at or after the given `timestamp`. If this config state is
    * [[com.digitalasset.canton.participant.store.SynchronizerConnectionConfigStore.LsuTarget]], an
    * error is returned instead.
    *
    *   - Ignores configs with state
    *     [[com.digitalasset.canton.participant.store.SynchronizerConnectionConfigStore.Inactive]].
    *   - Ignores configs whose configured physical synchronizer ID is
    *     [[com.digitalasset.canton.topology.UnknownPhysicalSynchronizerId]]
    */
  def getActiveAt(
      id: SynchronizerId,
      timestamp: CantonTimestamp,
  ): Either[SynchronizerConnectionConfigStore.Error, StoredSynchronizerConnectionConfig] = {
    // Traverse the chain of predecessors of `current` until the upgrade time of its predecessor (if any)
    // is before the given timestamp. The search aborts if a predecessor is missing from the `candidates` map.
    @tailrec def find(
        candidates: Map[PhysicalSynchronizerId, StoredSynchronizerConnectionConfig],
        current: StoredSynchronizerConnectionConfig,
    ): Either[SynchronizerConnectionConfigStore.Error, StoredSynchronizerConnectionConfig] =
      current.predecessor match {
        case None => Right(current)
        case Some(predecessor) =>
          if (predecessor.upgradeTime < timestamp) Right(current)
          else {
            val predecessorPsid = predecessor.psid
            candidates.get(predecessorPsid) match {
              case None =>
                Left(MissingConfigForSynchronizer(ConfigIdentifier.WithPsid(predecessorPsid)))
              case Some(predecessorConfig) =>
                find(candidates, predecessorConfig)
            }
          }
      }

    for {
      alias <- aliasResolution.aliasForSynchronizerId(id).toRight(UnknownId(id))
      all = getByAlias(alias)
      _ <- Either.cond(all.nonEmpty, (), UnknownAlias(alias))
      // Completely ignore inactive synchronizer configs, as they are no longer relevant.
      withoutInactive = all.collect {
        case (KnownPhysicalSynchronizerId(psid), config)
            if config.status != SynchronizerConnectionConfigStore.Inactive =>
          psid -> config
      }
      actives = withoutInactive.values.filter { config =>
        // The store invariants should ensure that there's at most one `Active` config.
        // Moreover, the protocol for setting the status ensures that
        // there can be at most one active or hard-migrating source config
        // (modulo race conditions between the checks),
        // as long as we don't perform a hard domain migration off an LsuSource.
        config.status == SynchronizerConnectionConfigStore.Active ||
        config.status == SynchronizerConnectionConfigStore.HardMigratingSource
      }
      _ <- Either.cond(
        actives.sizeIs <= 1,
        (),
        AtMostOnePhysicalActive(alias, actives.map(_.configuredPsid).toSet),
      )
      targets =
        withoutInactive.values.filter(_.status == SynchronizerConnectionConfigStore.LsuTarget)
      _ <- Either.cond(
        targets.sizeIs <= 1,
        (),
        AtMostOnePhysicalLsuTarget(alias, targets.map(_.configuredPsid).toSet),
      )
      head <- targets.headOption.orElse(actives.headOption).toRight(NoActiveSynchronizer(alias))
      atTimestamp <- find(withoutInactive, head)
      _ <- Either.cond(
        atTimestamp.status != SynchronizerConnectionConfigStore.LsuTarget,
        (),
        NoActiveSynchronizer(alias),
      )
    } yield atTimestamp
  }

  /** Sets the status of all configs whose status is currently
    * [[com.digitalasset.canton.participant.store.SynchronizerConnectionConfigStore.LsuTarget]] to
    * [[com.digitalasset.canton.participant.store.SynchronizerConnectionConfigStore.Inactive]] if
    * their
    * [[com.digitalasset.canton.participant.store.StoredSynchronizerConnectionConfig.configuredPsid]]
    * is smaller than `boundExclusive`.
    */
  def deactivatePriorLsuTargets(upperBoundExclusive: PhysicalSynchronizerId)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SynchronizerConnectionConfigStore.Error, Unit] = {
    val configuredBound = KnownPhysicalSynchronizerId(upperBoundExclusive)
    for {
      alias <- EitherT.fromOption[FutureUnlessShutdown](
        aliasResolution.aliasForSynchronizerId(upperBoundExclusive.logical),
        UnknownId(upperBoundExclusive.logical),
      )
      allConfigs <- EitherT.fromEither[FutureUnlessShutdown](getAllFor(alias))
      priorsToDeactivate = allConfigs.filter { config =>
        import scala.math.Ordered.orderingToOrdered
        config.status == SynchronizerConnectionConfigStore.LsuTarget && config.configuredPsid < configuredBound
      }
      _ = logger.info(
        s"Deactivating the synchronizer connection configs subsumed by the new LSU target $upperBoundExclusive: ${priorsToDeactivate
            .mkString(", ")}"
      )
      _ <- MonadUtil.sequentialTraverse_(priorsToDeactivate) { config =>
        setStatus(alias, config.configuredPsid, SynchronizerConnectionConfigStore.Inactive)
      }
    } yield ()
  }

  /** Retrieves all configured synchronizers connection configs
    */
  def getAll(): Seq[StoredSynchronizerConnectionConfig]

  /** Ensures a configured psid can be the successor of another one.
    */
  protected def predecessorCompatibilityCheck(
      configuredPsid: ConfiguredPhysicalSynchronizerId,
      synchronizerPredecessor: Option[SynchronizerPredecessor],
  ): Either[Error, Unit] =
    (configuredPsid.toOption, synchronizerPredecessor)
      .mapN((_, _))
      .map { case (psid, SynchronizerPredecessor(predecessorPsid, _, _)) =>
        Either.cond(
          psid.logical == predecessorPsid.logical,
          (),
          InconsistentPredecessorLogicalSynchronizerIds(
            currentPsid = psid,
            predecessorPsid = predecessorPsid,
          ),
        )
      }
      .getOrElse(Right(()))

  /*
  Internal method that queries the DB (bypassing the cache for the DB store)
  Exposing as protected to reduce code duplication
   */
  protected def getAllForAliasInternal(
      alias: SynchronizerAlias
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Seq[StoredSynchronizerConnectionConfig]]

  def getAllFor(
      alias: SynchronizerAlias
  ): Either[UnknownAlias, NonEmpty[Seq[StoredSynchronizerConnectionConfig]]]

  def getAllFor(
      id: SynchronizerId
  ): Either[UnknownId, NonEmpty[Seq[StoredSynchronizerConnectionConfig]]] = for {
    alias <- aliasResolution.aliasForSynchronizerId(id).toRight(UnknownId(id))
    configs <- getAllFor(alias).leftMap(_ => UnknownId(id))
  } yield configs

  def getAllStatusesFor(
      id: SynchronizerId
  ): Either[UnknownId, NonEmpty[Seq[SynchronizerConnectionConfigStore.Status]]] =
    getAllFor(id).map(_.map(_.status))

  /** Dump and refresh all connection configs. Used when a warm participant replica becomes active
    * to ensure it has accurate configs cached.
    */
  def refreshCache()(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit]

  /** Clears the config cache. Used when a participant replica becomes passive.
    */
  def clearCache()(implicit traceContext: TraceContext): Unit

  /** Set the synchronizer configuration status */
  def setStatus(
      alias: SynchronizerAlias,
      configuredPsid: ConfiguredPhysicalSynchronizerId,
      status: SynchronizerConnectionConfigStore.Status,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SynchronizerConnectionConfigStore.Error, Unit]
}

object SynchronizerConnectionConfigStore {

  sealed trait Status extends Serializable with Product with PrettyPrintingFromCompanion {
    def dbType: Char
    def canMigrateTo: Boolean
    def canMigrateFrom: Boolean
    def isActive: Boolean
    def kind: String

    override def prettyCompanion: PrettyPrintingCompanion[Status.this.type] = Status
  }

  object Status extends PrettyPrintingCompanion[Status] {

    implicit val eqStatus: Eq[Status] = Eq.fromUniversalEquals
    override protected val pretty: Pretty[Status] = prettyOfString(_.kind)
  }

  implicit val setParameterStatus: SetParameter[Status] = (f, pp) => pp >> f.dbType.toString

  val allStatuses: Seq[Status] =
    Seq(Active, HardMigratingTarget, HardMigratingSource, Inactive, LsuTarget, LsuSource)

  private def checkStatuses(): Unit =
    allStatuses.groupBy(_.dbType).foreach { case (dbType, statuses) =>
      if (statuses.sizeIs > 1)
        throw new IllegalArgumentException(
          s"Several statuses found for type $dbType but only one allowed: $statuses"
        )
    }
  checkStatuses()

  implicit val getResultStatus: GetResult[Status] = GetResult { r =>
    val found = r.nextString()
    allStatuses
      .find(x => found.headOption.contains(x.dbType))
      .getOrElse(
        throw new DbDeserializationException(s"Failed to deserialize connection status: $found")
      )
  }

  case object Active extends Status {
    val dbType: Char = 'A'
    val canMigrateTo: Boolean = true
    val canMigrateFrom: Boolean = true
    val isActive: Boolean = true
    override val kind = "Active"
  }

  // Hard migration
  case object HardMigratingSource extends Status {
    val dbType: Char = 'S'
    val canMigrateTo: Boolean = false
    val canMigrateFrom: Boolean = true
    val isActive: Boolean = false
    override val kind = "HardMigratingSource"
  }
  case object HardMigratingTarget extends Status {
    val dbType: Char = 'T'
    val canMigrateTo: Boolean = true
    val canMigrateFrom: Boolean = false
    val isActive: Boolean = false
    override val kind = "HardMigratingTarget"
  }

  // For logical synchronizer upgrades
  case object LsuSource extends Status {
    val dbType: Char = 'F' // F as in From. S would be better but it is already taken.
    val canMigrateTo: Boolean = false
    val canMigrateFrom: Boolean = true

    // cannot connect to the synchronizer anymore
    val isActive: Boolean = false

    override val kind = "LSU source"
  }

  // For logical synchronizer upgrades
  case object LsuTarget extends Status {
    val dbType: Char = 'U'
    val canMigrateTo: Boolean = true
    val canMigrateFrom: Boolean = false

    // inactive so that we cannot yet connect to the synchronizer
    val isActive: Boolean = false

    override val kind = "LSU target"
  }

  case object Inactive extends Status {
    val dbType: Char = 'I'
    val canMigrateTo: Boolean =
      false // we can not downgrade as we might have pruned all important state
    val canMigrateFrom: Boolean = false
    val isActive: Boolean = false
    override val kind = "Inactive"
  }

  /** From the point of view of [[SynchronizerConnectionConfigStore]], a config can be identified
    * by:
    *   - ([[SynchronizerAlias]], [[ConfiguredPhysicalSynchronizerId]]), where the second component
    *     can be [[com.digitalasset.canton.topology.UnknownPhysicalSynchronizerId]] or
    *     [[com.digitalasset.canton.topology.KnownPhysicalSynchronizerId]]
    *   - [[PhysicalSynchronizerId]]
    *
    * Both are equivalent since the physical synchronizer id is guaranteed to be unique in the
    * store. This trait allows to offer the two interfaces for the operations.
    */
  private[store] sealed trait ConfigIdentifier extends Product with Serializable
  private[store] object ConfigIdentifier {
    final case class WithPsid(psid: PhysicalSynchronizerId) extends ConfigIdentifier {
      override def toString: String = psid.toString
    }
    final case class WithAlias(
        alias: SynchronizerAlias,
        configuredPsid: ConfiguredPhysicalSynchronizerId,
    ) extends ConfigIdentifier {
      override def toString: String = s"($alias, $configuredPsid)"
    }
  }

  sealed trait Error extends Serializable with Product {
    def message: String
  }
  final case class AtMostOnePhysicalActive(
      alias: SynchronizerAlias,
      ids: Set[ConfiguredPhysicalSynchronizerId],
  ) extends Error {
    override def message: String =
      s"At most one physical synchronizer should be active for `$alias`. Found: $ids"
  }
  final case class AtMostOnePhysicalLsuTarget(
      alias: SynchronizerAlias,
      ids: Set[ConfiguredPhysicalSynchronizerId],
  ) extends Error {
    override def message: String =
      s"At most one physical synchronizer should be the LSU target for `$alias`. Found: $ids"
  }
  final case class ConfigAlreadyExists(
      alias: SynchronizerAlias,
      id: ConfiguredPhysicalSynchronizerId,
  ) extends Error {
    override def message: String =
      s"Connection for synchronizer with alias `$alias` and id `$id` already exists."
  }

  final case class InconsistentLogicalSynchronizerIds(
      alias: SynchronizerAlias,
      newPsid: PhysicalSynchronizerId,
      existingPsid: PhysicalSynchronizerId,
  ) extends Error {
    val message =
      s"Synchronizer with id $newPsid and alias $alias cannot be registered because existing id `$existingPsid` is for a different logical synchronizer"
  }

  final case class InconsistentPredecessorLogicalSynchronizerIds(
      currentPsid: PhysicalSynchronizerId,
      predecessorPsid: PhysicalSynchronizerId,
  ) extends Error {
    val message =
      s"Synchronizer with id $predecessorPsid cannot be the predecessor of $currentPsid because their logical IDs are incompatible"
  }

  final case class InconsistentSequencerIds(
      psid: PhysicalSynchronizerId,
      sequencerIds: Map[SequencerAlias, SequencerId],
      details: String,
  ) extends Error {
    val message =
      s"Connection for synchronizer $psid cannot be updated to set ids $sequencerIds: $details."
  }

  final case class LsuOngoing(
      predecessorPsid: PhysicalSynchronizerId,
      successorPsid: PhysicalSynchronizerId,
  ) extends Error {
    val message =
      s"The operation is not allowed when an LSU is ongoing. Found LSU from $predecessorPsid to $successorPsid."
  }

  final case class MissingConfigForSynchronizer(
      id: String
  ) extends Error {
    override def message: String =
      s"Synchronizer with $id is missing. Has the synchronizer been registered?"
  }

  object MissingConfigForSynchronizer {
    def apply(id: ConfigIdentifier): MissingConfigForSynchronizer =
      MissingConfigForSynchronizer(id.toString)
  }

  final case class NoActiveSynchronizer(
      alias: SynchronizerAlias
  ) extends Error {
    override def message: String =
      s"No active synchronizer connection found for `$alias`."
  }
  final case class LogicalSynchronizerIdAlreadyAdded(
      psid: PhysicalSynchronizerId,
      alias: SynchronizerAlias,
      existingAlias: SynchronizerAlias,
  ) extends Error {
    val message =
      s"Synchronizer with id $psid cannot be registered with alias $alias because logical synchronizer ${psid.logical} is already registered with alias $existingAlias"
  }
  final case class SynchronizerIdAlreadyAdded(
      psid: PhysicalSynchronizerId,
      existingAlias: SynchronizerAlias,
  ) extends Error {
    val message =
      s"Synchronizer with id $psid is already registered with alias $existingAlias"
  }
  final case class UnknownAlias(
      alias: SynchronizerAlias
  ) extends Error {
    override def message: String =
      s"Synchronizer with alias `$alias` is unknown. Has the synchronizer been registered?"
  }
  final case class UnknownId(id: SynchronizerId) extends Error {
    override def message: String =
      s"Synchronizer with id `$id` is unknown. Has the synchronizer been registered?"
  }
  final case class UnknownPsid(id: PhysicalSynchronizerId) extends Error {
    override def message: String =
      s"Synchronizer with id `$id` is unknown. Has the synchronizer been registered?"
  }

  def create(
      storage: Storage,
      releaseProtocolVersion: ReleaseProtocolVersion,
      aliasResolution: SynchronizerAliasResolution,
      timeouts: ProcessingTimeout,
      loggerFactory: NamedLoggerFactory,
  )(implicit
      ec: ExecutionContext,
      traceContext: TraceContext,
  ): FutureUnlessShutdown[SynchronizerConnectionConfigStore] =
    storage match {
      case _: MemoryStorage =>
        FutureUnlessShutdown.pure(
          new InMemorySynchronizerConnectionConfigStore(aliasResolution, loggerFactory)
        )
      case dbStorage: DbStorage =>
        new DbSynchronizerConnectionConfigStore(
          dbStorage,
          releaseProtocolVersion,
          aliasResolution,
          timeouts,
          loggerFactory,
        ).initialize()
    }
}
