// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.store.db

import cats.data.EitherT
import cats.syntax.bifunctor.*
import cats.syntax.either.*
import cats.syntax.eq.*
import cats.syntax.foldable.*
import cats.syntax.functorFilter.*
import cats.syntax.option.*
import com.daml.nameof.NameOf.functionFullName
import com.digitalasset.canton.concurrent.FutureSupervisor
import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.data.SynchronizerPredecessor
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{FutureUnlessShutdown, LifeCycle}
import com.digitalasset.canton.logging.NamedLoggerFactory
import com.digitalasset.canton.participant.store.SynchronizerConnectionConfigStore.{
  Active,
  AtMostOnePhysicalActive,
  ConfigAlreadyExists,
  ConfigIdentifier,
  Error,
  InconsistentLogicalSynchronizerIds,
  InconsistentSequencerIds,
  LogicalSynchronizerIdAlreadyAdded,
  LsuOngoing,
  LsuSource,
  LsuTarget,
  MissingConfigForSynchronizer,
  Status,
  StatusTransition,
  SynchronizerIdAlreadyAdded,
  UnknownAlias,
  UnknownPsid,
}
import com.digitalasset.canton.participant.store.{
  StoredSynchronizerConnectionConfig,
  SynchronizerConnectionConfigStore,
}
import com.digitalasset.canton.participant.synchronizer.{
  SynchronizerAliasResolution,
  SynchronizerConnectionConfig,
}
import com.digitalasset.canton.resource.DbStorage.DbAction
import com.digitalasset.canton.resource.{DbStorage, DbStore}
import com.digitalasset.canton.sequencing.SequencerConnections
import com.digitalasset.canton.topology.{
  ConfiguredPhysicalSynchronizerId,
  KnownPhysicalSynchronizerId,
  PhysicalSynchronizerId,
  SequencerId,
  UnknownPhysicalSynchronizerId,
}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.{EitherTUtil, FailureMode, SimpleExecutionQueue}
import com.digitalasset.canton.version.ReleaseProtocolVersion
import com.digitalasset.canton.{SequencerAlias, SynchronizerAlias}
import com.digitalasset.nonempty.NonEmpty
import monocle.macros.syntax.lens.*
import slick.dbio
import slick.dbio.DBIOAction
import slick.jdbc.canton.SQLActionBuilder
import slick.jdbc.{SetParameter, TransactionIsolation}

import scala.collection.concurrent.TrieMap
import scala.concurrent.ExecutionContext

class DbSynchronizerConnectionConfigStore private[store] (
    override protected val storage: DbStorage,
    releaseProtocolVersion: ReleaseProtocolVersion,
    val aliasResolution: SynchronizerAliasResolution,
    override protected val timeouts: ProcessingTimeout,
    override protected val loggerFactory: NamedLoggerFactory,
)(implicit protected val ec: ExecutionContext)
    extends SynchronizerConnectionConfigStore
    with DbStore {

  import storage.api.*
  import storage.converters.*

  import com.digitalasset.canton.resource.DbStorage.dbEitherT
  import DbStorage.Implicits.*

  // Eagerly maintained cache of synchronizer config indexed by SynchronizerAlias
  private val synchronizerConfigCache =
    TrieMap.empty[
      SynchronizerAlias,
      Map[ConfiguredPhysicalSynchronizerId, StoredSynchronizerConnectionConfig],
    ]

  private implicit val setParameterSynchronizerConnectionConfig
      : SetParameter[SynchronizerConnectionConfig] =
    SynchronizerConnectionConfig.getVersionedSetParameter(releaseProtocolVersion.v)

  private implicit val setParameterSynchronizerPredecessor
      : SetParameter[Option[SynchronizerPredecessor]] =
    SynchronizerPredecessor.getVersionedSetParameterO

  // Serializes DB mutations together with their eager cache updates.
  // Without this, two Serializable DB transactions can commit in order A -> B while their
  // post-commit `.map` callbacks run out of order (B -> A) on `ec`, leaving stale state in
  // `synchronizerConfigCache`.
  private val executionQueue = new SimpleExecutionQueue(
    name = "synchronizer-connection-config-store-queue",
    futureSupervisor = FutureSupervisor.Noop,
    timeouts = timeouts,
    loggerFactory = loggerFactory,
    logTaskTiming = false,
    failureMode = FailureMode.ContinueAfterFailure,
  )

  override protected def onClosed(): Unit = {
    LifeCycle.close(executionQueue)(logger)
    super.onClosed()
  }

  private def filter(id: ConfigIdentifier): SQLActionBuilder = id match {
    case ConfigIdentifier.WithPsid(psid) =>
      sql"physical_synchronizer_id=$psid"
    case ConfigIdentifier.WithAlias(alias, KnownPhysicalSynchronizerId(psid)) =>
      sql"synchronizer_alias=$alias and physical_synchronizer_id=$psid"
    case ConfigIdentifier.WithAlias(alias, UnknownPhysicalSynchronizerId) =>
      sql"synchronizer_alias=$alias and physical_synchronizer_id is null"
  }

  // Load all configs from the DB into the cache.
  // Not queued on `executionQueue` because it is either called before the store is exposed
  // (during `create`) or from inside `refreshCache`'s queued task.
  private[store] def initialize()(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[SynchronizerConnectionConfigStore] =
    getAllInternal.map { configs =>
      synchronizerConfigCache
        .addAll(
          configs
            .groupMap(_.config.synchronizerAlias)(config => config.configuredPsid -> config)
            .view
            .mapValues(_.toMap)
        )
        .discard

      this
    }
  private def getInternalQuery(configId: ConfigIdentifier) = {
    import DbStorage.Implicits.BuilderChain.*

    val baseQuery =
      sql"""select config, status, physical_synchronizer_id, synchronizer_predecessor from par_synchronizer_connection_configs where """

    (baseQuery ++ filter(configId))
      .as[
        (
            SynchronizerConnectionConfig,
            Status,
            ConfiguredPhysicalSynchronizerId,
            Option[SynchronizerPredecessor],
        )
      ]
      .map {
        _.headOption.map((StoredSynchronizerConnectionConfig.apply _).tupled)
      }
  }

  private def getInternal(configId: ConfigIdentifier)(implicit
      traceContext: TraceContext
  ): EitherT[
    FutureUnlessShutdown,
    MissingConfigForSynchronizer,
    StoredSynchronizerConnectionConfig,
  ] = {

    val query = getInternalQuery(configId)

    EitherT {
      storage
        .query(
          query,
          functionFullName,
        )
        .map(_.toRight(MissingConfigForSynchronizer(configId)))
    }
  }

  protected def getAllForAliasInternal(
      alias: SynchronizerAlias
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Seq[StoredSynchronizerConnectionConfig]] = {
    val baseQuery =
      sql"""select config, status, physical_synchronizer_id from par_synchronizer_connection_configs where synchronizer_alias=$alias"""

    val query = baseQuery.as[
      (
          SynchronizerConnectionConfig,
          Status,
          ConfiguredPhysicalSynchronizerId,
          Option[SynchronizerPredecessor],
      )
    ]

    storage
      .query(
        query.map(_.map((StoredSynchronizerConnectionConfig.apply _).tupled)),
        functionFullName,
      )
  }

  private def getAllInternal(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Seq[StoredSynchronizerConnectionConfig]] =
    storage.query(
      sql"""select config, status, physical_synchronizer_id, synchronizer_predecessor from par_synchronizer_connection_configs"""
        .as[
          (
              SynchronizerConnectionConfig,
              Status,
              ConfiguredPhysicalSynchronizerId,
              Option[SynchronizerPredecessor],
          )
        ]
        .map(_.map((StoredSynchronizerConnectionConfig.apply _).tupled)),
      functionFullName,
    )

  override def refreshCache()(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] =
    executionQueue.executeUS(
      {
        synchronizerConfigCache.clear()
        initialize().map(_ => ())
      },
      "refreshCache",
    )

  override def clearCache()(implicit traceContext: TraceContext): Unit =
    synchronizerConfigCache.clear()

  override def put(
      config: SynchronizerConnectionConfig,
      status: Status,
      configuredPsid: ConfiguredPhysicalSynchronizerId,
      synchronizerPredecessor: Option[SynchronizerPredecessor],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, Error, Unit] = executionQueue.executeEUS(
    {
      val synchronizerAlias = config.synchronizerAlias

      configuredPsid.toOption match {
        case None =>
          getAllFor(synchronizerAlias) match {
            case Right(existingConfigs)
                if existingConfigs.exists(c =>
                  c.config === config && c.configuredPsid.isDefined && c.predecessor === synchronizerPredecessor && c.status === status
                ) =>
              logger.info(
                s"Not adding connection for ($synchronizerAlias, $configuredPsid) to the store because ($synchronizerAlias, ${existingConfigs
                    .map(_.configuredPsid)}) already exists"
              )

              // If the connection already exists for a defined synchronizer id, we want to avoid inserting the data again with None
              EitherTUtil.unitUS

            case _ =>
              putInternal(config, status, configuredPsid, synchronizerPredecessor)
          }

        case Some(_) => putInternal(config, status, configuredPsid, synchronizerPredecessor)
      }
    },
    s"put(${config.synchronizerAlias}, $configuredPsid)",
  )

  override def delete(
      psid: PhysicalSynchronizerId
  )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, UnknownPsid, Unit] =
    executionQueue.executeEUS(
      {
        // return the deleted rows so that we can log exactly what was deleted,
        // in case users want to reconstruct the config again.
        val queryAndDelete = for {
          existingConfig <- getInternalQuery(ConfigIdentifier.WithPsid(psid))
          numRowsDeleted <-
            sqlu"delete from par_synchronizer_connection_configs where physical_synchronizer_id=$psid"
        } yield (numRowsDeleted, existingConfig)

        EitherT
          .right[UnknownPsid](
            storage
              .queryAndUpdate(
                queryAndDelete.transactionally,
                functionFullName,
              )(traceContext, closeContext)
              .map { case (_, existingConfigO) => existingConfigO }
          )
          .flatMap {
            case None =>
              EitherT.leftT(UnknownPsid(psid))
            case Some(storedConfig) =>
              logger.info(s"Deleted the following synchronizer configuration: $storedConfig")
              synchronizerConfigCache
                .updateWith(storedConfig.config.synchronizerAlias)(
                  _.map(_.removed(KnownPhysicalSynchronizerId((psid))))
                )
                .discard
              EitherTUtil.unitUS[UnknownPsid]
          }
      },
      s"delete($psid)",
    )

  // Check that a new psid is consistent with stored IDs for that alias
  private def checkLogicalIdConsistent(
      psid: PhysicalSynchronizerId,
      alias: SynchronizerAlias,
  ): EitherT[dbio.DBIO, Error, Unit] = for {
    configuredPsidsForAlias <- dbEitherT[Error](
      sql"select physical_synchronizer_id from par_synchronizer_connection_configs where synchronizer_alias=$alias"
        .as[ConfiguredPhysicalSynchronizerId]
    )

    _ <- EitherT.fromEither[DBIO](
      configuredPsidsForAlias
        .collectFirst {
          case KnownPhysicalSynchronizerId(existingPsid) if existingPsid.logical =!= psid.logical =>
            existingPsid
        }
        .map(existing =>
          InconsistentLogicalSynchronizerIds(
            alias = alias,
            newPsid = psid,
            existingPsid = existing,
          )
        )
        .toLeft(())
        .leftWiden[Error]
    )
  } yield ()

  // Ensure the logical synchronizer id of psid is not already registered with another alias
  private def checkLogicalIdNotUsedByOtherAlias(
      psid: PhysicalSynchronizerId,
      alias: SynchronizerAlias,
  ): EitherT[dbio.DBIO, Error, Unit] = for {
    otherRows <- dbEitherT[Error](
      sql"""select synchronizer_alias, physical_synchronizer_id from par_synchronizer_connection_configs
            where synchronizer_alias <> $alias and physical_synchronizer_id is not null"""
        .as[(SynchronizerAlias, PhysicalSynchronizerId)]
    )

    _ <- EitherT.fromEither[DBIO](
      otherRows
        .collectFirst {
          case (existingAlias, existingPsid) if existingPsid.logical === psid.logical =>
            LogicalSynchronizerIdAlreadyAdded(psid, alias, existingAlias)
        }
        .toLeft(())
        .leftWiden[Error]
    )
  } yield ()

  // Ensure this psid is not already registered with another alias
  private def checkAliasConsistent(
      psid: PhysicalSynchronizerId,
      alias: SynchronizerAlias,
  ): EitherT[dbio.DBIO, Error, Unit] = for {
    existingAliases <- dbEitherT[Error](
      sql"select synchronizer_alias from par_synchronizer_connection_configs where physical_synchronizer_id=$psid"
        .as[SynchronizerAlias]
    )

    _ <- existingAliases.headOption match {
      case Some(`alias`) | None => EitherT.pure[DBIO, Error](())
      case Some(otherAlias) =>
        EitherT.leftT[DBIO, Unit](SynchronizerIdAlreadyAdded(psid, otherAlias): Error)
    }
  } yield ()

  /** Ensure no LSU is ongoing for the alias. An LSU is ongoing if there exists a config and
    * successor config with statuses LsuSource and LsuTarget respectively.
    */
  private def checkNoLsuOngoing(alias: SynchronizerAlias): EitherT[dbio.DBIO, LsuOngoing, Unit] =
    for {
      configs <- dbEitherT[LsuOngoing](
        sql"select physical_synchronizer_id, synchronizer_predecessor, status from par_synchronizer_connection_configs where synchronizer_alias=$alias and status in ($LsuSource, $LsuTarget)"
          .as[
            (
                ConfiguredPhysicalSynchronizerId,
                Option[SynchronizerPredecessor],
                Status,
            )
          ]
      )

      // psid -> (predecessor, status)
      configPerPsid = configs.mapFilter { case (configuredPsid, predecessor, status) =>
        configuredPsid.toOption.map(_ -> (predecessor, status))
      }.toMap

      lsuOngoingCheckResult = configPerPsid.toSeq.traverse_ {
        case (psid, (Some(predecessor), LsuTarget)) =>
          configPerPsid
            .get(predecessor.psid)
            .collect { case (_, LsuSource) => () }
            .fold(().asRight[LsuOngoing])(_ => LsuOngoing(predecessor.psid, psid).asLeft)

        case _ => Either.unit
      }

      _ <- EitherT.fromEither[DBIO](lsuOngoingCheckResult)
    } yield ()

  // Ensure there is no other active configuration
  private def checkStatusConsistent(
      psid: ConfiguredPhysicalSynchronizerId,
      alias: SynchronizerAlias,
      status: Status,
  ): EitherT[dbio.DBIO, Error, Unit] =
    // if the status to be inserted isn't Active, there's no need for further checks
    if (status =!= Active) EitherT.pure(())
    else {
      for {
        existingPsid <- dbEitherT[Error](
          sql"select physical_synchronizer_id from par_synchronizer_connection_configs where synchronizer_alias=$alias and status=$Active"
            .as[ConfiguredPhysicalSynchronizerId]
            .headOption
        )

        _ <- existingPsid match {
          case Some(`psid`) | None => EitherT.pure[DBIO, Error](())
          case Some(otherConfiguredPsid) =>
            EitherT.leftT[DBIO, Unit](
              AtMostOnePhysicalActive(alias, Set(otherConfiguredPsid, psid)): Error
            )
        }
      } yield ()
    }

  private def putInternalQuery(
      config: SynchronizerConnectionConfig,
      status: Status,
      configuredPsid: ConfiguredPhysicalSynchronizerId,
      synchronizerPredecessor: Option[SynchronizerPredecessor],
  )(implicit
      traceContext: TraceContext
  ): EitherT[DBIO, Error, Int] = {
    val alias = config.synchronizerAlias
    val id = ConfigIdentifier.WithAlias(config.synchronizerAlias, configuredPsid)

    logger.info(
      s"Inserting connection for ($alias, $configuredPsid) into the DB"
    )

    lazy val insertAction: DbAction.WriteOnly[Int] =
      sqlu"""insert
             into par_synchronizer_connection_configs(synchronizer_alias, config, status, physical_synchronizer_id, synchronizer_predecessor)
             values ($alias, $config, $status, $configuredPsid, $synchronizerPredecessor)
             on conflict do nothing"""

    def checkInsertion(nrRows: Int): EitherT[DBIO, Error, Unit] = nrRows match {
      case 1 => EitherT.pure[DBIO, Error](())
      case 0 =>
        for {
          retrievedResultO <- dbEitherT[Error](getInternalQuery(id))

          _ <- retrievedResultO match {
            case None =>
              EitherT.liftF[DBIO, Error, Unit](
                DBIOAction.failed(
                  new IllegalStateException(
                    s"No existing synchronizer connection config found for alias $alias and id $configuredPsid but failed to insert"
                  )
                )
              )

            case Some(existing) =>
              EitherT.fromEither[DBIO](
                Either.cond(
                  existing.config === config && existing.predecessor === synchronizerPredecessor,
                  (),
                  ConfigAlreadyExists(alias, configuredPsid): Error,
                )
              )
          }
        } yield ()

      case _ =>
        EitherT.liftF[DBIO, Error, Unit](
          DBIOAction.failed(
            new IllegalStateException(
              s"Attempted to update more than 1 row for connection configs: $nrRows"
            )
          )
        )
    }

    for {
      _ <- EitherT.fromEither[DBIO](
        predecessorCompatibilityCheck(configuredPsid, synchronizerPredecessor)
      )

      /*
      Adding a new synchronizer with status Active during an LSU (e.g., register) can break LSU.
      It is most likely the result of an automation running in the background.
       */
      _ <-
        if (status === Active) checkNoLsuOngoing(config.synchronizerAlias)
        else EitherT.pure[DBIO, Error](())

      _ <- configuredPsid match {
        case KnownPhysicalSynchronizerId(psid) =>
          for {
            _ <- checkAliasConsistent(psid, alias)
            _ <- checkLogicalIdConsistent(psid, alias)
            _ <- checkLogicalIdNotUsedByOtherAlias(psid, alias)
          } yield ()

        case UnknownPhysicalSynchronizerId =>
          EitherT.pure[DBIO, Error](())
      }

      _ <- checkStatusConsistent(configuredPsid, alias, status)

      nrRows <- dbEitherT[Error](insertAction)
      _ <- checkInsertion(nrRows)
    } yield nrRows
  }

  // Must be called from inside executionQueue (via put)
  private def putInternal(
      config: SynchronizerConnectionConfig,
      status: Status,
      configuredPsid: ConfiguredPhysicalSynchronizerId,
      synchronizerPredecessor: Option[SynchronizerPredecessor],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, Error, Unit] = {
    val alias = config.synchronizerAlias

    logger.info(s"Inserting connection for ($alias, $configuredPsid) into the store: $config")

    val queries = putInternalQuery(config, status, configuredPsid, synchronizerPredecessor)

    EitherT(
      storage.queryAndUpdate(
        queries.value.transactionally.withTransactionIsolation(TransactionIsolation.Serializable),
        functionFullName,
      )
    ).map { _ =>
      val storedConfig =
        StoredSynchronizerConnectionConfig(config, status, configuredPsid, synchronizerPredecessor)

      // Eagerly update cache
      synchronizerConfigCache
        .updateWith(alias) {
          case Some(existingConfigs) =>
            (existingConfigs + (configuredPsid -> storedConfig)).some
          case None => Map(configuredPsid -> storedConfig).some
        }
        .discard
    }
  }

  override def replace(
      configuredPsid: ConfiguredPhysicalSynchronizerId,
      config: SynchronizerConnectionConfig,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, MissingConfigForSynchronizer, Unit] = executionQueue.executeEUS(
    {
      val synchronizerAlias = config.synchronizerAlias

      logger.info(s"Replacing configuration for ($synchronizerAlias, $configuredPsid) with $config")

      val updateAction = configuredPsid.toOption match {
        case Some(psid) =>
          sqlu"""update par_synchronizer_connection_configs
                set config=$config, physical_synchronizer_id=$configuredPsid
                where synchronizer_alias=$synchronizerAlias and physical_synchronizer_id=$psid"""
        case None =>
          sqlu"""update par_synchronizer_connection_configs
                set config=$config, physical_synchronizer_id=$configuredPsid
                where synchronizer_alias=$synchronizerAlias and physical_synchronizer_id is null"""
      }

      val id = ConfigIdentifier.WithAlias(synchronizerAlias, configuredPsid)

      for {
        // Make sure an existing config exists for the alias
        _ <- getInternal(id)
        _ <- EitherT.right(storage.update_(updateAction, functionFullName))
      } yield {
        // Eagerly update cache
        synchronizerConfigCache
          .updateWith(synchronizerAlias)(
            _.map(_.updatedWith(configuredPsid)(_.map(_.copy(config = config))))
          )
          .discard
      }
    },
    s"replace(${config.synchronizerAlias}, $configuredPsid)",
  )

  override def upsert(
      psid: PhysicalSynchronizerId,
      insert: (
          SynchronizerConnectionConfig,
          Status,
          Option[SynchronizerPredecessor],
      ),
      overrideSequencerConnections: Option[SequencerConnections],
      overridePredecessor: Option[SynchronizerPredecessor],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, Error, StoredSynchronizerConnectionConfig] =
    executionQueue.executeEUS(
      {
        val configId = ConfigIdentifier.WithPsid(psid)

        val data = Map(
          "insert data" -> insert.toString,
          "overridePredecessor" -> overridePredecessor.toString,
          "overrideSequencerConnections" -> overrideSequencerConnections.toString,
        )
        logger.info(s"Upserting connection config for synchronizer $psid, with data $data")

        val queries = for {
          storedConfigO <- dbEitherT(getInternalQuery(configId).map(_.asRight[Error]))
          newStoredConfig <- storedConfigO match {
            case Some(storedConfig) =>
              val updatedStoredConfig = storedConfig
                .focus(_.config.sequencerConnections)
                .modify(value => overrideSequencerConnections.getOrElse(value))
                .focus(_.predecessor)
                .modify(value => overridePredecessor.fold(value)(Some(_)))
                .focus(_.config.psid)
                .replace(Some(psid))

              if (updatedStoredConfig =!= storedConfig)
                dbEitherT[Error](sqlu"""update par_synchronizer_connection_configs
              set config=${updatedStoredConfig.config}, synchronizer_predecessor=${updatedStoredConfig.predecessor}
              where physical_synchronizer_id=$psid""").map(
                  (_, updatedStoredConfig)
                )
              else
                dbEitherT[Error](DBIO.successful((0, storedConfig))) // No change

            case None =>
              val (config, status, predecessor) = insert

              putInternalQuery(
                config = config,
                status = status,
                configuredPsid = KnownPhysicalSynchronizerId(psid),
                synchronizerPredecessor = predecessor,
              ).map(inserted =>
                (
                  inserted,
                  StoredSynchronizerConnectionConfig(
                    config,
                    status,
                    KnownPhysicalSynchronizerId(psid),
                    predecessor,
                  ),
                )
              )

          }
        } yield newStoredConfig

        val result: FutureUnlessShutdown[Either[Error, StoredSynchronizerConnectionConfig]] =
          storage
            .queryAndUpdate(
              queries.value.transactionally
                .withTransactionIsolation(TransactionIsolation.Serializable),
              functionFullName,
            )(traceContext, closeContext)
            .map(_.map { case (_, config) => config })

        EitherT(result).map { newStoredConfig =>
          synchronizerConfigCache
            .updateWith(newStoredConfig.config.synchronizerAlias) {
              case Some(existingEntriesForAlias) =>
                (existingEntriesForAlias + (KnownPhysicalSynchronizerId(
                  psid
                ) -> newStoredConfig)).some

              case None =>
                Map[ConfiguredPhysicalSynchronizerId, StoredSynchronizerConnectionConfig](
                  KnownPhysicalSynchronizerId(psid) -> newStoredConfig
                ).some
            }
            .discard

          newStoredConfig
        }
      },
      s"upsert($psid)",
    )

  override def setSequencerIds(
      psid: PhysicalSynchronizerId,
      sequencerIds: Map[SequencerAlias, SequencerId],
  )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, Error, Unit] =
    executionQueue.executeEUS(
      {
        logger.info(s"Storing sequencer ids for synchronizer $psid and $sequencerIds")
        val configId = ConfigIdentifier.WithPsid(psid)

        val queries = for {
          storedConfigE <- dbEitherT[Error](getInternalQuery(configId)).map { configs =>
            configs.toRight(MissingConfigForSynchronizer(configId))
          }

          storedConfig <- EitherT.fromEither[DBIO](storedConfigE).leftWiden[Error]

          updatedConnectionConfig = sequencerIds.foldLeft(storedConfig.config) {
            case (config, (alias, id)) =>
              config
                .focus(_.sequencerConnections)
                .modify(_.modify(alias, _.withSequencerId(id)))
          }

          mergedConnectionConfig <- EitherT.fromEither[DBIO](
            storedConfig.config
              .subsumeMerge(updatedConnectionConfig)
              .leftMap[Error](
                InconsistentSequencerIds(psid, sequencerIds, _)
              )
          )

          updated <-
            if (mergedConnectionConfig =!= storedConfig.config)
              dbEitherT[Error](sqlu"""update par_synchronizer_connection_configs
            set config=$mergedConnectionConfig
            where physical_synchronizer_id=$psid""")
            else
              dbEitherT[Error](DBIO.successful(0)) // No change

        } yield (updated, mergedConnectionConfig)

        val result: FutureUnlessShutdown[Either[Error, SynchronizerConnectionConfig]] =
          storage
            .queryAndUpdate(
              queries.value.transactionally
                .withTransactionIsolation(TransactionIsolation.Serializable),
              functionFullName,
            )(traceContext, closeContext)
            .map(_.map { case (_, config) => config })

        EitherT(result).map { newConfig =>
          synchronizerConfigCache
            .updateWith(newConfig.synchronizerAlias)(
              _.map(
                _.updatedWith(KnownPhysicalSynchronizerId(psid))(_.map(_.copy(config = newConfig)))
              )
            )
            .discard
        }
      },
      s"setSequencerIds($psid)",
    )

  override def get(
      alias: SynchronizerAlias,
      configuredPsid: ConfiguredPhysicalSynchronizerId,
  ): Either[MissingConfigForSynchronizer, StoredSynchronizerConnectionConfig] =
    synchronizerConfigCache
      .get(alias)
      .flatMap(_.get(configuredPsid))
      .toRight(MissingConfigForSynchronizer(ConfigIdentifier.WithAlias(alias, configuredPsid)))

  override def get(
      psid: PhysicalSynchronizerId
  ): Either[UnknownPsid, StoredSynchronizerConnectionConfig] = {
    val id = KnownPhysicalSynchronizerId(psid)

    synchronizerConfigCache.values
      .flatMap(_.get(id))
      .headOption
      .toRight(UnknownPsid(psid))
  }

  override def getAll(): Seq[StoredSynchronizerConnectionConfig] =
    synchronizerConfigCache.values.flatMap(_.values).toSeq

  override def getByAlias(
      alias: SynchronizerAlias
  ): Map[ConfiguredPhysicalSynchronizerId, StoredSynchronizerConnectionConfig] =
    synchronizerConfigCache.getOrElse(alias, Map.empty)

  override def getAllFor(
      alias: SynchronizerAlias
  ): Either[UnknownAlias, NonEmpty[Seq[StoredSynchronizerConnectionConfig]]] =
    synchronizerConfigCache
      .get(alias)
      .map(_.values.toSeq)
      .flatMap(NonEmpty.from)
      .toRight(UnknownAlias(alias))

  override protected def setStatusesInternal(
      alias: SynchronizerAlias,
      transitions: NonEmpty[Seq[StatusTransition]],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, Error, Unit] =
    executionQueue.executeEUS(
      {

        val formattedTransitions = transitions.forgetNE
          .map(t =>
            s"${t.configuredPsid} -> ${t.newStatus} (expected: ${t.expectedStatuses.mkString(", ")})"
          )
          .mkString(", ")
        logger.info(s"Applying status transitions for $alias: $formattedTransitions")

        // All lookups, CAS checks, post-transition AtMostOnePhysicalActive checks, and UPDATEs
        // run in one Serializable transaction. Validation runs completely before any UPDATE so
        // a Left(Error) never leaves partial writes committed.
        // Returns the (configuredPsid -> newStatus) pairs that actually changed in the DB.
        val updateAction: EitherT[
          DBIO,
          Error,
          Seq[(ConfiguredPhysicalSynchronizerId, Status)],
        ] = for {

          rows <- dbEitherT[Error](
            sql"select physical_synchronizer_id, status from par_synchronizer_connection_configs where synchronizer_alias=$alias"
              .as[(ConfiguredPhysicalSynchronizerId, Status)]
          )

          orderedChanges <- EitherT.fromEither[DBIO](
            validateStatusTransitions(alias, rows.toMap, transitions)
          )

          // Execute UPDATEs (deactivations before activations) guarded by observed status
          _ <- orderedChanges.foldLeft(EitherT.pure[DBIO, Error](())) {
            case (acc, (transition, storedStatus)) =>
              acc
                .flatMap {
                  _ =>
                    val updateQuery = transition.configuredPsid.toOption match {
                      case Some(psid) =>
                        sqlu"""update par_synchronizer_connection_configs
                            set status=${transition.newStatus}
                            where synchronizer_alias=$alias and physical_synchronizer_id=$psid and status=$storedStatus"""
                      case None =>
                        sqlu"""update par_synchronizer_connection_configs
                            set status=${transition.newStatus}
                            where synchronizer_alias=$alias and physical_synchronizer_id is null and status=$storedStatus"""
                    }
                    for {
                      nrRows <- dbEitherT[Error](updateQuery)
                      // Exactly 1 row must match: 0 means concurrent modification/deletion,
                      // > 1 means duplicate rows. Failing the DBIO rolls back the transaction.
                      _ <- nrRows match {
                        case 1 => EitherT.pure[DBIO, Error](())
                        case other =>
                          EitherT.liftF[DBIO, Error, Unit](
                            DBIOAction.failed(
                              new IllegalStateException(
                                s"Expected to update 1 row for ($alias, ${transition.configuredPsid}) from $storedStatus to ${transition.newStatus}, but updated $other"
                              )
                            )
                          )
                      }
                    } yield ()
                }
          }
        } yield orderedChanges.map { case (t, _) => t.configuredPsid -> t.newStatus }

        EitherT(
          storage.queryAndUpdate(
            updateAction.value.transactionally
              .withTransactionIsolation(TransactionIsolation.Serializable),
            functionFullName,
          )
        ).map { appliedChanges =>
          if (appliedChanges.nonEmpty) {
            // Update all changed entries for `alias` in one atomic cache swap so concurrent
            // readers never observe an intermediate state with 0 or 2 Active synchronizers.
            synchronizerConfigCache
              .updateWith(alias)(_.map { configs =>
                appliedChanges.foldLeft(configs) { case (acc, (configuredPsid, newStatus)) =>
                  acc.updatedWith(configuredPsid)(_.map(_.copy(status = newStatus)))
                }
              })
              .discard
          }
        }
      },
      s"setStatuses($alias, ${transitions.forgetNE.map(t => s"${t.configuredPsid}->${t.newStatus}").mkString(", ")})",
    )

  override def setPhysicalSynchronizerId(
      alias: SynchronizerAlias,
      psid: PhysicalSynchronizerId,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, Error, Unit] = executionQueue.executeEUS(
    {
      logger.info(s"Set physical synchronizer id for $alias to $psid")

      val queries: EitherT[dbio.DBIO, Error, Option[StoredSynchronizerConnectionConfig]] = for {
        storedConfigToUpdateO <- getRowToSetPsid(alias, psid)

        _ <- EitherT.fromEither[DBIO](
          predecessorCompatibilityCheck(
            KnownPhysicalSynchronizerId(psid),
            storedConfigToUpdateO.flatMap(_.predecessor),
          )
        )

        _ <- storedConfigToUpdateO match {
          case Some(_) => setPsidInternal(alias, psid)

          case None =>
            logger.info(
              s"Physical synchronizer id for $alias is already set to $psid"
            )
            EitherT.pure[DBIO, Error](())
        }
      } yield storedConfigToUpdateO

      EitherT(
        storage.queryAndUpdate(
          queries.value.transactionally.withTransactionIsolation(TransactionIsolation.Serializable),
          functionFullName,
        )
      ).map { storedConfigToUpdateO =>
        // Update cache only after the DB transaction commits (not inside the DBIO yield)
        storedConfigToUpdateO.foreach { storedConfigToUpdate =>
          val updatedConfig =
            storedConfigToUpdate.copy(configuredPsid = KnownPhysicalSynchronizerId(psid))

          synchronizerConfigCache
            .updateWith(alias)(
              _.map(configs =>
                (configs - UnknownPhysicalSynchronizerId +
                  (KnownPhysicalSynchronizerId(psid) -> updatedConfig))
              )
            )
            .discard
        }
      }
    },
    s"setPhysicalSynchronizerId($alias, $psid)",
  )

  /** Performs the psid update in the DB
    */
  private def setPsidInternal(
      alias: SynchronizerAlias,
      psid: PhysicalSynchronizerId,
  ): EitherT[dbio.DBIO, Error, Unit] = {

    lazy val updateAction =
      sqlu"""update par_synchronizer_connection_configs
        set physical_synchronizer_id=$psid
        where synchronizer_alias=$alias and physical_synchronizer_id is null"""

    for {
      _ <- checkAliasConsistent(psid, alias)
      _ <- checkLogicalIdConsistent(psid, alias)
      _ <- checkLogicalIdNotUsedByOtherAlias(psid, alias)
      _ <- dbEitherT[Error](updateAction)
    } yield ()
  }

  /** Check whether a row needs to be updated to set the psid.
    *
    * Fails if both (alias, None) and (alias, physicalSynchronizerId) are unknown. Returns None if
    * psid is already set, Some(config) if config needs to be updated with psid
    */
  private def getRowToSetPsid(
      alias: SynchronizerAlias,
      psid: PhysicalSynchronizerId,
  ): EitherT[dbio.DBIO, Error, Option[StoredSynchronizerConnectionConfig]] = {
    def get(id: ConfiguredPhysicalSynchronizerId) =
      dbEitherT[Error](getInternalQuery(ConfigIdentifier.WithAlias(alias, id))).map { configs =>
        configs.toRight(MissingConfigForSynchronizer(ConfigIdentifier.WithAlias(alias, id)))
      }

    for {
      psidOldE <- get(UnknownPhysicalSynchronizerId)
      psidNewE <- get(KnownPhysicalSynchronizerId(psid))

      res <- (psidOldE, psidNewE) match {
        // UnknownPhysicalSynchronizerId is found -> need to set psid
        case (Right(existingConfig), _) => EitherT.pure[DBIO, Error](existingConfig.some)

        // UnknownPhysicalSynchronizerId is not found, psid is found -> psid was already set, nothing to do
        case (
              Left(_: MissingConfigForSynchronizer),
              Right(
                StoredSynchronizerConnectionConfig(
                  _,
                  _,
                  KnownPhysicalSynchronizerId(`psid`),
                  _,
                )
              ),
            ) =>
          EitherT.pure[DBIO, Error](None)

        // UnknownPhysicalSynchronizerId is not found, psid is not found -> error
        case (Left(_: MissingConfigForSynchronizer), _) =>
          EitherT.leftT[DBIO, Option[StoredSynchronizerConnectionConfig]](
            MissingConfigForSynchronizer(
              ConfigIdentifier.WithAlias(alias, UnknownPhysicalSynchronizerId)
            ): Error
          )
      }
    } yield res
  }
}
