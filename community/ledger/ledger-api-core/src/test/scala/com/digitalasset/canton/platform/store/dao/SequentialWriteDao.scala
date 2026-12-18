// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.store.dao

import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.data.{CantonTimestamp, Offset}
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.ledger.participant.state.{
  SequencedUpdate,
  SynchronizerUpdate,
  Update,
}
import com.digitalasset.canton.logging.{LoggingContextWithTrace, NamedLoggerFactory}
import com.digitalasset.canton.metrics.LedgerApiServerMetrics
import com.digitalasset.canton.platform.store.backend.{
  DbDto,
  IngestionStorageBackend,
  LedgerEnd,
  ParameterStorageBackend,
  UpdateToDbDto,
}
import com.digitalasset.canton.platform.store.cache.MutableLedgerEndCache
import com.digitalasset.canton.platform.store.dao.events.{CompressionStrategy, LfValueTranslation}
import com.digitalasset.canton.platform.store.interning.{
  StringInternalizingBuilderForIndexing,
  UpdatingStringInterning,
}
import com.digitalasset.canton.topology.SynchronizerId
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.Mutex
import com.digitalasset.daml.lf.data.Ref
import com.digitalasset.daml.lf.value.Value.ContractId

import java.sql.Connection
import scala.collection.mutable
import scala.concurrent.{ExecutionContext, Future}
import scala.util.chaining.scalaUtilChainingOps

trait SequentialWriteDao {
  def store(offset: Offset, update: Option[Update])(implicit
      loggingContextWithTrace: LoggingContextWithTrace
  ): Future[Unit]
}

object SequentialWriteDao {
  def apply(
      participantId: Ref.ParticipantId,
      metrics: LedgerApiServerMetrics,
      compressionStrategy: CompressionStrategy,
      ledgerEndCache: MutableLedgerEndCache,
      stringInterning: UpdatingStringInterning,
      dbDispatcher: DbDispatcher,
      ingestionStorageBackend: IngestionStorageBackend[?],
      parameterStorageBackend: ParameterStorageBackend,
      loggerFactory: NamedLoggerFactory,
  )(implicit ec: ExecutionContext): SequentialWriteDao =
    MetricsContext.withMetricLabels("participant_id" -> participantId) { implicit mc =>
      SequentialWriteDaoImpl(
        ingestionStorageBackend = ingestionStorageBackend,
        parameterStorageBackend = parameterStorageBackend,
        updateToDbDtos = UpdateToDbDto(
          translation = new LfValueTranslation(
            metrics = metrics,
            engineO = None,
            loadPackage = (_, _) => Future.successful(None),
            loggerFactory = loggerFactory,
          ),
          compressionStrategy = compressionStrategy,
          metrics,
        )(mc),
        ledgerEndCache = ledgerEndCache,
        stringInterning = stringInterning,
        dbDispatcher = dbDispatcher,
        metrics = metrics,
      )
    }

}

private[dao] final case class SequentialWriteDaoImpl[DbBatch](
    ingestionStorageBackend: IngestionStorageBackend[DbBatch],
    parameterStorageBackend: ParameterStorageBackend,
    updateToDbDtos: StringInternalizingBuilderForIndexing => Offset => Update => Iterator[DbDto],
    ledgerEndCache: MutableLedgerEndCache,
    stringInterning: UpdatingStringInterning,
    dbDispatcher: DbDispatcher,
    metrics: LedgerApiServerMetrics,
)(implicit ec: ExecutionContext)
    extends SequentialWriteDao {

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private var lastEventSeqId: Long = _
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private var lastStringInterningId: Int = _
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private var lastEventSeqIdInitialized = false
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private var previousTransactionMetaToEventSeqId: Long = _

  private val lock = new Mutex()
  private val acs: mutable.HashMap[(SynchronizerId, ContractId), (Long, Long)] = mutable.HashMap()

  private def lazyInit(connection: Connection): Unit =
    if (!lastEventSeqIdInitialized) {
      val ledgerEnd = parameterStorageBackend.ledgerEnd(connection)
      lastEventSeqId = ledgerEnd.map(_.lastEventSeqId).getOrElse(0)
      previousTransactionMetaToEventSeqId = ledgerEnd.map(_.lastEventSeqId).getOrElse(0)
      lastStringInterningId = ledgerEnd.map(_.lastStringInterningId).getOrElse(0)
      lastEventSeqIdInitialized = true
    }

  private def nextEventSeqId: Long = {
    lastEventSeqId += 1
    lastEventSeqId
  }

  private def adaptEventSeqIds(dbDtos: Iterator[DbDto]): Vector[DbDto] =
    dbDtos.map {
      case e: DbDto.EventActivate =>
        val eventSeqId = nextEventSeqId
        acs
          .put(e.synchronizer_id -> e.notPersistedContractId, eventSeqId -> e.internal_contract_id)
          .discard
        e.copy(event_sequential_id = eventSeqId)
      case e: DbDto.EventDeactivate =>
        val (deactivatedEventSeqId, internalContractId) =
          acs.get(e.synchronizer_id -> e.contract_id) match {
            case Some(deactivatedEventSeqId -> internalContractId) =>
              acs.remove(e.synchronizer_id -> e.contract_id).discard
              Some(deactivatedEventSeqId) -> Some(internalContractId)
            case None =>
              None -> None
          }
        e.copy(
          event_sequential_id = nextEventSeqId,
          deactivated_event_sequential_id = deactivatedEventSeqId,
          internal_contract_id = internalContractId,
        )
      case e: DbDto.EventVariousWitnessed =>
        e.copy(event_sequential_id = nextEventSeqId)
      case e: DbDto.EventPartyToParticipant =>
        e.copy(event_sequential_id = nextEventSeqId)
      case e: DbDto.GenericTopologyEvent =>
        e.copy(event_sequential_id = nextEventSeqId)
      case e: DbDto.IdFilterDbDto =>
        e.withEventSequentialId(lastEventSeqId)
      case e: DbDto.TransactionMeta =>
        val dto = e.copy(
          event_sequential_id_first = (previousTransactionMetaToEventSeqId + 1),
          event_sequential_id_last = lastEventSeqId,
        )
        previousTransactionMetaToEventSeqId = lastEventSeqId
        dto
      case notEvent => notEvent
    }.toVector

  override def store(offset: Offset, update: Option[Update])(implicit
      loggingContextWithTrace: LoggingContextWithTrace
  ): Future[Unit] = {
    val builder: StringInternalizingBuilderForIndexing =
      stringInterning.internalizingBuilderForIndexing
    val dbDtosWithoutEventSeqIds = update
      .map(updateToDbDtos(builder)(offset))
      .map(_.toVector)
      .getOrElse(Vector.empty)
      .tapEach(_.provideStrings())
    for {
      _ <- builder.resolve(TraceContext.empty)
      (newInternedRawStrings, lastId) = builder.internNewRawStringsForIndexing(Map.empty)
      _ <- dbDispatcher.executeSql(metrics.index.db.storeTransactionDbMetrics) {
        implicit connection =>
          lock.exclusive {
            lazyInit(connection)
            val dbDtos = adaptEventSeqIds(dbDtosWithoutEventSeqIds.iterator)
            lastStringInterningId = lastId
            dbDtos
              .++(newInternedRawStrings.map(DbDto.StringInterningDto.from))
              .pipe(ingestionStorageBackend.batch)
              .pipe(ingestionStorageBackend.insertBatch(connection, _))

            parameterStorageBackend.updateLedgerEnd(
              LedgerEnd(
                lastOffset = offset,
                lastEventSeqId = lastEventSeqId,
                lastStringInterningId = lastStringInterningId,
                lastPublicationTime = CantonTimestamp.MinValue,
                synchronizerIndices = update match {
                  case Some(u: SequencedUpdate) => Map(u.synchronizerId -> u.synchronizerIndex)
                  case _ => Map()
                },
              )
            )(connection)

            ledgerEndCache.update(
              LedgerEnd(
                lastOffset = offset,
                lastEventSeqId = lastEventSeqId,
                lastStringInterningId = lastStringInterningId,
                lastPublicationTime = CantonTimestamp.MinValue,
                synchronizerIndices = update.toList.collect { case u: SynchronizerUpdate =>
                  u.synchronizerId -> u.synchronizerIndex
                }.toMap,
              )
            )
          }
      }
    } yield ()
  }
}
