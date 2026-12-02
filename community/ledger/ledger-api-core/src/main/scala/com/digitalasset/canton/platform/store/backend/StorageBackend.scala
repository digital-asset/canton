// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.store.backend

import com.daml.ledger.api.v2.command_completion_service.CompletionStreamResponse
import com.daml.ledger.api.v2.completion.Completion
import com.digitalasset.canton.config.CantonRequireTypes.String185
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.data.{CantonTimestamp, Offset}
import com.digitalasset.canton.ledger.api.ParticipantId
import com.digitalasset.canton.ledger.participant.state.Update.TopologyTransactionEffective.{
  AuthorizationEvent,
  AuthorizationLevel,
}
import com.digitalasset.canton.ledger.participant.state.index.IndexerPartyDetails
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.platform.*
import com.digitalasset.canton.platform.indexer.parallel.PostPublishData
import com.digitalasset.canton.platform.store.backend.EventStorageBackend.*
import com.digitalasset.canton.platform.store.backend.EventStorageBackend.SequentialIdBatch.EventSeqIdRange
import com.digitalasset.canton.platform.store.backend.ParameterStorageBackend.{
  AchsAddActivationsParams,
  AchsLastPointers,
  AchsState,
  PruneUptoInclusiveAndLedgerEnd,
}
import com.digitalasset.canton.platform.store.backend.common.ComposableQuery.CompositeSql
import com.digitalasset.canton.platform.store.backend.common.QueryStrategy.DbLockMeta
import com.digitalasset.canton.platform.store.backend.common.{
  EventPayloadSourceForUpdatesAcsDelta,
  EventPayloadSourceForUpdatesLedgerEffects,
  EventReaderQueries,
  UpdatePointwiseQueries,
  UpdateStreamingQueries,
}
import com.digitalasset.canton.platform.store.backend.postgresql.PostgresDataSourceConfig
import com.digitalasset.canton.platform.store.dao.LedgerDaoUpdateReader.DeactivatedContractInfo
import com.digitalasset.canton.platform.store.dao.PaginatingAsyncStream.IdPageQuery
import com.digitalasset.canton.platform.store.dao.events.OffsetRange
import com.digitalasset.canton.platform.store.interning.StringInterning
import com.digitalasset.canton.topology.SynchronizerId
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.daml.lf.data.Ref
import com.digitalasset.daml.lf.data.Ref.FullIdentifier
import com.digitalasset.daml.lf.data.Time.Timestamp
import com.digitalasset.nonempty.NonEmpty
import com.google.common.annotations.VisibleForTesting
import com.google.protobuf.ByteString

import java.sql.Connection
import javax.sql.DataSource
import scala.annotation.unused

/** Encapsulates the interface which hides database technology specific implementations. Naming
  * convention for the interface methods, which requiring Connection:
  *   - read operations are represented as nouns (plural, singular form indicates cardinality)
  *   - write operations are represented as verbs
  */

trait ResetStorageBackend {

  /** Truncates ALL storage backend tables. Does not touch other tables, like the Flyway history
    * table. The result is a database that looks the same as a freshly created database with Flyway
    * migrations applied.
    */
  def resetAll(connection: Connection): Unit
}

trait IngestionStorageBackend[DbBatch] {

  /** The CPU intensive batching operation hides the batching logic, and the mapping to the database
    * specific representation of the inserted data. This should be pure CPU logic without IO.
    *
    * @param dbDtos
    *   is a collection of DbDto from which the batch is formed
    * @param stringInterning
    *   will be used to switch ingested strings to the internal integers
    * @return
    *   the database-specific batch DTO, which can be inserted via insertBatch
    */
  def batch(dbDtos: Vector[DbDto], stringInterning: StringInterning): DbBatch

  /** Using a JDBC connection, a batch will be inserted into the database. No significant CPU load,
    * mostly blocking JDBC communication with the database backend.
    *
    * @param connection
    *   to be used when inserting the batch
    * @param batch
    *   to be inserted
    */
  def insertBatch(connection: Connection, batch: DbBatch): Unit

  /** Deletes all partially ingested data, written during a non-graceful stop of previous indexing.
    * No significant CPU load, mostly blocking JDBC communication with the database backend.
    *
    * @param ledgerEnd
    *   the current ledger end, or None if no ledger end exists
    * @param connection
    *   to be used when inserting the batch
    */
  def deletePartiallyIngestedData(ledgerEnd: Option[LedgerEnd])(
      connection: Connection
  ): Unit
}

trait ParameterStorageBackend {

  /** This method is used to update the new observable ledger end. No significant CPU load, mostly
    * blocking JDBC communication with the database backend.
    *
    * @param connection
    *   to be used when updating the parameters table
    */
  def updateLedgerEnd(
      ledgerEnd: LedgerEnd
  )(connection: Connection): Unit

  /** Query the current ledger end, read from the parameters table and clean syncrhonizer index
    * table. No significant CPU load, mostly blocking JDBC communication with the database backend.
    *
    * @param connection
    *   to be used to get the LedgerEnd
    * @return
    *   the current LedgerEnd
    */
  def ledgerEnd(connection: Connection): Option[LedgerEnd]

  /** Part of pruning process, this needs to be in the same transaction as the other pruning related
    * database operations
    */
  def updatePrunedUptoInclusive(prunedUpToInclusive: Offset)(connection: Connection): Unit

  def prunedUpToInclusive(connection: Connection): Option[Offset]

  def prunedUpToInclusiveAndLedgerEnd(connection: Connection): PruneUptoInclusiveAndLedgerEnd

  def updatePostProcessingEnd(
      postProcessingEnd: Option[Offset]
  )(connection: Connection): Unit

  def postProcessingEnd(
      connection: Connection
  ): Option[Offset]

  /** Initializes the parameters table and verifies or updates ledger identity parameters. This
    * method is idempotent:
    *   - If no identity parameters are stored, then they are set to the given value.
    *   - If identity parameters are stored, then they are compared to the given ones.
    *   - Ledger identity parameters are written at most once, and are never overwritten. No
    *     significant CPU load, mostly blocking JDBC communication with the database backend.
    *
    * This method is NOT safe to call concurrently.
    */
  def initializeParameters(
      params: ParameterStorageBackend.IdentityParams
  )(connection: Connection)(implicit traceContext: TraceContext): Unit

  /** Returns the ledger identity parameters, or None if the database hasn't been initialized yet.
    */
  def ledgerIdentity(connection: Connection): Option[ParameterStorageBackend.IdentityParams]

  /** Fetches the current state of the Active Contracts Head Snapshot (ACHS) from the database, or
    * None if it hasn't been initialized yet.
    */
  def fetchAchsState(connection: Connection): Option[AchsState]

  /** Inserts the state of the Active Contracts Head Snapshot (ACHS) in the database. Assumes that
    * the ACHS state is not yet present.
    */
  def insertAchsState(achsState: AchsState)(connection: Connection): Unit

  /** Updates the validAt of the state of the Active Contracts Head Snapshot (ACHS) in the database.
    * Throws an IllegalStateException if the update was not successful.
    */
  def updateAchsValidAt(validAt: Long)(connection: Connection): Unit

  /** Updates the lastRemoved and the lastPopulated of the state of the Active Contracts Head
    * Snapshot (ACHS) in the database. Throws an IllegalStateException if the update was not
    * successful.
    */
  def updateAchsLastPointers(pointers: AchsLastPointers)(connection: Connection): Unit

  /** Clears all ACHS data (both the state row and the filter data table). */
  def clearAchsStateAndData()(implicit
      connection: Connection,
      traceContext: TraceContext,
  ): Unit

  /** WARNING: This should be executed outside a transaction!
    */
  def vacuumAndReindexAchsTables()(implicit
      connection: Connection,
      traceContext: TraceContext,
  ): Unit
}

object ParameterStorageBackend {
  final case class IdentityParams(participantId: ParticipantId)

  final case class PruneUptoInclusiveAndLedgerEnd(
      pruneUptoInclusive: Option[Offset],
      ledgerEnd: Option[Offset],
  )

  /** Represents the state of the Active Contracts Head Snapshot (ACHS) in the database. The ACHS is
    * a snapshot of the active contracts at a specific event sequential ID. However, due to the
    * nature of contract activations and deactivations, the ACHS may not be fully populated up to
    * that event sequential ID and be populated only partially. The fields in this case class help
    * track the state of the ACHS and keep it updated.
    *
    * @param validAt
    *   The event sequential ID at which the ACHS is valid.
    * @param lastRemoved
    *   The last event sequential ID for which deactivations were looked up and the corresponding
    *   activation was removed from the ACHS. At the end of the update of the ACHS this should be
    *   equal to validAt.
    * @param lastPopulated
    *   The last event sequential ID that was populated into the ACHS.
    */
  final case class AchsState(
      validAt: Long,
      lastPointers: AchsLastPointers,
  ) extends PrettyPrintingFromCompanion {
    override def prettyCompanion: PrettyPrintingCompanion[AchsState] = AchsState
  }

  object AchsState extends PrettyPrintingCompanion[AchsState] {
    override protected val pretty: Pretty[AchsState] = prettyOfClass(
      param("validAt", _.validAt),
      param("lastRemoved", _.lastPointers.lastRemoved),
      param("lastPopulated", _.lastPointers.lastPopulated),
    )

    val empty: AchsState = AchsState(
      validAt = 0,
      lastPointers = AchsLastPointers(lastRemoved = 0, lastPopulated = 0),
    )
  }

  final case class AchsLastPointers(
      lastRemoved: Long,
      lastPopulated: Long,
  ) extends PrettyPrintingFromCompanion {
    override def prettyCompanion: PrettyPrintingCompanion[AchsLastPointers] = AchsLastPointers
  }

  object AchsLastPointers extends PrettyPrintingCompanion[AchsLastPointers] {
    override protected val pretty: Pretty[AchsLastPointers] = prettyOfClass(
      param("lastRemoved", _.lastRemoved),
      param("lastPopulated", _.lastPopulated),
    )
  }

  /** The parameters for adding activations to the Active Contracts Head Snapshot (ACHS) for a
    * specified range of event sequential IDs that are still active at a given event sequential ID.
    *
    * @param range
    *   The event sequential ID range at which the contracts were activated.
    * @param activeAt
    *   The event sequential ID at which the contracts are still active.
    */
  final case class AchsAddActivationsParams(
      range: EventSeqIdRange,
      activeAt: Long,
  )
}

trait PartyStorageBackend {
  def parties(parties: Seq[Party])(connection: Connection): List[IndexerPartyDetails]

  /** Lists the known parties as of `validAtEventSeqId`. Zero represents an empty ledger. */
  def knownParties(
      fromExcl: Option[Party],
      filterString: Option[String185],
      maxResults: Int,
      validAtEventSeqId: Long,
  )(
      connection: Connection
  ): List[IndexerPartyDetails]

  /** Returns the inclusive upper bound of a page of hosting triplets matching the party and
    * participant filters, including revoked triplets and all synchronizers: synchronizer filtering
    * is left to [[hostedPartyIds]]. The order is by interned (party, participant, synchronizer)
    * ids, not lexicographic party names.
    *
    * @param partyIds
    *   the interned ids of the parties matched, or None for all parties
    * @param participantId
    *   the interned id of the only participant matched, or None for all participants
    * @param fromInclusive
    *   the inclusive lower bound of the page
    * @param limit
    *   the maximum number of candidate triplets in the page; a party may be split across pages
    * @param validAtEventSeqId
    *   The inclusive event sequential id corresponding to the requested snapshot.
    */
  def hostedPartyPageBoundary(
      partyIds: Option[NonEmpty[Set[Int]]],
      participantId: Option[Int],
      fromInclusive: PartyStorageBackend.HostedPartyPageBound,
      limit: Int,
      validAtEventSeqId: Long,
  )(connection: Connection): Option[PartyStorageBackend.HostedPartyPageBound]

  /** Returns the latest non-revoked event ids in an inclusive range of hosting triplets matching
    * the filters, ordered by interned (party, participant, synchronizer) ids. An empty result does
    * not imply the end of the snapshot: the range may contain only revoked or nonmatching triplets.
    * Absent id filters match all.
    */
  def hostedPartyIds(
      partyIds: Option[NonEmpty[Set[Int]]],
      participantId: Option[Int],
      synchronizerIds: Option[NonEmpty[Set[Int]]],
      fromInclusive: PartyStorageBackend.HostedPartyPageBound,
      toInclusive: PartyStorageBackend.HostedPartyPageBound,
      validAtEventSeqId: Long,
  )(connection: Connection): Vector[Long]

  /** Returns the hosting relationships recorded by the given events, in no particular order. The
    * order is left to the caller to avoid tempting the planner into scanning the whole (party,
    * participant, synchronizer) index.
    *
    * @param lastEventSeqIds
    *   the sequential ids of the latest events per hosting triplet, as returned by
    *   [[hostedPartyIds]]
    */
  def partyHostings(
      lastEventSeqIds: Iterable[Long]
  )(connection: Connection): Vector[PartyStorageBackend.PartyHosting]
}

object PartyStorageBackend {

  /** A pagination bound in interned (party, participant, synchronizer) order. Interned ids are
    * assigned sequentially from 1, so 0 is below every id and Int.MaxValue is never reached.
    */
  final case class HostedPartyPageBound(
      partyId: Int,
      participantId: Int,
      synchronizerId: Int,
  ) {

    /** The least bound greater than this one. */
    def successor: HostedPartyPageBound = copy(synchronizerId = synchronizerId + 1)
  }

  object HostedPartyPageBound {
    val Min: HostedPartyPageBound = HostedPartyPageBound(0, 0, 0)
  }

  /** Hosting state for one (party, participant, synchronizer) relationship at a requested snapshot,
    * with the interned ids of the relationship.
    */
  final case class PartyHosting(
      partyId: Int,
      participantId: Int,
      synchronizerId: Int,
      offset: Offset,
      recordTime: Timestamp,
      authorizationLevel: AuthorizationLevel,
      hostingState: HostingState,
  )

  object PartyHosting {
    def apply(
        partyId: Int,
        participantId: Int,
        synchronizerId: Int,
        offset: Offset,
        recordTime: Timestamp,
        authorizationLevelAndHostingState: (AuthorizationLevel, HostingState),
    ): PartyHosting =
      PartyHosting(
        partyId = partyId,
        participantId = participantId,
        synchronizerId = synchronizerId,
        offset = offset,
        recordTime = recordTime,
        authorizationLevel = authorizationLevelAndHostingState._1,
        hostingState = authorizationLevelAndHostingState._2,
      )
  }

  sealed trait HostingState extends Product with Serializable

  object HostingState {
    case object Onboarding extends HostingState
    case object Active extends HostingState
  }
}

trait CompletionStorageBackend {
  def commandCompletions(
      offsetRange: OffsetRange,
      userId: Option[UserId],
      parties: Set[Party],
      limit: Int,
  )(connection: Connection): Vector[CompletionStreamResponse]

  def acceptedCompletionByHash(
      hash: Array[Byte],
      parties: Set[Party],
  )(connection: Connection): Option[Completion]

  def rejectedCompletionsByHash(
      hash: Array[Byte],
      limit: Int,
      beforeOffset: Option[Offset],
      parties: Set[Party],
  )(connection: Connection): Vector[Completion]

  def commandCompletionsForRecovery(
      offsetRange: OffsetRange
  )(connection: Connection): Vector[PostPublishData]

  /** Part of pruning process, this needs to be in the same transaction as the other pruning related
    * database operations
    */
  def pruneCompletions(
      pruneUpToInclusive: Offset
  )(connection: Connection, traceContext: TraceContext): Unit
}

trait ContractStorageBackend {

  def activeContracts(internalContractIds: Seq[Long], beforeEventSeqId: Long)(
      connection: Connection
  ): Map[Long, Boolean]

  def lastActivations(
      synchronizerContracts: Iterable[(SynchronizerId, Long)],
      beforeOrAtEventSeqId: Long,
  )(
      connection: Connection
  ): Map[(SynchronizerId, Long), Long]

  /** Returns true if the batch lookup is implemented */
  def supportsBatchKeyStateLookups: Boolean

  def contractKey(keyPageQuery: ContractStorageBackend.KeyLookupPageQuery)(
      connection: Connection
  ): ContractStorageBackend.KeyLookupPageResult

  def contractKeysPlain(
      keyPageQueries: Seq[ContractStorageBackend.KeyLookupPageQuery],
      validAtEventSeqId: Long,
  )(
      connection: Connection
  ): Seq[ContractStorageBackend.KeyLookupPageResult]
}

object ContractStorageBackend {
  final case class KeyLookupPageQuery(
      key: Key,
      limit: Int,
      nextPageToken: Option[Long],
      validAtEventSeqId: Long,
  )

  /** @param internalContractId
    *   the internal contract ID of an activation event
    * @param eventSequentialId
    *   the event sequential ID of the activation event
    */
  final case class ContractRef(
      internalContractId: Long,
      eventSequentialId: Long,
  )

  /** @param contractRefs
    *   contract activations in reverse event sequential ID order starting from nextPageToken
    *   (exclusive) or validAtEventSeqId (inclusive) from the KeyLookupPageQuery
    * @param nextPageToken
    *   If available, this is the event sequential ID of the last (earliest) contract. If not
    *   available, this is the last page from the page-sequence.
    */
  final case class KeyLookupPageResult(
      contractRefs: Vector[ContractRef],
      nextPageToken: Option[Long],
  ) {
    def internalContractIds: Vector[Long] = contractRefs.map(_.internalContractId)
    def eventSequentialIds: Vector[Long] = contractRefs.map(_.eventSequentialId)
  }
}

trait EventStorageBackend {

  def updatePointwiseQueries: UpdatePointwiseQueries
  def updateStreamingQueries: UpdateStreamingQueries
  def eventReaderQueries: EventReaderQueries

  /** Part of pruning process, this needs to be in the same transaction as the other pruning related
    * database operations. The underlying DB operation will populate the
    * lapi_pruning_contract_candidate table to prepare for Contract pruning.
    */
  def pruneEvents(
      previousPruneUpToInclusive: Option[Offset],
      previousIncompleteReassignmentOffsets: Vector[Offset],
      pruneUpToInclusive: Offset,
      incompleteReassignmentOffsets: Vector[Offset],
      pruningDbLockMeta: DbLockMeta,
      contractPruningDbLockMeta: DbLockMeta,
  )(implicit
      connection: Connection,
      traceContext: TraceContext,
  ): Unit

  /** WARNING: This should be executed outside a transaction!
    */
  def vacuumAndReindexPruningTable()(implicit
      connection: Connection,
      traceContext: TraceContext,
  ): Unit

  /** Attempt to prune contracts prepared in the lapi_pruning_contract_candidate table. This method
    * is not guaranteed to succeed as issuing write locks, but guaranteed to be not starved / fail
    * fast, if cannot acquire all necessary locks immediately. In case of locking related failure
    * PruningContractsBlockedException will be thrown to adhere to DbDispatcher semantics, and the
    * DB transaction will be rolled back. In case of success the lapi_pruning_contract_candidate
    * table will be emptied.
    *
    * @return
    *   The pruned internal_contract_id-s. And flag indicating if there is more to prune.
    */
  def pruneContracts(
      contractPruningBatchSize: PositiveInt,
      contractPruningDbLockMeta: DbLockMeta,
  )(implicit
      connection: Connection,
      traceContext: TraceContext,
  ): (Iterable[Long], Boolean)

  /** WARNING: This should be executed outside a transaction!
    */
  def vacuumAndReindexContractPruningTable()(implicit
      connection: Connection,
      traceContext: TraceContext,
  ): Unit

  /** Removes all contract candidates from lapi_pruning_contract_candidate table which are not
    * eligible for pruning.
    */
  def cleanPruningCandidates()(implicit
      connection: Connection,
      traceContext: TraceContext,
  ): Unit

  /** Adds contracts to contract pruning candidates lapi_pruning_contract_candidate after the
    * defined exclusive bound. This function intended for indexer crash recovery, where during
    * initialization before the events getting cleaned after ledger-end watermark, the related new
    * contracts are marked for pruning. This function is not pruning the contracts, only adds them
    * as candidates, which will be validated and potentially pruned as part of the next pruning
    * Index DB pruning.
    */
  def addContractPruningCandidatesAfter(
      eventSeqIdExclusive: Long,
      contractPruningDbLockMeta: DbLockMeta,
  )(implicit
      connection: Connection,
      traceContext: TraceContext,
  ): Unit

  def activeContractBatch(
      eventSequentialIds: Iterable[Long],
      allFilterParties: Option[Set[Party]],
  )(connection: Connection): Vector[RawThinActiveContract]

  def lookupActivationSequentialIdByOffset(
      offsets: Iterable[Long]
  )(connection: Connection): Vector[Long]

  def lookupDeactivationSequentialIdByOffset(
      offsets: Iterable[Long]
  )(connection: Connection): Vector[Long]

  def maxEventSequentialId(untilInclusiveOffset: Option[Offset])(
      connection: Connection
  ): Long

  /** Returns the inclusive event sequential id range covering all events whose offset lies within
    * the given (inclusive) offset range, or None when the offset range contains no events (for
    * example when it spans only offset-only updates such as command rejections).
    */
  def eventSequentialIdRange(offsetRange: OffsetRange)(
      connection: Connection
  ): Option[EventSeqIdRange]

  def firstSynchronizerOffsetAfterOrAt(
      synchronizerId: SynchronizerId,
      afterOrAtRecordTimeInclusive: Timestamp,
  )(connection: Connection): Option[SynchronizerOffset]

  def lastSynchronizerOffsetBeforeOrAt(
      synchronizerIdO: Option[SynchronizerId],
      beforeOrAtOffsetInclusive: Offset,
  )(connection: Connection): Option[SynchronizerOffset]

  def synchronizerOffset(offset: Offset)(connection: Connection): Option[SynchronizerOffset]

  def firstSynchronizerOffsetAfterOrAtPublicationTime(
      afterOrAtPublicationTimeInclusive: Timestamp
  )(connection: Connection): Option[SynchronizerOffset]

  def lastSynchronizerOffsetBeforeOrAtPublicationTime(
      beforeOrAtPublicationTimeInclusive: Timestamp
  )(connection: Connection): Option[SynchronizerOffset]

  // Note: Added for offline party replication as CN is using it.
  def lastSynchronizerOffsetBeforeOrAtRecordTime(
      synchronizerId: SynchronizerId,
      beforeOrAtRecordTimeInclusive: Timestamp,
      beforeOrAtLedgerEndOffsetInclusive: Offset,
  )(connection: Connection)(implicit traceContext: TraceContext): Option[SynchronizerOffset]

  def lastSynchronizerOffsetBeforeOrFirstAtRecordTime(
      synchronizerId: SynchronizerId,
      beforeOrAtRecordTime: Timestamp,
  )(connection: Connection): Option[Offset]

  def lastRecordTimeBeforeOrAtSynchronizerOffset(
      synchronizerId: SynchronizerId,
      beforeOrAtOffsetInclusive: Offset,
  )(connection: Connection): Option[CantonTimestamp]

  def fetchTopologyPartyEventIds(party: Option[Party]): IdPageQuery

  def topologyPartyEventBatch(
      eventSequentialIds: SequentialIdBatch
  )(connection: Connection): Vector[RawParticipantAuthorization]

  def fetchDynamicSynchronizerParametersEventIds: IdPageQuery

  def dynamicSynchronizerParametersBatch(
      eventSequentialIds: SequentialIdBatch
  )(connection: Connection): Vector[RawDynamicSynchronizerParameters]

  def topologyEventOffsetPublishedOnRecordTime(
      synchronizerId: SynchronizerId,
      recordTime: CantonTimestamp,
  )(connection: Connection): Option[Offset]

  def fetchAcsCommitments(
      eventSequentialIds: SequentialIdBatch,
      synchronizerId: SynchronizerId,
      descendingOrder: Boolean,
  )(connection: Connection): Vector[RawAcsCommitment]

  def fetchEventPayloadsAcsDelta(target: EventPayloadSourceForUpdatesAcsDelta)(
      eventSequentialIds: SequentialIdBatch,
      requestingPartiesForTx: Option[Set[Party]],
      requestingPartiesForReassignment: Option[Set[Party]],
  )(connection: Connection): Vector[RawThinAcsDeltaEvent]

  def fetchEventPayloadsLedgerEffects(target: EventPayloadSourceForUpdatesLedgerEffects)(
      eventSequentialIds: SequentialIdBatch,
      requestingPartiesForTx: Option[Set[Party]],
      requestingPartiesForReassignment: Option[Set[Party]],
  )(connection: Connection): Vector[RawThinLedgerEffectsEvent]

  /** Adds activations to the Active Contracts Head Snapshot (ACHS) for a specified range of event
    * sequential IDs that are still active at a given event sequential ID.
    *
    * @param params
    *   The parameters for adding activations to the ACHS. It includes:
    *   - range: The event sequential ID range.
    *   - activeAt: The event sequential ID at which the contracts are still active.
    * @param connection
    *   The database connection to be used for the operation.
    */
  def addActivationsToAchs(
      params: AchsAddActivationsParams
  )(connection: Connection): Unit

  /** Removes activations from the Active Contracts Head Snapshot (ACHS) looking at a specified
    * range of event sequential IDs in the deactivations table.
    *
    * @param range
    *   The event sequential ID range to look for deactivations.
    * @param connection
    *   The database connection to be used for the operation.
    */
  def removeDeactivatedFromAchs(
      range: EventSeqIdRange
  )(connection: Connection): Unit

  /** Removes entries from Active Contracts Head Snapshot above the specified event sequential ID
    */
  def deletePartiallyIngestedAchsData(fromExclusiveEventSeqId: Long)(
      connection: Connection
  ): Unit

  def lockExclusivelyPruningProcessingTable(
      pruningDbLockMeta: DbLockMeta
  )(implicit connection: Connection, traceContext: TraceContext): Unit

  def lockExclusivelyContractPruningProcessingTable(
      contractPruningDbLockMeta: DbLockMeta
  )(implicit connection: Connection, traceContext: TraceContext): Unit

  /** @return
    *   the missing internal contract IDs
    */
  def readLockInternalContractIds(
      internalContractIds: Set[Long],
      dbLockMeta: DbLockMeta,
  )(implicit connection: Connection, traceContext: TraceContext): Set[Long]

  def writeLockInternalContractIds(whereInternalContractIdExprs: CompositeSql)(
      connection: Connection
  ): Unit

  def archiveDeactivations(transactionOffsets: Iterable[Offset])(
      connection: Connection
  ): Map[Offset, Vector[DeactivatedContractInfo]]
}

object EventStorageBackend {
  class PruningContractsBlockedException extends RuntimeException
  class CannotAcquireAllRowLocksException extends RuntimeException

  sealed trait RawEvent extends Product with Serializable {
    def commonEventProperties: CommonEventProperties
    final def offset: Long = commonEventProperties.offset
    final def nodeId: Int = commonEventProperties.nodeId
    final def eventSeqId: Long = commonEventProperties.eventSequentialId
    final def workflowId: Option[String] = commonEventProperties.workflowId
    final def synchronizerId: String = commonEventProperties.synchronizerId
    final def recordTime: Timestamp = commonEventProperties.recordTime

    def templateId: FullIdentifier
    def witnessParties: Set[String]
    def contractId: ContractId
  }

  sealed trait RawAcsDeltaEvent extends RawEvent
  sealed trait RawLedgerEffectsEvent extends RawEvent

  sealed trait RawUpdateEvent {
    def commonUpdateProperties: CommonUpdateProperties
    final def commandId: Option[String] = commonUpdateProperties.commandId
    final def updateId: String = commonUpdateProperties.updateId
    final def traceContext: Array[Byte] = commonUpdateProperties.traceContext
    final def trafficCost: Option[Long] = commonUpdateProperties.trafficCost
  }

  sealed trait RawReassignmentEvent extends RawEvent with RawUpdateEvent {
    def reassignmentProperties: ReassignmentProperties
    final def reassignmentId: String = reassignmentProperties.reassignmentId
    final def submitter: Option[String] = reassignmentProperties.submitter
    final def reassignmentCounter: Long = reassignmentProperties.reassignmentCounter

    def sourceSynchronizerId: String
    def targetSynchronizerId: String

    final override def commonUpdateProperties: CommonUpdateProperties =
      reassignmentProperties.commonUpdateProperties
    final override def commonEventProperties: CommonEventProperties =
      reassignmentProperties.commonEventProperties
  }

  sealed trait RawTransactionEvent extends RawEvent with RawUpdateEvent {
    def transactionProperties: TransactionProperties
    final def transactionHash: Option[ByteString] =
      transactionProperties.transactionHash

    def ledgerEffectiveTime: Timestamp

    final override def commonUpdateProperties: CommonUpdateProperties =
      transactionProperties.commonUpdateProperties
    final override def commonEventProperties: CommonEventProperties =
      transactionProperties.commonEventProperties
  }

  sealed trait RawThinEvent extends Product with Serializable {
    def offset: Long
    def eventSeqId: Long
  }

  sealed trait RawParticipantEvent extends RawEvent with RawUpdateEvent {
    def participantEventProperties: ParticipantEventProperties
    def category: PersistentParticipantEventUpdateCategory = participantEventProperties.category

    final override def commonUpdateProperties: CommonUpdateProperties =
      participantEventProperties.commonUpdateProperties
    final override def commonEventProperties: CommonEventProperties =
      participantEventProperties.commonEventProperties
  }

  sealed trait RawThinAcsDeltaEvent extends RawThinEvent
  sealed trait RawThinLedgerEffectsEvent extends RawThinEvent

  sealed trait RawThinTransactionEvent extends RawThinEvent
  sealed trait RawThinReassignmentEvent extends RawThinEvent
  sealed trait RawThinParticipantEvent extends RawThinEvent

  final case class CommonEventProperties(
      eventSequentialId: Long,
      offset: Long,
      nodeId: Int,
      workflowId: Option[String],
      synchronizerId: String,
      recordTime: Timestamp,
  )

  final case class CommonUpdateProperties(
      updateId: String,
      commandId: Option[String],
      traceContext: Array[Byte],
      trafficCost: Option[Long],
  )

  final case class TransactionProperties(
      commonEventProperties: CommonEventProperties,
      commonUpdateProperties: CommonUpdateProperties,
      transactionHash: Option[ByteString],
  )

  final case class ReassignmentProperties(
      commonEventProperties: CommonEventProperties,
      commonUpdateProperties: CommonUpdateProperties,
      reassignmentId: String,
      submitter: Option[String],
      reassignmentCounter: Long,
  )

  final case class ParticipantEventProperties(
      commonEventProperties: CommonEventProperties,
      commonUpdateProperties: CommonUpdateProperties,
      reassignmentCounter: Long,
      category: PersistentParticipantEventUpdateCategory,
  )

  final case class ThinCreatedEventProperties(
      representativePackageId: Ref.PackageId,
      filteredAdditionalWitnessParties: Set[String],
      internalContractId: Long,
      requestingParties: Option[Set[String]],
      reassignmentCounter: Long,
      acsDeltaForParticipant: Boolean,
  )

  sealed trait FatCreatedEvent extends RawEvent {
    def fatCreatedEventProperties: FatCreatedEventProperties
    final def fatContract: FatContract = fatCreatedEventProperties.fatContract
    final def representativePackageId: Ref.PackageId =
      fatCreatedEventProperties.thinCreatedEventProperties.representativePackageId
    final def internalContractId: Long =
      fatCreatedEventProperties.thinCreatedEventProperties.internalContractId
    final def acsDeltaForWitnesses: Boolean =
      fatCreatedEventProperties.thinCreatedEventProperties.acsDeltaForParticipant &&
        fatCreatedEventProperties.fatContract.stakeholders.iterator
          .map(_.toString)
          .exists(witnessParties)

    override final def templateId: FullIdentifier =
      fatCreatedEventProperties.fatContract.templateId.toFullIdentifier(
        fatCreatedEventProperties.fatContract.packageName
      )

    override final val witnessParties: Set[String] =
      fatCreatedEventProperties.thinCreatedEventProperties.filteredAdditionalWitnessParties.iterator
        .++(fatCreatedEventProperties.fatContract.stakeholders.iterator.map(_.toString))
        .filter(party =>
          fatCreatedEventProperties.thinCreatedEventProperties.requestingParties match {
            case Some(requestingParties) => requestingParties.contains(party)
            case None => true
          }
        )
        .toSet

    override def contractId: ContractId = fatCreatedEventProperties.fatContract.contractId
  }

  final case class FatCreatedEventProperties(
      thinCreatedEventProperties: ThinCreatedEventProperties,
      fatContract: FatContract,
  )

  final case class RawThinActiveContract(
      commonEventProperties: CommonEventProperties,
      thinCreatedEventProperties: ThinCreatedEventProperties,
  ) extends RawThinEvent {
    override def offset: Long = commonEventProperties.offset
    override def eventSeqId: Long = commonEventProperties.eventSequentialId
  }

  final case class RawFatActiveContract(
      commonEventProperties: CommonEventProperties,
      fatCreatedEventProperties: FatCreatedEventProperties,
  ) extends RawEvent
      with FatCreatedEvent

  final case class RawThinCreatedEvent(
      transactionProperties: TransactionProperties,
      thinCreatedEventProperties: ThinCreatedEventProperties,
  ) extends RawThinAcsDeltaEvent
      with RawThinLedgerEffectsEvent
      with RawThinTransactionEvent {
    override def offset: Long = transactionProperties.commonEventProperties.offset
    override def eventSeqId: Long = transactionProperties.commonEventProperties.eventSequentialId
  }

  final case class RawFatCreatedEvent(
      transactionProperties: TransactionProperties,
      fatCreatedEventProperties: FatCreatedEventProperties,
  ) extends RawAcsDeltaEvent
      with RawLedgerEffectsEvent
      with RawTransactionEvent
      with FatCreatedEvent {
    override def ledgerEffectiveTime: Timestamp =
      fatCreatedEventProperties.fatContract.createdAt.time
  }

  final case class RawThinAssignEvent(
      reassignmentProperties: ReassignmentProperties,
      thinCreatedEventProperties: ThinCreatedEventProperties,
      sourceSynchronizerId: String,
  ) extends RawThinAcsDeltaEvent
      with RawThinLedgerEffectsEvent
      with RawThinReassignmentEvent {
    override def offset: Long = reassignmentProperties.commonEventProperties.offset
    override def eventSeqId: Long = reassignmentProperties.commonEventProperties.eventSequentialId
  }

  final case class RawFatAssignEvent(
      reassignmentProperties: ReassignmentProperties,
      fatCreatedEventProperties: FatCreatedEventProperties,
      sourceSynchronizerId: String,
  ) extends RawAcsDeltaEvent
      with RawLedgerEffectsEvent
      with RawReassignmentEvent
      with FatCreatedEvent {
    override def targetSynchronizerId: String = synchronizerId
  }

  final case class RawArchivedEvent(
      transactionProperties: TransactionProperties,
      contractId: ContractId,
      templateId: FullIdentifier,
      filteredStakeholderParties: Set[String],
      ledgerEffectiveTime: Timestamp,
      deactivatedEventSeqId: Option[Long],
  ) extends RawAcsDeltaEvent
      with RawTransactionEvent
      with RawThinAcsDeltaEvent
      with RawThinTransactionEvent {
    override def witnessParties: Set[String] = filteredStakeholderParties
  }

  final case class RawExercisedEvent(
      transactionProperties: TransactionProperties,
      contractId: ContractId,
      templateId: FullIdentifier,
      exerciseConsuming: Boolean,
      exerciseChoice: ChoiceName,
      exerciseChoiceInterface: Option[Ref.Identifier],
      exerciseArgument: Array[Byte],
      exerciseArgumentCompression: Option[Int],
      exerciseResult: Option[Array[Byte]],
      exerciseResultCompression: Option[Int],
      exerciseActors: Set[String],
      exerciseLastDescendantNodeId: Int,
      filteredAdditionalWitnessParties: Set[String],
      filteredStakeholderParties: Set[String],
      ledgerEffectiveTime: Timestamp,
      deactivatedEventSeqId: Option[Long],
      acsDeltaForParticipant: Boolean,
  ) extends RawLedgerEffectsEvent
      with RawTransactionEvent
      with RawThinLedgerEffectsEvent
      with RawThinTransactionEvent {
    override def witnessParties: Set[String] =
      filteredStakeholderParties ++ filteredAdditionalWitnessParties

    def acsDeltaForWitnesses: Boolean =
      acsDeltaForParticipant && filteredStakeholderParties.nonEmpty
  }

  final case class RawUnassignEvent(
      reassignmentProperties: ReassignmentProperties,
      contractId: ContractId,
      templateId: FullIdentifier,
      filteredStakeholderParties: Set[String],
      assignmentExclusivity: Option[Timestamp],
      targetSynchronizerId: String,
      deactivatedEventSeqId: Option[Long],
  ) extends RawAcsDeltaEvent
      with RawLedgerEffectsEvent
      with RawReassignmentEvent
      with RawThinAcsDeltaEvent
      with RawThinLedgerEffectsEvent
      with RawThinReassignmentEvent {
    override def witnessParties: Set[String] = filteredStakeholderParties

    override def sourceSynchronizerId: String = synchronizerId
  }

  final case class RawThinAddEvent(
      participantEventProperties: ParticipantEventProperties,
      thinCreatedEventProperties: ThinCreatedEventProperties,
  ) extends RawThinAcsDeltaEvent
      with RawThinLedgerEffectsEvent
      with RawThinParticipantEvent {
    override def offset: Long = participantEventProperties.commonEventProperties.offset
    override def eventSeqId: Long =
      participantEventProperties.commonEventProperties.eventSequentialId
  }

  final case class RawFatAddEvent(
      participantEventProperties: ParticipantEventProperties,
      fatCreatedEventProperties: FatCreatedEventProperties,
  ) extends RawAcsDeltaEvent
      with RawLedgerEffectsEvent
      with RawParticipantEvent
      with FatCreatedEvent

  /** @param exerciseActors
    *   the signatories of the removed contract, falling back to all stakeholders if they are not
    *   known. Used as acting parties if the Remove is served as an archival exercise.
    */
  final case class RawRemoveEvent(
      participantEventProperties: ParticipantEventProperties,
      contractId: ContractId,
      templateId: FullIdentifier,
      filteredStakeholderParties: Set[String],
      exerciseActors: Set[String],
      deactivatedEventSeqId: Option[Long],
  ) extends RawAcsDeltaEvent
      with RawLedgerEffectsEvent
      with RawParticipantEvent
      with RawThinAcsDeltaEvent
      with RawThinLedgerEffectsEvent
      with RawThinParticipantEvent {
    override def witnessParties: Set[String] = filteredStakeholderParties
  }

  final case class SynchronizerOffset(
      offset: Offset,
      synchronizerId: SynchronizerId,
      recordTime: Timestamp,
      publicationTime: Timestamp,
  )

  sealed trait RawTopologyEvent extends Product with Serializable {
    def offset: Offset
    def updateId: String
    def synchronizerId: String
    def recordTime: Timestamp
    def traceContext: Array[Byte]
  }

  final case class RawParticipantAuthorization(
      offset: Offset,
      updateId: String,
      partyId: String,
      participantId: String,
      authorizationEvent: AuthorizationEvent,
      recordTime: Timestamp,
      synchronizerId: String,
      traceContext: Array[Byte],
  ) extends RawTopologyEvent

  final case class RawDynamicSynchronizerParameters(
      offset: Offset,
      eventSequentialId: Long,
      updateId: String,
      synchronizerId: String,
      recordTime: Timestamp,
      payload: Array[Byte],
      traceContext: Array[Byte],
  ) extends RawTopologyEvent

  final case class RawAcsCommitment(
      offset: Offset,
      eventSequentialId: Long,
      updateId: String,
      synchronizerId: String,
      recordTime: Timestamp,
      payload: Array[Byte],
      traceContext: Array[Byte],
  )

  sealed trait SequentialIdBatch
  object SequentialIdBatch {
    final case class EventSeqIdRange(startInclusive: Long, endInclusive: Long)
        extends SequentialIdBatch
        with PrettyPrintingFromCompanion {

      lazy val flipped: EventSeqIdRange = EventSeqIdRange(
        startInclusive = endInclusive,
        endInclusive = startInclusive,
      )

      override def prettyCompanion: PrettyPrintingCompanion[EventSeqIdRange] = EventSeqIdRange
    }
    object EventSeqIdRange extends PrettyPrintingCompanion[EventSeqIdRange] {
      override protected val pretty: Pretty[EventSeqIdRange] = prettyOfString(range =>
        s"event seq id range [${range.startInclusive}, ${range.endInclusive}]"
      )

      /** Builds a non-empty range, or `None` when the range is empty (i.e. `startInclusive` is
        * greater than `endInclusive`). Use this to represent emptiness as `None` rather than an
        * inverted range, so callers short-circuit uniformly.
        */
      def nonEmptyAscending(startInclusive: Long, endInclusive: Long): Option[EventSeqIdRange] =
        Option.when(startInclusive <= endInclusive)(EventSeqIdRange(startInclusive, endInclusive))
    }

    final case class Ids(ids: Iterable[Long]) extends SequentialIdBatch
  }
}

trait DataSourceStorageBackend {
  def createDataSource(
      dataSourceConfig: DataSourceStorageBackend.DataSourceConfig,
      connectionInitHook: Option[Connection => Unit] = None,
  ): DataSource

  def checkCompatibility(@unused connection: Connection)(implicit
      @unused traceContext: TraceContext
  ): Unit = ()

  def checkDatabaseAvailable(connection: Connection): Unit
}

object DataSourceStorageBackend {

  /** @param jdbcUrl
    *   JDBC URL of the database, parameter to establish the connection between the application and
    *   the database
    * @param postgresConfig
    *   configurations which apply only for the PostgresSQL backend
    */
  final case class DataSourceConfig(
      jdbcUrl: String,
      postgresConfig: PostgresDataSourceConfig = PostgresDataSourceConfig(),
  )
}

trait DBLockStorageBackend {
  def tryAcquire(
      lockId: DBLockStorageBackend.LockId,
      lockMode: DBLockStorageBackend.LockMode,
  )(connection: Connection): Option[DBLockStorageBackend.Lock]

  def release(lock: DBLockStorageBackend.Lock)(connection: Connection): Boolean

  def lock(id: Int): DBLockStorageBackend.LockId

  def dbLockSupported: Boolean
}

object DBLockStorageBackend {
  final case class Lock(lockId: LockId, lockMode: LockMode)

  trait LockId

  sealed trait LockMode
  object LockMode {
    case object Exclusive extends LockMode
    case object Shared extends LockMode
  }
}

trait IntegrityStorageBackend {

  /** Verifies the integrity of the index database, throwing an exception if any issue is found.
    * This operation is allowed to take some time to finish. It is not expected that it is used
    * during regular index/indexer operation.
    */
  @VisibleForTesting
  def verifyIntegrity(failForEmptyDB: Boolean = true, inMemoryCantonStore: Boolean = false)(
      connection: Connection
  ): Unit

  @VisibleForTesting
  def numberOfAcceptedTransactionsFor(synchronizerId: SynchronizerId)(
      connection: Connection
  ): Int

  @VisibleForTesting
  def moveLedgerEndBackToScratch()(connection: Connection): Unit
}

trait StringInterningStorageBackend {
  def loadStringInterningEntries(fromIdExclusive: Int, untilIdInclusive: Int)(
      connection: Connection
  ): Vector[(Int, String)]

  def loadStringInterningEntriesRange(
      fromExclusive: String,
      toInclusive: String,
  )(connection: Connection): Vector[(Int, String)]

  def lastExternalStringInRange(
      prefix: String,
      fromExclusive: String,
      limit: Int,
  )(connection: Connection): Option[String]

  def batchLookupInternalIds(rawStrings: Iterable[String])(
      connection: Connection
  ): Vector[(Int, String)]

  def batchLookupExternalStrings(ids: Iterable[Int])(
      connection: Connection
  ): Vector[(Int, String)]
}
