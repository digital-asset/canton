// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.store.backend.common

import anorm.SqlParser.*
import anorm.{Row, RowParser, SimpleSql, ~}
import cats.syntax.all.*
import com.digitalasset.canton.ReassignmentCounter
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.data.{CantonTimestamp, Offset}
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.ledger.participant.state.Update.TopologyTransactionEffective.AuthorizationEvent
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging, TracedLogger}
import com.digitalasset.canton.platform.store.backend.Conversions.{
  contractId,
  parties,
  timestampFromMicros,
}
import com.digitalasset.canton.platform.store.backend.EventStorageBackend.*
import com.digitalasset.canton.platform.store.backend.EventStorageBackend.SequentialIdBatch.EventSeqIdRange
import com.digitalasset.canton.platform.store.backend.ParameterStorageBackend.AchsAddActivationsParams
import com.digitalasset.canton.platform.store.backend.PersistentParticipantEventUpdateCategory.{
  AcsImport,
  AcsImportTxStyle,
  OnlinePartyReplication,
  Purge,
  PurgeTxStyle,
}
import com.digitalasset.canton.platform.store.backend.RowDef.*
import com.digitalasset.canton.platform.store.backend.common.ComposableQuery.{
  CompositeSql,
  SqlStringInterpolation,
}
import com.digitalasset.canton.platform.store.backend.common.QueryStrategy.{
  DbLockMeta,
  withoutNetworkTimeout,
}
import com.digitalasset.canton.platform.store.backend.common.SimpleSqlExtensions.*
import com.digitalasset.canton.platform.store.backend.{
  Conversions,
  EventStorageBackend,
  PersistentEventType,
  PersistentParticipantEventUpdateCategory,
  RowDef,
}
import com.digitalasset.canton.platform.store.cache.LedgerEndCache
import com.digitalasset.canton.platform.store.dao.LedgerDaoUpdateReader.DeactivatedContractInfo
import com.digitalasset.canton.platform.store.dao.PaginatingAsyncStream.IdPageQuery
import com.digitalasset.canton.platform.store.dao.events.{
  DecomposedTemplatePartyFilter,
  OffsetRange,
}
import com.digitalasset.canton.platform.store.interning.StringInterning
import com.digitalasset.canton.platform.{ContractId, Party}
import com.digitalasset.canton.protocol.ReassignmentId
import com.digitalasset.canton.topology.SynchronizerId
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.daml.lf.data.Ref
import com.digitalasset.daml.lf.data.Ref.{
  ChoiceName,
  FullIdentifier,
  Identifier,
  NameTypeConRefConverter,
}
import com.digitalasset.daml.lf.data.Time.Timestamp
import com.google.protobuf.ByteString

import java.sql.{Connection, PreparedStatement}
import scala.util.Using

object EventStorageBackendTemplate {

  private val MaxBatchSizeOfIncompleteReassignmentOffsetTempTablePopulation: Int = 500

  object RowDefs {
    import CommonRowDefs.*

    // update related
    val workflowId: RowDef[Option[String]] =
      column("workflow_id", str(_).?)

    def sourceSynchronizerId(stringInterning: StringInterning): RowDef[SynchronizerId] =
      genSynchronizerId("source_synchronizer_id")(stringInterning)

    def targetSynchronizerId(stringInterning: StringInterning): RowDef[SynchronizerId] =
      genSynchronizerId("target_synchronizer_id")(stringInterning)

    val eventOffset: RowDef[Offset] =
      offset("event_offset")
    val updateIdDef: RowDef[String] =
      updateId.map(_.toHexString)

    def commandId(
        stringInterning: StringInterning,
        allQueryingPartiesO: Option[Set[Party]],
    ): RowDef[Option[String]] =
      (
        CommonRowDefs.commandId.?,
        submitters(stringInterning).?,
      ).mapN(filteredCommandId(_, _, allQueryingPartiesO))

    val transactionHash: RowDef[Option[ByteString]] =
      column("external_transaction_hash", byteArray).?.map(_.map(ByteString.copyFrom(_)))

    def trafficCost(
        stringInterning: StringInterning,
        allQueryingPartiesO: Option[Set[Party]],
    ): RowDef[Option[Long]] =
      (
        CommonRowDefs.trafficCost.?,
        submitters(stringInterning).?,
      ).mapN(filteredTrafficCost(_, _, allQueryingPartiesO))

    // event related
    val nodeId: RowDef[Int] =
      column("node_id", int)
    val eventSequentialId: RowDef[Long] =
      column("event_sequential_id", long)

    def filteredAdditionalWitnesses(
        stringInterning: StringInterning,
        allQueryingPartiesO: Option[Set[Party]],
    )(witnessIsAcsDelta: Boolean): RowDef[Set[String]] =
      if (witnessIsAcsDelta)
        static(Set.empty)
      else
        column("additional_witnesses", parties(stringInterning)(_))
          .map(filterWitnesses(allQueryingPartiesO, _))

    val eventType: RowDef[PersistentEventType] =
      column("event_type", int(_).map(PersistentEventType.fromInt))
    val eventTypeAndCategory
        : RowDef[(PersistentEventType, Option[PersistentParticipantEventUpdateCategory])] =
      (
        column("event_type", int(_).map(PersistentEventType.fromInt)),
        column(
          "participant_event_category",
          int(_).?.map(_.map(PersistentParticipantEventUpdateCategory.fromInt)),
        ),
      ).mapN((_, _))
    val deactivatedEventSeqId: RowDef[Option[Long]] =
      column("deactivated_event_sequential_id", long(_).?)

    // contract related
    def representativePackageId(stringInterning: StringInterning): RowDef[Ref.PackageId] =
      column("representative_package_id", int(_).map(stringInterning.packageId.externalize))

    val contractIdDef: RowDef[ContractId] =
      column("contract_id", contractId)
    val internalContractId: RowDef[Long] =
      column("internal_contract_id", long)
    val reassignmentCounter: RowDef[Long] =
      column("reassignment_counter", long(_).?.map(_.getOrElse(0L)))
    val ledgerEffectiveTime: RowDef[Timestamp] =
      column("ledger_effective_time", timestampFromMicros)

    def templateId(stringInterning: StringInterning): RowDef[FullIdentifier] =
      (
        column("template_id", int(_).map(stringInterning.templateId.externalize)),
        column("package_id", int(_).map(stringInterning.packageId.externalize)),
      ).mapN(_ toFullIdentifier _)

    def filteredStakeholderParties(
        stringInterning: StringInterning,
        allQueryingPartiesO: Option[Set[Party]],
    ): RowDef[Set[String]] =
      // stakeholders are not present in various_witnessed, but exercises and transient/divulged contracts retrieved from there
      column("stakeholders", parties(stringInterning)(_).?)
        .map(_.getOrElse(Seq.empty))
        .map(filterWitnesses(allQueryingPartiesO, _))

    // reassignment related
    val reassignmentId: RowDef[String] =
      column(
        "reassignment_id",
        byteArray(_).map(ReassignmentId.fromBytes(_).toProtoPrimitive),
      )

    def submitter(stringInterning: StringInterning): RowDef[Option[String]] =
      column("submitters", parties(stringInterning)(_).?.map(_.getOrElse(Seq.empty).headOption))

    val assignmentExclusivity: RowDef[Option[Timestamp]] =
      column("assignment_exclusivity", timestampFromMicros(_).?)

    // exercise related
    val consuming: RowDef[Boolean] =
      column("consuming", bool(_))

    def exerciseChoice(stringInterning: StringInterning): RowDef[ChoiceName] =
      column("exercise_choice", int(_).map(stringInterning.choiceName.externalize))

    def exerciseChoiceInterface(stringInterning: StringInterning): RowDef[Option[Identifier]] =
      column(
        "exercise_choice_interface",
        int(_).?.map(_.map(stringInterning.interfaceId.externalize)),
      )

    val exerciseArgument: RowDef[Array[Byte]] =
      column("exercise_argument", byteArray(_))
    val exerciseArgumentCompression: RowDef[Option[Int]] =
      column("exercise_argument_compression", int(_).?)
    val exerciseResult: RowDef[Option[Array[Byte]]] =
      column("exercise_result", byteArray(_).?)
    val exerciseResultCompression: RowDef[Option[Int]] =
      column("exercise_result_compression", int(_).?)

    def exerciseActors(stringInterning: StringInterning): RowDef[Set[String]] =
      column("exercise_actors", parties(stringInterning)(_).map(_.map(_.toString).toSet))

    /** The signatories of a removed contract are stored as exercise actors, if known. Otherwise
      * falls back to all stakeholders.
      */
    def removeEventExerciseActors(stringInterning: StringInterning): RowDef[Set[String]] =
      (
        column("exercise_actors", parties(stringInterning)(_).?),
        column("stakeholders", parties(stringInterning)(_).?),
      ).mapN((actorsO, stakeholdersO) =>
        actorsO.orElse(stakeholdersO).getOrElse(Seq.empty).map(_.toString).toSet
      )

    val exerciseLastDescendantNodeId: RowDef[Int] =
      column("exercise_last_descendant_node_id", int)

    // party related
    def partyId(stringInterning: StringInterning) =
      column("party_id", int).map(stringInterning.party.externalize)

    // participant related
    def participantId(stringInterning: StringInterning) =
      column("participant_id", int).map(stringInterning.participantId.externalize)

    def participantEventCategory =
      column("participant_event_category", int).map(
        PersistentParticipantEventUpdateCategory.fromInt
      )

    // properties
    def commonEventPropertiesParser(
        stringInterning: StringInterning
    ): RowDef[CommonEventProperties] =
      (
        eventSequentialId,
        eventOffset.map(_.unwrap),
        nodeId,
        workflowId,
        synchronizerId(stringInterning).map(_.toProtoPrimitive),
        recordTime,
      ).mapN(CommonEventProperties.apply)

    def commonUpdatePropertiesParser(
        stringInterning: StringInterning,
        allQueryingPartiesO: Option[Set[Party]],
    ): RowDef[CommonUpdateProperties] =
      (
        updateIdDef,
        commandId(stringInterning, allQueryingPartiesO),
        traceContext,
        trafficCost(stringInterning, allQueryingPartiesO),
      ).mapN(CommonUpdateProperties.apply)

    def transactionPropertiesParser(
        stringInterning: StringInterning,
        allQueryingPartiesO: Option[Set[Party]],
    ): RowDef[TransactionProperties] =
      (
        commonEventPropertiesParser(stringInterning),
        commonUpdatePropertiesParser(stringInterning, allQueryingPartiesO),
        transactionHash,
      ).mapN(TransactionProperties.apply)

    def reassignmentPropertiesParser(
        stringInterning: StringInterning,
        allQueryingPartiesO: Option[Set[Party]],
    ): RowDef[ReassignmentProperties] =
      (
        commonEventPropertiesParser(stringInterning),
        commonUpdatePropertiesParser(stringInterning, allQueryingPartiesO),
        reassignmentId,
        submitter(stringInterning),
        reassignmentCounter,
      ).mapN(ReassignmentProperties.apply)

    def participantEventPropertiesParser(
        stringInterning: StringInterning,
        allQueryingPartiesO: Option[Set[Party]],
    ): RowDef[ParticipantEventProperties] =
      (
        commonEventPropertiesParser(stringInterning),
        commonUpdatePropertiesParser(stringInterning, allQueryingPartiesO),
        reassignmentCounter,
        participantEventCategory,
      ).mapN(ParticipantEventProperties.apply)

    def thinCreatedEventPropertiesParser(
        stringInterning: StringInterning,
        allQueryingPartiesO: Option[Set[Party]],
        witnessIsAcsDelta: Boolean,
        eventIsAcsDeltaForParticipant: Boolean,
    ): RowDef[ThinCreatedEventProperties] =
      (
        representativePackageId(stringInterning),
        filteredAdditionalWitnesses(stringInterning, allQueryingPartiesO)(witnessIsAcsDelta),
        internalContractId,
        static(allQueryingPartiesO.map(_.map(_.toString))),
        if (eventIsAcsDeltaForParticipant) reassignmentCounter else static(0L),
        static(eventIsAcsDeltaForParticipant),
      ).mapN(ThinCreatedEventProperties.apply)

    // raws
    def rawThinActiveContractParser(
        stringInterning: StringInterning,
        allQueryingPartiesO: Option[Set[Party]],
    ): RowDef[RawThinActiveContract] =
      (
        commonEventPropertiesParser(stringInterning),
        thinCreatedEventPropertiesParser(
          stringInterning = stringInterning,
          allQueryingPartiesO = allQueryingPartiesO,
          witnessIsAcsDelta = true,
          eventIsAcsDeltaForParticipant = true,
        ),
      ).mapN(RawThinActiveContract.apply)

    def rawThinCreatedEventParser(
        stringInterning: StringInterning,
        allQueryingPartiesO: Option[Set[Party]],
        witnessIsAcsDelta: Boolean,
        eventIsAcsDeltaForParticipant: Boolean,
    ): RowDef[RawThinCreatedEvent] =
      (
        transactionPropertiesParser(stringInterning, allQueryingPartiesO),
        thinCreatedEventPropertiesParser(
          stringInterning = stringInterning,
          allQueryingPartiesO = allQueryingPartiesO,
          witnessIsAcsDelta = witnessIsAcsDelta,
          eventIsAcsDeltaForParticipant = eventIsAcsDeltaForParticipant,
        ),
      ).mapN(RawThinCreatedEvent.apply)

    def rawThinAssignEventParser(
        stringInterning: StringInterning,
        allQueryingPartiesO: Option[Set[Party]],
    ): RowDef[RawThinAssignEvent] =
      (
        reassignmentPropertiesParser(stringInterning, allQueryingPartiesO),
        thinCreatedEventPropertiesParser(
          stringInterning = stringInterning,
          allQueryingPartiesO = allQueryingPartiesO,
          witnessIsAcsDelta = true,
          eventIsAcsDeltaForParticipant = true,
        ),
        sourceSynchronizerId(stringInterning).map(_.toProtoPrimitive),
      ).mapN(RawThinAssignEvent.apply)

    def rawArchivedEventParser(
        stringInterning: StringInterning,
        allQueryingPartiesO: Option[Set[Party]],
        acsDeltaForParticipant: Boolean,
    ): RowDef[RawArchivedEvent] =
      (
        transactionPropertiesParser(stringInterning, allQueryingPartiesO),
        contractIdDef,
        templateId(stringInterning),
        if (acsDeltaForParticipant) filteredStakeholderParties(stringInterning, allQueryingPartiesO)
        else static(Set.empty[String]),
        ledgerEffectiveTime,
        if (acsDeltaForParticipant) deactivatedEventSeqId
        else static(None),
      ).mapN(RawArchivedEvent.apply)

    def rawExercisedEventParser(
        stringInterning: StringInterning,
        allQueryingPartiesO: Option[Set[Party]],
        eventIsAcsDeltaForParticipant: Boolean,
    ): RowDef[RawExercisedEvent] =
      (
        transactionPropertiesParser(stringInterning, allQueryingPartiesO),
        contractIdDef,
        templateId(stringInterning),
        if (eventIsAcsDeltaForParticipant) static(true) else consuming,
        exerciseChoice(stringInterning),
        exerciseChoiceInterface(stringInterning),
        exerciseArgument,
        exerciseArgumentCompression,
        exerciseResult,
        exerciseResultCompression,
        exerciseActors(stringInterning),
        exerciseLastDescendantNodeId,
        filteredAdditionalWitnesses(stringInterning, allQueryingPartiesO)(witnessIsAcsDelta =
          false
        ),
        if (eventIsAcsDeltaForParticipant)
          filteredStakeholderParties(stringInterning, allQueryingPartiesO)
        else static(Set.empty[String]),
        ledgerEffectiveTime,
        if (eventIsAcsDeltaForParticipant) deactivatedEventSeqId
        else static(Option.empty[Long]),
        static(eventIsAcsDeltaForParticipant),
      ).mapN(RawExercisedEvent.apply)

    def rawUnassignEventParser(
        stringInterning: StringInterning,
        allQueryingPartiesO: Option[Set[Party]],
    ): RowDef[RawUnassignEvent] =
      (
        reassignmentPropertiesParser(stringInterning, allQueryingPartiesO),
        contractIdDef,
        templateId(stringInterning),
        filteredStakeholderParties(stringInterning, allQueryingPartiesO),
        assignmentExclusivity,
        targetSynchronizerId(stringInterning).map(_.toProtoPrimitive),
        deactivatedEventSeqId,
      ).mapN(RawUnassignEvent.apply)

    def rawThinAddEventParser(
        stringInterning: StringInterning,
        allQueryingPartiesO: Option[Set[Party]],
    ): RowDef[RawThinAddEvent] =
      (
        participantEventPropertiesParser(stringInterning, allQueryingPartiesO),
        thinCreatedEventPropertiesParser(
          stringInterning = stringInterning,
          allQueryingPartiesO = allQueryingPartiesO,
          witnessIsAcsDelta = true,
          eventIsAcsDeltaForParticipant = true,
        ),
      ).mapN(RawThinAddEvent.apply)

    def rawRemoveEventParser(
        stringInterning: StringInterning,
        allQueryingPartiesO: Option[Set[Party]],
    ): RowDef[RawRemoveEvent] =
      (
        participantEventPropertiesParser(stringInterning, allQueryingPartiesO),
        contractIdDef,
        templateId(stringInterning),
        filteredStakeholderParties(stringInterning, allQueryingPartiesO),
        removeEventExerciseActors(stringInterning),
        deactivatedEventSeqId,
      ).mapN(RawRemoveEvent.apply)

    private def authorizationEventParser(
        authorizationLevelColumnName: String,
        authorizationEventTypeColumnName: String,
    ): RowDef[AuthorizationEvent] =
      (
        column(authorizationEventTypeColumnName, int),
        column(authorizationLevelColumnName, int),
      ).mapN(Conversions.authorizationEvent)

    def partyToParticipantEventParser(
        stringInterning: StringInterning
    ): RowDef[RawParticipantAuthorization] =
      (
        eventOffset,
        updateIdDef,
        partyId(stringInterning),
        participantId(stringInterning),
        authorizationEventParser("participant_permission", "participant_authorization_event"),
        recordTime,
        synchronizerId(stringInterning).map(_.toProtoPrimitive),
        traceContext,
      ).mapN(
        RawParticipantAuthorization.apply
      )

    def dynamicSynchronizerParametersEventParser(
        stringInterning: StringInterning
    ): RowDef[RawDynamicSynchronizerParameters] =
      (
        eventOffset,
        eventSequentialId,
        updateIdDef,
        synchronizerId(stringInterning).map(_.toProtoPrimitive),
        recordTime,
        payload,
        traceContext,
      ).mapN(
        RawDynamicSynchronizerParameters.apply
      )

    private def synchronizerOffsetParser(
        offsetColumnName: String,
        stringInterning: StringInterning,
    ): RowDef[SynchronizerOffset] =
      (
        offset(offsetColumnName),
        synchronizerId(stringInterning),
        recordTime,
        publicationTime,
      ).mapN(SynchronizerOffset.apply)

    def completionSynchronizerOffsetParser(
        stringInterning: StringInterning
    ): RowDef[SynchronizerOffset] =
      synchronizerOffsetParser("completion_offset", stringInterning)

    def metaSynchronizerOffsetParser(
        stringInterning: StringInterning
    ): RowDef[SynchronizerOffset] =
      synchronizerOffsetParser("event_offset", stringInterning)

    val payload: RowDef[Array[Byte]] = column("payload", byteArray(_))

    def acsCommitmentEventParser(
        stringInterning: StringInterning
    ): RowDef[RawAcsCommitment] =
      (
        eventOffset,
        eventSequentialId,
        updateIdDef,
        synchronizerId(stringInterning).map(_.toProtoPrimitive),
        recordTime,
        payload,
        traceContext,
      ).mapN(
        RawAcsCommitment.apply
      )

    def deactivatedContractInfoParser(
        stringInterning: StringInterning
    ): RowDef[DeactivatedContractInfo] =
      (
        contractIdDef,
        column("stakeholders", parties(stringInterning)(_).map(_.toSet)),
        reassignmentCounter.map(ReassignmentCounter(_)),
      ).mapN(DeactivatedContractInfo.apply)
  }

  // updates without events (e.g. fetch-only transactions) are stored as first = last + 1,
  // hence there is no event sequential id range
  val EventSequentialIdFirstLast: RowParser[Option[EventSeqIdRange]] =
    long("event_sequential_id_first") ~ long("event_sequential_id_last") map {
      case event_sequential_id_first ~ event_sequential_id_last =>
        Option.when(event_sequential_id_first <= event_sequential_id_last)(
          EventSeqIdRange(
            startInclusive = event_sequential_id_first,
            endInclusive = event_sequential_id_last,
          )
        )
    }

  private def filterWitnesses(
      allQueryingPartiesO: Option[Set[Party]],
      witnesses: Seq[Party],
  ): Set[String] =
    allQueryingPartiesO
      .fold(witnesses)(allQueryingParties =>
        witnesses
          .filter(allQueryingParties)
      )
      .toSet

  def submittersInQueryingParties(
      allQueryingPartiesO: Option[Set[Party]],
      submitters: Option[Seq[Party]],
  ): Boolean = allQueryingPartiesO match {
    case Some(allQueryingParties) =>
      submitters.getOrElse(Seq.empty).exists(allQueryingParties)
    case None => submitters.nonEmpty
  }

  private def filteredCommandId(
      commandId: Option[String],
      submitters: Option[Seq[Party]],
      allQueryingPartiesO: Option[Set[Party]],
  ): Option[String] =
    commandId
      .filter(_ != "")
      .filter(_ => submittersInQueryingParties(allQueryingPartiesO, submitters))

  /** Filter the traffic cost value according to the submitting party: If the value is None, the
    * cost is unknown, so we stick with that If the value is Some(cost) and the querying party is a
    * submitting party, keep the cost Otherwise, set the cost to Some(0L)
    */
  private def filteredTrafficCost(
      trafficCost: Option[Long],
      submitters: Option[Seq[Party]],
      allQueryingPartiesO: Option[Set[Party]],
  ): Option[Long] =
    trafficCost
      .filter(_ => submittersInQueryingParties(allQueryingPartiesO, submitters))

  private class PruningLogger(logger: TracedLogger, markerPrefix: String)(initialMessage: String)(
      implicit traceContext: TraceContext
  ) {
    private val startNanos: Long = System.nanoTime()
    @SuppressWarnings(Array("org.wartremover.warts.Var"))
    private var stepNanos: Long = startNanos
    logger.info(markerPrefix + " " + initialMessage)

    def apply(s: String): Unit = {
      val currentNanos = System.nanoTime()
      val deltaMillis = (currentNanos - stepNanos) / 1_000_000
      stepNanos = currentNanos
      val stepAlert =
        if (deltaMillis > 30_000) " PRUNING_STEP_TAKING_TOO_LONG"
        else ""
      logger.info(markerPrefix + " " + s + s" [delta: $deltaMillis ms]" + stepAlert)
    }

    def deleteWithLogging(
        queryDescription: String
    )(query: SimpleSql[Row])(implicit connection: Connection): Unit = {
      val deletedRows = query.executeUpdate()(connection)
      apply(s"$queryDescription. Deleted $deletedRows rows.")
    }

    def finish(s: String): Unit = {
      val currentNanos = System.nanoTime()
      val deltaMillis = (currentNanos - startNanos) / 1_000_000
      val stepAlert =
        if (deltaMillis > 60_000) " PRUNING_OPERATION_TAKING_TOO_LONG"
        else ""
      apply(s + s" [took overall: $deltaMillis ms]" + stepAlert)
    }
  }
}

abstract class EventStorageBackendTemplate(
    queryStrategy: QueryStrategy,
    ledgerEndCache: LedgerEndCache,
    stringInterning: StringInterning,
    val loggerFactory: NamedLoggerFactory,
) extends EventStorageBackend
    with NamedLogging {
  import EventStorageBackendTemplate.*
  import com.digitalasset.canton.platform.store.backend.Conversions.OffsetToStatement

  override def updatePointwiseQueries: UpdatePointwiseQueries =
    new UpdatePointwiseQueries(ledgerEndCache)

  override def updateStreamingQueries: UpdateStreamingQueries =
    new UpdateStreamingQueries(stringInterning, queryStrategy)

  override def eventReaderQueries: EventReaderQueries =
    new EventReaderQueries(stringInterning)

  override def archiveDeactivations(transactionOffsets: Iterable[Offset])(
      connection: Connection
  ): Map[Offset, Vector[DeactivatedContractInfo]] =
    if (transactionOffsets.isEmpty) Map.empty
    else
      // TODO(#33578) revisit this query when the handling of duplicates / invalid cases is finalized
      SQL"""
       SELECT
         deactivate.event_offset AS event_offset,
         deactivate.contract_id AS contract_id,
         deactivate.stakeholders AS stakeholders,
         activate.reassignment_counter AS reassignment_counter
       FROM lapi_events_deactivate_contract deactivate
       JOIN lapi_events_activate_contract activate
         ON activate.event_sequential_id = deactivate.deactivated_event_sequential_id
       WHERE
         deactivate.event_offset ${queryStrategy.anyOf(transactionOffsets.map(_.unwrap))}"""
        .asVectorOf(
          (
            RowDefs.eventOffset,
            RowDefs.deactivatedContractInfoParser(stringInterning),
          ).tupled.rowParser
        )(connection)
        .groupMap(_._1)(_._2)

  override def pruneEvents(
      previousPruneUpToInclusiveOffset: Option[Offset],
      previousIncompleteReassignmentOffsets: Vector[Offset],
      pruneUpToInclusiveOffset: Offset,
      incompleteReassignmentOffsets: Vector[Offset],
      pruneDbLockMeta: DbLockMeta,
      contractPruningDbLockMeta: DbLockMeta,
  )(implicit connection: Connection, traceContext: TraceContext): Unit = {
    // all of these should execute in a single transaction
    assert(!connection.getAutoCommit)
    // pruning events could be a long-running operation, so we disable the network timeout
    withoutNetworkTimeout {
      /*
      Incomplete assign: we need to retain the next deactivation if any (otherwise it becomes active)
      Incomplete unassign: we need to retain the previous activation (otherwise it cannot be presented)
      Deactivation: we need to prune the related activation (otherwise it becomes active)
      Pruning always happens in pairs, never ever we prune only activation or deactivation under normal circumstances.
      Only exception to this rule is when the deactivation reference was unable to be calculated: then we can prune this orphan deactivation.
      Therefore, regarding activations and deactivations: we prune based on the identified deactivations.
      We prune all witnessed events (cannot be active, cannot be incomplete).
       */

      val pruningFromExclusiveEventSeqId =
        maxEventSequentialId(previousPruneUpToInclusiveOffset)(connection)
      val pruningToInclusiveEventSeqId =
        maxEventSequentialId(Some(pruneUpToInclusiveOffset))(connection)

      lockExclusivelyPruningProcessingTable(pruneDbLockMeta)

      def sizeOfPruningProcessingTable() =
        SQL"SELECT count(*) c FROM lapi_pruning_candidate_deactivated".asSingle(long("c"))
      if (sizeOfPruningProcessingTable() != 0) {
        logger.warn(
          "Pruning processing table is not empty. This table must not be used! The contents of the table will be removed"
        )
        queryStrategy.cleanTable("lapi_pruning_candidate_deactivated")
      }

      val log = new PruningLogger(logger, "EVENT_PRUNING")(
        s"Start pruning Index DB events. Offsets in range ($previousPruneUpToInclusiveOffset, $pruneUpToInclusiveOffset] event sequential IDs in range ($pruningFromExclusiveEventSeqId, $pruningToInclusiveEventSeqId] with ${previousIncompleteReassignmentOffsets.size} incomplete offsets at the beginning and with ${incompleteReassignmentOffsets.size} at the end of the pruning range."
      )

      def loadOffsets(
          offsets: Vector[Offset],
          purpose: String,
      )(jdbcQueryString: String)(setParams: PreparedStatement => Offset => Unit): Unit =
        if (offsets.nonEmpty) {
          Using.resource(
            connection.prepareStatement(jdbcQueryString)
          ) { preparedStatement =>
            val offsetBatches = offsets
              .grouped(MaxBatchSizeOfIncompleteReassignmentOffsetTempTablePopulation)
              .toVector
            logger.debug(
              s"Loading ${offsets.size} offsets in ${offsetBatches.size} batches for $purpose"
            )
            offsetBatches.iterator.zipWithIndex
              .foreach { case (batch, index) =>
                batch.foreach { offset =>
                  setParams(preparedStatement)(offset)
                  preparedStatement.addBatch()
                }
                preparedStatement.executeBatch().discard
                logger.debug(
                  s"Processed offset batch #${index + 1} / ${offsetBatches.size} for $purpose"
                )
              }
            log(
              s"Loaded ${offsets.size} offsets in ${offsetBatches.size} batches for $purpose"
            )
          }
        }

      val currentIncompleteSet = incompleteReassignmentOffsets.toSet
      val completedReassignments =
        previousIncompleteReassignmentOffsets.filterNot(currentIncompleteSet)

      // Please note: the big union + join query is deliberately put in one CTE due to some H2 bug.
      // (possibly the H2 bug is around multiple CTEs targeting the same table)
      loadOffsets(completedReassignments, "populating candidates for completed reassignments")(
        """-- first unfolding an offset to all respective event_sequential_id-s
        |WITH completed_ids AS (
        |  -- completed incomplete unassign: we carry the respective activation as well, both could be pruned now
        |  SELECT
        |    d1.event_sequential_id,
        |    d1.deactivated_event_sequential_id
        |  FROM lapi_events_deactivate_contract d1 WHERE event_offset = ?
        |  UNION ALL
        |  SELECT
        |    d2.event_sequential_id as event_sequential_id,
        |    d2.deactivated_event_sequential_id as deactivated_event_sequential_id
        |  FROM lapi_events_deactivate_contract d2, lapi_events_activate_contract a
        |  WHERE
        |    a.event_offset = ?
        |    -- completed incomplete assign: we only prune if the deactivation is found and is below the fromExclusive
        |    -- because the deactivations above will anyway added to the candidates
        |    AND d2.deactivated_event_sequential_id = a.event_sequential_id
        |    AND d2.event_sequential_id <= ?
        |)
        |INSERT INTO lapi_pruning_candidate_deactivated(deactivate_event_sequential_id, activate_event_sequential_id)
        |SELECT event_sequential_id, deactivated_event_sequential_id
        |FROM completed_ids
        |WHERE NOT EXISTS (
        |  SELECT 1
        |  FROM lapi_pruning_candidate_deactivated d3
        |  WHERE d3.deactivate_event_sequential_id = deactivated_event_sequential_id
        |)""".stripMargin
      ) { preparedStatement => offset =>
        preparedStatement.setLong(1, offset.unwrap)
        preparedStatement.setLong(2, offset.unwrap)
        preparedStatement.setLong(3, pruningFromExclusiveEventSeqId)
      }

      SQL"""
      INSERT INTO lapi_pruning_candidate_deactivated(deactivate_event_sequential_id, activate_event_sequential_id)
      SELECT event_sequential_id, deactivated_event_sequential_id
      FROM lapi_events_deactivate_contract
      WHERE
        event_sequential_id > $pruningFromExclusiveEventSeqId
        AND event_sequential_id <= $pruningToInclusiveEventSeqId
        AND NOT EXISTS (
          SELECT 1
          FROM lapi_pruning_candidate_deactivated d3
          WHERE d3.deactivate_event_sequential_id = event_sequential_id
        )""".execute().discard
      log("Populated candidates for deactivated contracts in the pruned range")

      SQL"${queryStrategy.analyzeTable("lapi_pruning_candidate_deactivated")}".execute().discard
      log("Analyzed lapi_pruning_candidate_deactivated table")

      loadOffsets(
        incompleteReassignmentOffsets,
        "removing candidates related to incomplete reassignments",
      )(
        """-- first unfolding an offset to all respective event_sequential_id-s
        |WITH incomplete_ids AS (
        |  SELECT event_sequential_id FROM lapi_events_activate_contract WHERE event_offset = ?
        |  UNION ALL
        |  SELECT event_sequential_id FROM lapi_events_deactivate_contract WHERE event_offset = ?
        |)
        |DELETE FROM lapi_pruning_candidate_deactivated
        |WHERE EXISTS (
        |  SELECT 1
        |  FROM incomplete_ids
        |  WHERE
        |    -- either respective activation or deactivation is a match, we need to remove both - the whole row
        |    incomplete_ids.event_sequential_id = lapi_pruning_candidate_deactivated.deactivate_event_sequential_id
        |    OR incomplete_ids.event_sequential_id = lapi_pruning_candidate_deactivated.activate_event_sequential_id
        |)""".stripMargin
      ) { preparedStatement => offset =>
        preparedStatement.setLong(1, offset.unwrap)
        preparedStatement.setLong(2, offset.unwrap)
      }

      SQL"${queryStrategy.analyzeTable("lapi_pruning_candidate_deactivated")}".execute().discard
      log(
        s"Analyzed lapi_pruning_candidate_deactivated table, ${sizeOfPruningProcessingTable()} deactivation pairs will be pruned"
      )

      // populating all contract pruning candidates from this pruning iteration
      lockExclusivelyContractPruningProcessingTable(contractPruningDbLockMeta)
      log("Locked table lapi_pruning_contract_candidate")

      SQL"""
          CREATE LOCAL TEMPORARY TABLE IF NOT EXISTS lapi_pruning_contract_candidate_temp_populate
          ON COMMIT DELETE ROWS
          AS SELECT DISTINCT lapi_events_deactivate_contract.internal_contract_id
             FROM lapi_events_deactivate_contract, lapi_pruning_candidate_deactivated
             WHERE lapi_events_deactivate_contract.event_sequential_id = lapi_pruning_candidate_deactivated.deactivate_event_sequential_id
         """.execute().discard
      log(
        "Created temp table lapi_pruning_contract_candidate_temp_populate for pruning contract candidates, and populate from lapi_events_deactivate_contract"
      )
      SQL"""
          INSERT INTO lapi_pruning_contract_candidate_temp_populate
          SELECT DISTINCT internal_contract_id
             FROM lapi_events_various_witnessed
             WHERE
               event_sequential_id <= $pruningToInclusiveEventSeqId
               AND event_sequential_id > $pruningFromExclusiveEventSeqId
         """.execute().discard
      log(
        "Populated pruning contract candidates from lapi_events_various_witnessed to lapi_pruning_contract_candidate_temp_populate"
      )
      log.deleteWithLogging(
        "Removed NULL entries from the lapi_pruning_contract_candidate_temp_populate table"
      )(
        SQL"""
             DELETE FROM lapi_pruning_contract_candidate_temp_populate
             WHERE internal_contract_id is NULL
           """
      )
      queryStrategy.withMergeAndHashJoinsDisabledForPostgres {
        // only if no other activation event defines it above pruning
        // this is an approximation only, not prevents to populate candidates related to activations earlier
        // no need to check deactivations as deactivation defined contract IDs are a subset of activation defined contract IDs
        log.deleteWithLogging(
          "Removed entries from the lapi_pruning_contract_candidate_temp_populate table which were activated after pruning"
        )(
          SQL"""
             DELETE FROM lapi_pruning_contract_candidate_temp_populate
             WHERE EXISTS (
               SELECT 1
               FROM lapi_events_activate_contract
               WHERE lapi_events_activate_contract.event_sequential_id > $pruningToInclusiveEventSeqId
               AND lapi_events_activate_contract.internal_contract_id = lapi_pruning_contract_candidate_temp_populate.internal_contract_id
             )
           """
        )
        log.deleteWithLogging(
          "Removed entries from the lapi_pruning_contract_candidate_temp_populate table which were witnessed after pruning"
        )(
          SQL"""
             DELETE FROM lapi_pruning_contract_candidate_temp_populate
             WHERE EXISTS (
               SELECT 1
               FROM lapi_events_various_witnessed
               WHERE lapi_events_various_witnessed.event_sequential_id > $pruningToInclusiveEventSeqId
               AND lapi_events_various_witnessed.internal_contract_id = lapi_pruning_contract_candidate_temp_populate.internal_contract_id
               AND lapi_events_various_witnessed.internal_contract_id is not NULL
             )
           """
        )
        log.deleteWithLogging(
          "Removed entries from the lapi_pruning_contract_candidate_temp_populate table which are already in lapi_pruning_contract_candidate"
        )(
          SQL"""
             DELETE FROM lapi_pruning_contract_candidate_temp_populate
             WHERE EXISTS (
               SELECT 1
               FROM lapi_pruning_contract_candidate
               WHERE lapi_pruning_contract_candidate.internal_contract_id = lapi_pruning_contract_candidate_temp_populate.internal_contract_id
             )
           """
        )
        SQL"""
             INSERT INTO lapi_pruning_contract_candidate(internal_contract_id)
             SELECT DISTINCT lapi_pruning_contract_candidate_temp_populate.internal_contract_id
             FROM lapi_pruning_contract_candidate_temp_populate
           """.execute().discard
        log(
          "Copied lapi_pruning_contract_candidate_temp_populate to lapi_pruning_contract_candidate"
        )
        SQL"DROP TABLE lapi_pruning_contract_candidate_temp_populate".execute().discard
        log("Dropped temporary table lapi_pruning_contract_candidate_temp_populate")
        SQL"${queryStrategy.analyzeTable("lapi_pruning_contract_candidate")}".execute().discard
        log("Analyzed lapi_pruning_contract_candidate table")

        def pruneByDeactivatedCandidates(candidateColumn: String)(tableName: String): Unit =
          log.deleteWithLogging(s"Pruned $tableName table") {
            SQL"""
            DELETE from #$tableName
            WHERE EXISTS (
              SELECT 1
              FROM lapi_pruning_candidate_deactivated
              WHERE #$tableName.event_sequential_id = lapi_pruning_candidate_deactivated.#$candidateColumn
            )"""
          }

        // prune activate tables
        Seq(
          "lapi_filter_activate_stakeholder",
          "lapi_filter_activate_witness",
          "lapi_filter_achs_stakeholder",
          "lapi_events_activate_contract",
        ).foreach(pruneByDeactivatedCandidates(candidateColumn = "activate_event_sequential_id"))

        // prune deactivate tables
        Seq(
          "lapi_filter_deactivate_stakeholder",
          "lapi_filter_deactivate_witness",
          "lapi_events_deactivate_contract",
        ).foreach(pruneByDeactivatedCandidates(candidateColumn = "deactivate_event_sequential_id"))
      }

      // prune witnessed tables
      def pruneWitnessed(tableName: String): Unit =
        log.deleteWithLogging(s"Pruned $tableName table") {
          SQL"""
          DELETE from #$tableName
          WHERE
            event_sequential_id <= $pruningToInclusiveEventSeqId AND
            event_sequential_id > $pruningFromExclusiveEventSeqId"""
        }
      pruneWitnessed("lapi_filter_various_witness")
      pruneWitnessed("lapi_events_various_witnessed")

      // prune meta table
      log.deleteWithLogging("Pruned lapi_update_meta table") {
        SQL"""
        DELETE FROM lapi_update_meta
        WHERE
          event_offset <= $pruneUpToInclusiveOffset AND
          ${QueryStrategy.offsetIsGreater("event_offset", previousPruneUpToInclusiveOffset)}"""
      }

      // prune acs commitments table
      log.deleteWithLogging("Pruned lapi_events_acs_commitments table") {
        SQL"""
        DELETE FROM lapi_events_acs_commitments
        WHERE
          event_sequential_id <= $pruningToInclusiveEventSeqId AND
          event_sequential_id > $pruningFromExclusiveEventSeqId"""
      }

      queryStrategy.cleanTable("lapi_pruning_candidate_deactivated")
      log("Cleaned table for storing pruning candidates")
      log.finish("Finished pruning of Index DB events.")
    }(connection, noTracingLogger)
  }

  override def vacuumAndReindexPruningTable()(implicit
      connection: Connection,
      traceContext: TraceContext,
  ): Unit = {
    val log = new PruningLogger(logger, "EVENT_PRUNING_TABLE_MAINTENANCE")(
      s"Start vacuuming and reindexing pruning candidate table"
    )
    queryStrategy.vacuumAndReindexTable("lapi_pruning_candidate_deactivated")
    log.finish("Finished vacuuming and reindexing pruning candidate table")
  }

  override def pruneContracts(
      contractPruningBatchSize: PositiveInt,
      contractPruningDbLockMeta: DbLockMeta,
  )(implicit
      connection: Connection,
      traceContext: TraceContext,
  ): (Iterable[Long], Boolean) = {
    // all of these should execute in a single transaction
    assert(!connection.getAutoCommit)
    // pruning events could be a long-running operation, so we disable the network timeout
    withoutNetworkTimeout {
      lockExclusivelyContractPruningProcessingTable(contractPruningDbLockMeta)

      val contractCount =
        SQL"""SELECT count(*) as contract_count from lapi_pruning_contract_candidate"""
          .asSingleOpt(long("contract_count").?)
          .flatten
          .getOrElse(0L)

      def doPrune(): Iterable[Long] = {
        val log = new PruningLogger(logger, "CONTRACT_PRUNING")(
          "Started contract pruning"
        )
        SQL"""
             CREATE LOCAL TEMPORARY TABLE IF NOT EXISTS lapi_pruning_contract_candidate_temp_prune
             ON COMMIT DELETE ROWS
             AS SELECT internal_contract_id
                FROM lapi_pruning_contract_candidate
                ORDER BY internal_contract_id ASC
                ${QueryStrategy.limitClause(Some(contractPruningBatchSize.value))}
           """.execute().discard
        log(
          s"Copied ${contractCount min contractPruningBatchSize.value.toLong} candidates to temporary lapi_pruning_contract_candidate_temp_prune table."
        )

        SQL"${queryStrategy.analyzeTable("lapi_pruning_contract_candidate_temp_prune")}"
          .execute()
          .discard
        log("Analyzed lapi_pruning_contract_candidate_temp_prune")

        log.deleteWithLogging(
          s"Deleted copied candidates from lapi_pruning_contract_candidate table"
        )(
          SQL"""
               DELETE FROM lapi_pruning_contract_candidate
               WHERE EXISTS (
                  SELECT 1
                  FROM lapi_pruning_contract_candidate_temp_prune
                  WHERE lapi_pruning_contract_candidate.internal_contract_id = lapi_pruning_contract_candidate_temp_prune.internal_contract_id
               )
             """
        )

        cleanPruningCandidates()
        log(s"Cleaned candidate contracts (cleaning first without row-locking)")

        try {
          writeLockInternalContractIds(
            cSQL"""IN (
                  SELECT internal_contract_id
                  FROM lapi_pruning_contract_candidate_temp_prune
                )"""
          )(connection)
        } catch {
          case _: CannotAcquireAllRowLocksException =>
            log.finish(
              "Unable to acquire write lock for pruning contract candidates - rolling back transaction."
            )
            throw new PruningContractsBlockedException
        }
        log("Locked candidate contract rows for removal")

        cleanPruningCandidates()
        log(s"Cleaned candidate contracts (cleaning with row-locking)")

        val prunedContractIds =
          SQL"""
              SELECT internal_contract_id
              FROM lapi_pruning_contract_candidate_temp_prune"""
            .asVectorOf(long("internal_contract_id"))
        log(s"Fetched to-be-pruned contract IDs")

        queryStrategy.withMergeAndHashJoinsDisabledForPostgres {
          log.deleteWithLogging(
            s"Pruned ${prunedContractIds.size} contracts from par_contracts table"
          ) {
            SQL"""
                DELETE from par_contracts
                WHERE EXISTS (
                  SELECT 1
                  FROM lapi_pruning_contract_candidate_temp_prune
                  WHERE par_contracts.internal_contract_id = lapi_pruning_contract_candidate_temp_prune.internal_contract_id
                )"""
          }
        }

        SQL"DROP TABLE lapi_pruning_contract_candidate_temp_prune".execute().discard
        log(s"Dropped temporary table lapi_pruning_contract_candidate_temp_prune")

        log.finish(s"Finished pruning of ${prunedContractIds.size} contracts.")
        prunedContractIds
      }

      if (contractCount <= 0) {
        logger.info(s"lapi_pruning_contract_candidate is empty, nothing to prune")
        Nil -> false
      } else if (contractCount > contractPruningBatchSize.value.toLong) {
        logger.info(
          s"lapi_pruning_contract_candidate is holding $contractCount candidates, pruning the maximum, ${contractPruningBatchSize.value} candidates"
        )
        doPrune() -> true
      } else {
        logger.info(
          s"lapi_pruning_contract_candidate is holding $contractCount candidates, pruning all candidates"
        )
        doPrune() -> false
      }
    }(connection, noTracingLogger)
  }

  override def vacuumAndReindexContractPruningTable()(implicit
      connection: Connection,
      traceContext: TraceContext,
  ): Unit = {
    val log = new PruningLogger(logger, "CONTRACT_PRUNING_TABLE_MAINTENANCE")(
      "Start vacuuming and reindexing contract pruning candidate table"
    )
    queryStrategy.vacuumAndReindexTable("lapi_pruning_contract_candidate")
    log.finish("Finished vacuuming and reindexing contract pruning candidate table")
  }

  override def cleanPruningCandidates()(implicit
      connection: Connection,
      traceContext: TraceContext,
  ): Unit = {
    // Please note: these queries are deliberately not constraint by the ledger end watermark, as the actively
    // inserted events must be also considered for pruning.
    val log = new PruningLogger(logger, "CLEAN_CONTRACT_CANDIDATES")(
      s"Start removing pruning contract candidates"
    )
    queryStrategy.withMergeAndHashJoinsDisabledForPostgres {
      val removedActivate = SQL"""
      DELETE FROM lapi_pruning_contract_candidate_temp_prune
      WHERE
        EXISTS (
          SELECT 1
          FROM lapi_events_activate_contract
          WHERE
            lapi_events_activate_contract.internal_contract_id = lapi_pruning_contract_candidate_temp_prune.internal_contract_id
        )""".executeUpdate()
      // Please note: deactivations do not need to be considered separately as those are not defining any further contracts
      log(
        s"Removed $removedActivate contract pruning candidates used by activate/deactivate events"
      )
      val removedWitnessed = SQL"""
      DELETE FROM lapi_pruning_contract_candidate_temp_prune
      WHERE
        EXISTS (
          SELECT 1
          FROM lapi_events_various_witnessed
          WHERE
            lapi_events_various_witnessed.internal_contract_id = lapi_pruning_contract_candidate_temp_prune.internal_contract_id
        )""".executeUpdate()
      log(s"Removed $removedWitnessed contract pruning candidates used by witnessed events")
    }
    SQL"${queryStrategy.analyzeTable("lapi_pruning_contract_candidate_temp_prune")}"
      .execute()
      .discard
    log("Analyzed lapi_pruning_contract_candidate_temp_prune table")
    log.finish("Finished removing pruning contract candidates")
  }

  override def addContractPruningCandidatesAfter(
      eventSeqIdExclusive: Long,
      contractPruningDbLockMeta: DbLockMeta,
  )(implicit
      connection: Connection,
      traceContext: TraceContext,
  ): Unit = {
    val log = new PruningLogger(logger, "POPULATE_CONTRACT_CANDIDATES_AT_INIT")(
      s"Populate contract candidates after id:$eventSeqIdExclusive"
    )
    SQL"""
        CREATE LOCAL TEMPORARY TABLE IF NOT EXISTS lapi_pruning_contract_candidate_temp_init
        ON COMMIT DELETE ROWS
        AS SELECT DISTINCT internal_contract_id
           FROM lapi_events_activate_contract
           WHERE event_sequential_id > $eventSeqIdExclusive
       """.execute().discard
    log(
      "Created temp table lapi_pruning_contract_candidate_temp_init for pruning contract candidates, and populated from lapi_events_activate_contract"
    )
    SQL"""
        INSERT INTO lapi_pruning_contract_candidate_temp_init
        SELECT DISTINCT internal_contract_id
           FROM lapi_events_various_witnessed
           WHERE event_sequential_id > $eventSeqIdExclusive
       """.execute().discard
    log(
      "Populated pruning contract candidates from lapi_events_various_witnessed to lapi_pruning_contract_candidate_temp_init"
    )
    log.deleteWithLogging(
      "Removed NULL entries from the lapi_pruning_contract_candidate_temp_init table"
    )(
      SQL"""
           DELETE FROM lapi_pruning_contract_candidate_temp_init
           WHERE internal_contract_id is NULL
         """
    )
    val nonEmpty =
      SQL"SELECT 1 as one FROM lapi_pruning_contract_candidate_temp_init ${QueryStrategy
          .limitClause(Some(1))}"
        .asVectorOf(long("one"))
        .nonEmpty
    if (nonEmpty) {
      lockExclusivelyContractPruningProcessingTable(contractPruningDbLockMeta)
      log("Locked lapi_pruning_contract_candidate table")
      log.deleteWithLogging(
        "Removed entries from the lapi_pruning_contract_candidate_temp_init table which are already in lapi_pruning_contract_candidate"
      )(
        SQL"""
             DELETE FROM lapi_pruning_contract_candidate_temp_init
             WHERE EXISTS (
               SELECT 1
               FROM lapi_pruning_contract_candidate
               WHERE lapi_pruning_contract_candidate.internal_contract_id = lapi_pruning_contract_candidate_temp_init.internal_contract_id
             )
           """
      )
      val added = SQL"""
        INSERT INTO lapi_pruning_contract_candidate(internal_contract_id)
        SELECT DISTINCT internal_contract_id FROM lapi_pruning_contract_candidate_temp_init
      """.executeUpdate()
      log(
        s"Added $added contract pruning candidates"
      )
      SQL"${queryStrategy.analyzeTable("lapi_pruning_contract_candidate")}".execute().discard
      log("Analyzed lapi_pruning_contract_candidate table")
    } else {
      log(
        s"No contract pruning candidates found after event sequential ID: $eventSeqIdExclusive."
      )
    }
    SQL"DROP TABLE lapi_pruning_contract_candidate_temp_init".execute().discard
    log("Dropped temporary table lapi_pruning_contract_candidate_temp_init")
    log.finish(s"Finished to populate contract candidates after id:$eventSeqIdExclusive")
  }

  override def maxEventSequentialId(
      untilInclusiveOffset: Option[Offset]
  )(connection: Connection): Long = {
    val ledgerEnd = ledgerEndCache()
    SQL"""
     SELECT
        event_sequential_id_first
     FROM
        lapi_update_meta
     WHERE
        ${QueryStrategy.offsetIsGreater("event_offset", untilInclusiveOffset)}
        AND ${QueryStrategy.offsetIsLessOrEqual("event_offset", ledgerEnd.map(_.lastOffset))}
     ORDER BY
        event_offset
     ${QueryStrategy.limitClause(Some(1))}
   """.as(get[Long](1).singleOpt)(connection)
      .getOrElse(
        // after the offset there is no meta, so no tx,
        // therefore the next (minimum) event sequential id will be
        // the first event sequential id after the ledger end
        ledgerEnd.map(_.lastEventSeqId).getOrElse(0L) + 1
      ) - 1
  }

  override def eventSequentialIdRange(offsetRange: OffsetRange)(
      connection: Connection
  ): Option[EventSeqIdRange] =
    // cap the upper bound to the ledger end so that events beyond it are never considered; when
    // there is no ledger end there are no events at all, hence an empty range
    ledgerEndCache().map(_.lastOffset).flatMap { ledgerEndOffset =>
      // a range starting after the ledger end has no visible events
      if (ledgerEndOffset < offsetRange.startInclusive) None
      else {
        val endInclusive =
          if (ledgerEndOffset < offsetRange.endInclusive) ledgerEndOffset
          else offsetRange.endInclusive
        val cappedOffsetRange = offsetRange.copy(endInclusive = endInclusive)
        SQL"""
          SELECT
            (
              SELECT event_sequential_id_first
              FROM lapi_update_meta
              WHERE
                ${QueryStrategy.offsetIsBetween("event_offset", cappedOffsetRange)}
              ORDER BY event_offset ASC
              ${QueryStrategy.limitClause(Some(1))}
            ) start_inclusive_event_sequential_id,
            (
              SELECT event_sequential_id_last
              FROM lapi_update_meta
              WHERE
                ${QueryStrategy.offsetIsBetween("event_offset", cappedOffsetRange)}
              ORDER BY event_offset DESC
              ${QueryStrategy.limitClause(Some(1))}
            ) end_inclusive_event_sequential_id
        """.as(
          (long("start_inclusive_event_sequential_id").? ~
            long("end_inclusive_event_sequential_id").?).map {
            // updates without events (e.g. fetch-only transactions) are stored
            // as first = last + 1
            case Some(start) ~ Some(end) if start <= end =>
              Some(EventSeqIdRange(startInclusive = start, endInclusive = end))
            case _ => None
          }.single
        )(connection)
      }
    }

  override def activeContractBatch(
      eventSequentialIds: Iterable[Long],
      allFilterParties: Option[Set[Party]],
  )(connection: Connection): Vector[RawThinActiveContract] =
    RowDefs
      .rawThinActiveContractParser(stringInterning, allFilterParties)
      .queryMultipleRows(columns =>
        SQL"""
        SELECT $columns
        FROM lapi_events_activate_contract
        WHERE
          event_sequential_id ${queryStrategy.anyOf(eventSequentialIds)}
        ORDER BY event_sequential_id -- deliver in index order
        """
          .withFetchSize(Some(eventSequentialIds.size))
      )(connection)

  override def lookupActivationSequentialIdByOffset(
      offsets: Iterable[Long]
  )(connection: Connection): Vector[Long] =
    SQL"""
        SELECT event_sequential_id
        FROM lapi_events_activate_contract
        WHERE
          event_offset ${queryStrategy.anyOf(offsets)}
        ORDER BY event_sequential_id -- deliver in index order
        """
      .asVectorOf(long("event_sequential_id"))(connection)

  override def lookupDeactivationSequentialIdByOffset(
      offsets: Iterable[Long]
  )(connection: Connection): Vector[Long] =
    SQL"""
        SELECT event_sequential_id
        FROM lapi_events_deactivate_contract
        WHERE
          event_offset ${queryStrategy.anyOf(offsets)}
        ORDER BY event_sequential_id -- deliver in index order
        """
      .asVectorOf(long("event_sequential_id"))(connection)

  override def addActivationsToAchs(
      params: AchsAddActivationsParams
  )(connection: Connection): Unit =
    queryStrategy.withMergeAndHashJoinsDisabledForPostgres {
      SQL"""
        INSERT INTO lapi_filter_achs_stakeholder
        SELECT *
        FROM lapi_filter_activate_stakeholder filters
        WHERE
          filters.event_sequential_id >= ${params.range.startInclusive}
          AND filters.event_sequential_id <= ${params.range.endInclusive}
          AND NOT EXISTS (
            SELECT 1
            FROM lapi_events_deactivate_contract deactivate_evs
            WHERE
              filters.event_sequential_id = deactivate_evs.deactivated_event_sequential_id
              AND deactivate_evs.event_sequential_id <= ${params.activeAt}
          )
      """.execute()(connection).discard
    }(connection)

  override def removeDeactivatedFromAchs(
      range: EventSeqIdRange
  )(connection: Connection): Unit =
    queryStrategy.withMergeAndHashJoinsDisabledForPostgres {
      SQL"""
        DELETE FROM lapi_filter_achs_stakeholder
        WHERE EXISTS (
          SELECT 1
          FROM lapi_events_deactivate_contract deactivate_evs
          WHERE
            lapi_filter_achs_stakeholder.event_sequential_id = deactivate_evs.deactivated_event_sequential_id
            AND deactivate_evs.event_sequential_id <= ${range.endInclusive}
            AND deactivate_evs.event_sequential_id >= ${range.startInclusive}
        )
      """.execute()(connection).discard
    }(connection)

  override def deletePartiallyIngestedAchsData(fromExclusiveEventSeqId: Long)(
      connection: Connection
  ): Unit =
    SQL"""
      DELETE FROM lapi_filter_achs_stakeholder
      WHERE lapi_filter_achs_stakeholder.event_sequential_id > $fromExclusiveEventSeqId
    """.execute()(connection).discard

  override def firstSynchronizerOffsetAfterOrAt(
      synchronizerId: SynchronizerId,
      afterOrAtRecordTimeInclusive: Timestamp,
  )(connection: Connection): Option[SynchronizerOffset] =
    List(
      RowDefs
        .completionSynchronizerOffsetParser(stringInterning)
        .querySingleOptRow(columns => SQL"""
          SELECT $columns
          FROM lapi_command_completions
          WHERE
            synchronizer_id = ${stringInterning.synchronizerId.internalize(synchronizerId)} AND
            record_time >= ${afterOrAtRecordTimeInclusive.micros}
          ORDER BY synchronizer_id ASC, record_time ASC, completion_offset ASC
          ${QueryStrategy.limitClause(Some(1))}
          """)(connection),
      RowDefs
        .metaSynchronizerOffsetParser(stringInterning)
        .querySingleOptRow(columns => SQL"""
          SELECT $columns
          FROM lapi_update_meta
          WHERE
            synchronizer_id = ${stringInterning.synchronizerId.internalize(synchronizerId)} AND
            record_time >= ${afterOrAtRecordTimeInclusive.micros}
          ORDER BY synchronizer_id ASC, record_time ASC, event_offset ASC
          ${QueryStrategy.limitClause(Some(1))}
          """)(connection),
    ).flatten
      .minByOption(_.recordTime)
      .filter(synchronizerOffset =>
        Option(synchronizerOffset.offset) <= ledgerEndCache().map(_.lastOffset)
      ) // if the first is after LedgerEnd, then we have none

  override def lastSynchronizerOffsetBeforeOrAt(
      synchronizerIdO: Option[SynchronizerId],
      beforeOrAtOffsetInclusive: Offset,
  )(connection: Connection): Option[SynchronizerOffset] = {
    val ledgerEndOffset = ledgerEndCache().map(_.lastOffset)
    val safeBeforeOrAtOffset =
      if (Option(beforeOrAtOffsetInclusive) > ledgerEndOffset) ledgerEndOffset
      else Some(beforeOrAtOffsetInclusive)
    val (synchronizerIdFilter, synchronizerIdOrdering) = synchronizerIdO match {
      case Some(synchronizerId) =>
        (
          cSQL"synchronizer_id = ${stringInterning.synchronizerId.internalize(synchronizerId)} AND",
          cSQL"synchronizer_id,",
        )

      case None =>
        (
          cSQL"",
          cSQL"",
        )
    }
    List(
      RowDefs
        .completionSynchronizerOffsetParser(stringInterning)
        .querySingleOptRow(columns => SQL"""
          SELECT $columns
          FROM lapi_command_completions
          WHERE
            $synchronizerIdFilter
            ${QueryStrategy.offsetIsLessOrEqual("completion_offset", safeBeforeOrAtOffset)}
          ORDER BY $synchronizerIdOrdering completion_offset DESC
          ${QueryStrategy.limitClause(Some(1))}
          """)(connection),
      RowDefs
        .metaSynchronizerOffsetParser(stringInterning)
        .querySingleOptRow(columns => SQL"""
          SELECT $columns
          FROM lapi_update_meta
          WHERE
            $synchronizerIdFilter
            ${QueryStrategy.offsetIsLessOrEqual("event_offset", safeBeforeOrAtOffset)}
          ORDER BY $synchronizerIdOrdering event_offset DESC
          ${QueryStrategy.limitClause(Some(1))}
          """)(connection),
    ).flatten.maxByOption(_.offset)
  }

  // Note: Added for offline party replication as CN is using it.
  override def lastSynchronizerOffsetBeforeOrAtRecordTime(
      synchronizerId: SynchronizerId,
      beforeOrAtRecordTimeInclusive: Timestamp,
      beforeOrAtLedgerEndOffsetInclusive: Offset,
  )(connection: Connection)(implicit traceContext: TraceContext): Option[SynchronizerOffset] = {
    logger.debug(
      s"Querying lastSynchronizerOffset: beforeOrAtRecordTime=$beforeOrAtRecordTimeInclusive, ledgerEndOffset=$beforeOrAtLedgerEndOffsetInclusive, synchronizerId=$synchronizerId"
    )

    val completionQueryResult =
      RowDefs
        .completionSynchronizerOffsetParser(stringInterning)
        .querySingleOptRow(columns =>
          SQL"""
        SELECT $columns
        FROM lapi_command_completions
        WHERE
          synchronizer_id = ${stringInterning.synchronizerId.internalize(synchronizerId)} AND
          record_time <= ${beforeOrAtRecordTimeInclusive.micros} AND
          ${QueryStrategy
              .offsetIsLessOrEqual("completion_offset", Some(beforeOrAtLedgerEndOffsetInclusive))}
        ORDER BY synchronizer_id DESC, record_time DESC, completion_offset DESC
        ${QueryStrategy.limitClause(Some(1))}
        """
        )(connection)

    logger.debug(s"lapi_command_completions query result: $completionQueryResult")

    val metaQueryResult =
      RowDefs
        .metaSynchronizerOffsetParser(stringInterning)
        .querySingleOptRow(columns =>
          SQL"""
        SELECT $columns
        FROM lapi_update_meta
        WHERE
          synchronizer_id = ${stringInterning.synchronizerId.internalize(synchronizerId)} AND
          record_time <= ${beforeOrAtRecordTimeInclusive.micros} AND
          ${QueryStrategy
              .offsetIsLessOrEqual("event_offset", Some(beforeOrAtLedgerEndOffsetInclusive))}
        ORDER BY synchronizer_id DESC, record_time DESC, event_offset DESC
        ${QueryStrategy.limitClause(Some(1))}
        """
        )(connection)

    logger.debug(s"lapi_update_meta query result: $metaQueryResult")

    List(completionQueryResult, metaQueryResult).flatten.maxByOption(_.offset)

  }

  override def lastSynchronizerOffsetBeforeOrFirstAtRecordTime(
      synchronizerId: SynchronizerId,
      beforeOrAtRecordTime: Timestamp,
  )(connection: Connection): Option[Offset] =
    ledgerEndCache().flatMap { ledgerEnd =>
      val internalizedSynchronizerId = stringInterning.synchronizerId.internalize(synchronizerId)
      val recordTimeMicros = beforeOrAtRecordTime.micros
      val completionOffsetIsLessOrEqualLedgerEnd: CompositeSql =
        QueryStrategy.offsetIsLessOrEqual("completion_offset", Some(ledgerEnd.lastOffset))
      val metaOffsetIsLessOrEqualLedgerEnd: CompositeSql =
        QueryStrategy.offsetIsLessOrEqual("event_offset", Some(ledgerEnd.lastOffset))
      (
        CommonRowDefs.offset("exact_record_time_offset").?,
        CommonRowDefs.offset("before_record_time_offset").?,
      ).mapN {
        case (None, beforeO) => beforeO
        case (Some(exact), Some(_)) => Some(exact)
        // the first offset found is exact: because of pruning there could be more with the same record time, so we map this to not-found
        case (Some(_), None) => None
      }.querySingleRow(_ => SQL""" SELECT
          (
            (
                SELECT event_offset as result
                FROM lapi_update_meta
                WHERE
                  synchronizer_id = $internalizedSynchronizerId
                  AND record_time = $recordTimeMicros
                  AND $metaOffsetIsLessOrEqualLedgerEnd
                ORDER by event_offset ASC
                LIMIT 1
            ) UNION ALL (
                SELECT completion_offset as result
                FROM lapi_command_completions
                WHERE
                  synchronizer_id = $internalizedSynchronizerId
                  AND record_time = $recordTimeMicros
                  AND $completionOffsetIsLessOrEqualLedgerEnd
                ORDER by completion_offset ASC
                LIMIT 1
            ) ORDER BY result ASC LIMIT 1
          ) as exact_record_time_offset,
          (
            (
                SELECT event_offset as result
                FROM lapi_update_meta
                WHERE
                  synchronizer_id = $internalizedSynchronizerId
                  AND record_time < $recordTimeMicros
                  AND $metaOffsetIsLessOrEqualLedgerEnd
                ORDER by record_time DESC, event_offset DESC
                LIMIT 1
            ) UNION ALL (
                SELECT completion_offset as result
                FROM lapi_command_completions
                WHERE
                  synchronizer_id = $internalizedSynchronizerId
                  AND record_time < $recordTimeMicros
                  AND $completionOffsetIsLessOrEqualLedgerEnd
                ORDER by record_time DESC, completion_offset DESC
                LIMIT 1
            ) ORDER BY result DESC LIMIT 1
          ) as before_record_time_offset""")(connection)
    }

  def lastRecordTimeBeforeOrAtSynchronizerOffset(
      synchronizerId: SynchronizerId,
      beforeOrAtOffsetInclusive: Offset,
  )(connection: Connection): Option[CantonTimestamp] = {
    val ledgerEndOffset = ledgerEndCache().map(_.lastOffset)
    val safeBeforeOrAtOffset =
      if (Option(beforeOrAtOffsetInclusive) > ledgerEndOffset) ledgerEndOffset
      else Some(beforeOrAtOffsetInclusive)
    val synchronizerIdFilter =
      cSQL"synchronizer_id = ${stringInterning.synchronizerId.internalize(synchronizerId)} AND"
    val synchronizerIdOrdering = cSQL"synchronizer_id,"
    val completionQueryResult = RowDefs
      .completionSynchronizerOffsetParser(stringInterning)
      .querySingleOptRow(columns => SQL"""
          SELECT $columns
          FROM lapi_command_completions
          WHERE
            $synchronizerIdFilter
            ${QueryStrategy.offsetIsLessOrEqual("completion_offset", safeBeforeOrAtOffset)}
          ORDER BY $synchronizerIdOrdering completion_offset DESC, record_time DESC
          ${QueryStrategy.limitClause(Some(1))}
          """)(connection)
    val metaQueryResult = RowDefs
      .metaSynchronizerOffsetParser(stringInterning)
      .querySingleOptRow(columns => SQL"""
          SELECT $columns
          FROM lapi_update_meta
          WHERE
            $synchronizerIdFilter
            ${QueryStrategy.offsetIsLessOrEqual("event_offset", safeBeforeOrAtOffset)}
          ORDER BY $synchronizerIdOrdering event_offset DESC, record_time DESC
          ${QueryStrategy.limitClause(Some(1))}
          """)(connection)
    List(
      completionQueryResult,
      metaQueryResult,
    ).flatten
      .maxByOption(_.recordTime)
      .map(_.recordTime)
      .map(CantonTimestamp(_))
  }

  override def synchronizerOffset(offset: Offset)(
      connection: Connection
  ): Option[SynchronizerOffset] =
    List(
      RowDefs
        .completionSynchronizerOffsetParser(stringInterning)
        .querySingleOptRow(columns => SQL"""
          SELECT $columns
          FROM lapi_command_completions
          WHERE
            completion_offset = $offset
          """)(connection),
      RowDefs
        .metaSynchronizerOffsetParser(stringInterning)
        .querySingleOptRow(columns => SQL"""
          SELECT $columns
          FROM lapi_update_meta
          WHERE
            event_offset = $offset
          """)(connection),
    ).flatten.headOption // if both present they should be the same
      .filter(synchronizerOffset =>
        Option(synchronizerOffset.offset) <= ledgerEndCache().map(_.lastOffset)
      ) // only offset allow before or at ledger end

  override def firstSynchronizerOffsetAfterOrAtPublicationTime(
      afterOrAtPublicationTimeInclusive: Timestamp
  )(connection: Connection): Option[SynchronizerOffset] =
    List(
      RowDefs
        .completionSynchronizerOffsetParser(stringInterning)
        .querySingleOptRow(columns => SQL"""
          SELECT $columns
          FROM lapi_command_completions
          WHERE
            publication_time >= ${afterOrAtPublicationTimeInclusive.micros}
          ORDER BY publication_time ASC, completion_offset ASC
          ${QueryStrategy.limitClause(Some(1))}
          """)(connection),
      RowDefs
        .metaSynchronizerOffsetParser(stringInterning)
        .querySingleOptRow(columns => SQL"""
          SELECT $columns
          FROM lapi_update_meta
          WHERE
            publication_time >= ${afterOrAtPublicationTimeInclusive.micros}
          ORDER BY publication_time ASC, event_offset ASC
          ${QueryStrategy.limitClause(Some(1))}
          """)(connection),
    ).flatten
      .minByOption(_.offset)
      .filter(synchronizerOffset =>
        Option(synchronizerOffset.offset) <= ledgerEndCache().map(_.lastOffset)
      ) // if first offset is beyond the ledger-end then we have no such

  override def lastSynchronizerOffsetBeforeOrAtPublicationTime(
      beforeOrAtPublicationTimeInclusive: Timestamp
  )(connection: Connection): Option[SynchronizerOffset] = {
    val ledgerEndPublicationTime =
      ledgerEndCache().map(_.lastPublicationTime).getOrElse(CantonTimestamp.MinValue).underlying
    val safePublicationTime =
      if (beforeOrAtPublicationTimeInclusive > ledgerEndPublicationTime)
        ledgerEndPublicationTime
      else
        beforeOrAtPublicationTimeInclusive
    List(
      RowDefs
        .completionSynchronizerOffsetParser(stringInterning)
        .querySingleOptRow(columns => SQL"""
          SELECT $columns
          FROM lapi_command_completions
          WHERE
            publication_time <= ${safePublicationTime.micros}
          ORDER BY publication_time DESC, completion_offset DESC
          ${QueryStrategy.limitClause(Some(1))}
          """)(connection),
      RowDefs
        .metaSynchronizerOffsetParser(stringInterning)
        .querySingleOptRow(columns => SQL"""
          SELECT $columns
          FROM lapi_update_meta
          WHERE
            publication_time <= ${safePublicationTime.micros}
          ORDER BY publication_time DESC, event_offset DESC
          ${QueryStrategy.limitClause(Some(1))}
          """)(connection),
    ).flatten.maxByOption(_.offset)
  }

  override def fetchTopologyPartyEventIds(
      party: Option[Party]
  ): IdPageQuery =
    UpdateStreamingQueries.fetchEventIds(
      tableName = "lapi_events_party_to_participant",
      decomposedFilter = DecomposedTemplatePartyFilter(party = party, templateId = None),
      stringInterning = stringInterning,
      hasFirstPerSequentialId = false,
    )

  override def topologyPartyEventBatch(
      eventSequentialIds: SequentialIdBatch
  )(connection: Connection): Vector[EventStorageBackend.RawParticipantAuthorization] = {
    val query = (columns: CompositeSql) =>
      SQL"""
          SELECT $columns
          FROM lapi_events_party_to_participant e
          WHERE ${queryStrategy.inBatch("e.event_sequential_id", eventSequentialIds)}
          ORDER BY e.event_sequential_id -- deliver in index order
          """
        .withFetchSize(Some(fetchSize(eventSequentialIds)))
    RowDefs.partyToParticipantEventParser(stringInterning).queryMultipleRows(query)(connection)
  }
  override def fetchDynamicSynchronizerParametersEventIds: IdPageQuery =
    UpdateStreamingQueries.fetchEventIds(
      tableName = "lapi_events_generic_topology_events",
      decomposedFilter = DecomposedTemplatePartyFilter(party = None, templateId = None),
      stringInterning = stringInterning,
      hasFirstPerSequentialId = false,
    )

  override def dynamicSynchronizerParametersBatch(
      eventSequentialIds: SequentialIdBatch
  )(connection: Connection): Vector[EventStorageBackend.RawDynamicSynchronizerParameters] = {
    val query = (columns: CompositeSql) =>
      SQL"""
          SELECT $columns
          FROM lapi_events_generic_topology_events e
          WHERE ${queryStrategy.inBatch("e.event_sequential_id", eventSequentialIds)}
          ORDER BY e.event_sequential_id
          """
        .withFetchSize(Some(fetchSize(eventSequentialIds)))
    RowDefs
      .dynamicSynchronizerParametersEventParser(stringInterning)
      .queryMultipleRows(query)(connection)
  }

  override def topologyEventOffsetPublishedOnRecordTime(
      synchronizerId: SynchronizerId,
      recordTime: CantonTimestamp,
  )(connection: Connection): Option[Offset] =
    stringInterning.synchronizerId
      .tryInternalize(synchronizerId)
      .flatMap { synchronizerInternedId =>
        def topologyOffset(tableName: String): Option[Offset] =
          RowDefs.eventOffset
            .querySingleOptRow(columns => SQL"""
              SELECT $columns
              FROM #$tableName
              WHERE record_time = ${recordTime.toMicros}
                    AND synchronizer_id = $synchronizerInternedId
              ORDER BY synchronizer_id ASC, record_time ASC
              ${QueryStrategy.limitClause(Some(1))}
              """)(connection)
            .filter(offset => Option(offset) <= ledgerEndCache().map(_.lastOffset))

        topologyOffset("lapi_events_party_to_participant")
          .orElse(topologyOffset("lapi_events_generic_topology_events"))
      }

  override def fetchAcsCommitmentIds(synchronizerId: SynchronizerId): IdPageQuery =
    UpdateStreamingQueries.fetchAcsCommitmentIds(
      synchronizerId = synchronizerId,
      stringInterning = stringInterning,
    )

  override def fetchAcsCommitments(
      eventSequentialIds: SequentialIdBatch,
      synchronizerId: SynchronizerId,
      descendingOrder: Boolean,
  )(connection: Connection): Vector[EventStorageBackend.RawAcsCommitment] =
    stringInterning.synchronizerId
      .tryInternalize(synchronizerId)
      .fold(Vector.empty[EventStorageBackend.RawAcsCommitment]) { synchronizerIdInterned =>
        val ordering = if (descendingOrder) cSQL"DESC" else cSQL"ASC"
        val query = (columns: CompositeSql) =>
          SQL"""
            SELECT $columns
            FROM lapi_events_acs_commitments e
            WHERE ${queryStrategy.inBatch("e.event_sequential_id", eventSequentialIds)}
                  AND e.synchronizer_id = $synchronizerIdInterned
            ORDER BY e.event_sequential_id $ordering
            """
            .withFetchSize(Some(fetchSize(eventSequentialIds)))
        RowDefs.acsCommitmentEventParser(stringInterning).queryMultipleRows(query)(connection)
      }

  private def fetchByEventSequentialIds(
      tableName: String,
      eventSequentialIds: SequentialIdBatch,
  )(columns: CompositeSql): SimpleSql[Row] =
    SQL"""
        SELECT $columns
        FROM #$tableName
        WHERE ${queryStrategy.inBatch("event_sequential_id", eventSequentialIds)}
        ORDER BY event_sequential_id
        """.withFetchSize(Some(fetchSize(eventSequentialIds)))

  override def fetchEventPayloadsAcsDelta(target: EventPayloadSourceForUpdatesAcsDelta)(
      eventSequentialIds: SequentialIdBatch,
      requestingPartiesForTx: Option[Set[Party]],
      requestingPartiesForReassignment: Option[Set[Party]],
  )(connection: Connection): Vector[RawThinAcsDeltaEvent] =
    target match {
      case EventPayloadSourceForUpdatesAcsDelta.Activate =>
        RowDefs.eventTypeAndCategory
          .branch(
            (PersistentEventType.Create, None) -> RowDefs.rawThinCreatedEventParser(
              stringInterning = stringInterning,
              allQueryingPartiesO = requestingPartiesForTx,
              witnessIsAcsDelta = true,
              eventIsAcsDeltaForParticipant = true,
            ),
            (PersistentEventType.Assign, None) -> RowDefs.rawThinAssignEventParser(
              stringInterning = stringInterning,
              allQueryingPartiesO = requestingPartiesForReassignment,
            ),
            (PersistentEventType.Add, Some(AcsImportTxStyle)) -> RowDefs.rawThinAddEventParser(
              stringInterning = stringInterning,
              allQueryingPartiesO = requestingPartiesForTx,
            ),
            (PersistentEventType.Add, Some(AcsImport)) -> RowDefs.rawThinAddEventParser(
              stringInterning = stringInterning,
              allQueryingPartiesO = requestingPartiesForReassignment,
            ),
            (PersistentEventType.Add, Some(OnlinePartyReplication)) -> RowDefs
              .rawThinAddEventParser(
                stringInterning = stringInterning,
                allQueryingPartiesO = requestingPartiesForReassignment,
              ),
          )
          .queryMultipleRows(
            fetchByEventSequentialIds(
              tableName = "lapi_events_activate_contract",
              eventSequentialIds = eventSequentialIds,
            )
          )(connection)
      case EventPayloadSourceForUpdatesAcsDelta.Deactivate =>
        RowDefs.eventTypeAndCategory
          .branch(
            (PersistentEventType.ConsumingExercise, None) -> RowDefs.rawArchivedEventParser(
              stringInterning = stringInterning,
              allQueryingPartiesO = requestingPartiesForTx,
              acsDeltaForParticipant = true,
            ),
            (PersistentEventType.Unassign, None) -> RowDefs.rawUnassignEventParser(
              stringInterning = stringInterning,
              allQueryingPartiesO = requestingPartiesForReassignment,
            ),
            (PersistentEventType.Remove, Some(PurgeTxStyle)) -> RowDefs.rawRemoveEventParser(
              stringInterning = stringInterning,
              allQueryingPartiesO = requestingPartiesForTx,
            ),
            (PersistentEventType.Remove, Some(Purge)) -> RowDefs.rawRemoveEventParser(
              stringInterning = stringInterning,
              allQueryingPartiesO = requestingPartiesForReassignment,
            ),
            (PersistentEventType.Remove, Some(OnlinePartyReplication)) -> RowDefs
              .rawRemoveEventParser(
                stringInterning = stringInterning,
                allQueryingPartiesO = requestingPartiesForReassignment,
              ),
          )
          .queryMultipleRows(
            fetchByEventSequentialIds(
              tableName = "lapi_events_deactivate_contract",
              eventSequentialIds = eventSequentialIds,
            )
          )(connection)
    }

  override def fetchEventPayloadsLedgerEffects(target: EventPayloadSourceForUpdatesLedgerEffects)(
      eventSequentialIds: SequentialIdBatch,
      requestingPartiesForTx: Option[Set[Party]],
      requestingPartiesForReassignment: Option[Set[Party]],
  )(connection: Connection): Vector[RawThinLedgerEffectsEvent] =
    target match {
      case EventPayloadSourceForUpdatesLedgerEffects.Activate =>
        RowDefs.eventTypeAndCategory
          .branch(
            (PersistentEventType.Create, None) -> RowDefs.rawThinCreatedEventParser(
              stringInterning = stringInterning,
              allQueryingPartiesO = requestingPartiesForTx,
              witnessIsAcsDelta = false,
              eventIsAcsDeltaForParticipant = true,
            ),
            (PersistentEventType.Assign, None) -> RowDefs.rawThinAssignEventParser(
              stringInterning = stringInterning,
              allQueryingPartiesO = requestingPartiesForReassignment,
            ),
            (PersistentEventType.Add, Some(AcsImportTxStyle)) -> RowDefs.rawThinAddEventParser(
              stringInterning = stringInterning,
              allQueryingPartiesO = requestingPartiesForTx,
            ),
            (PersistentEventType.Add, Some(AcsImport)) -> RowDefs.rawThinAddEventParser(
              stringInterning = stringInterning,
              allQueryingPartiesO = requestingPartiesForReassignment,
            ),
            (PersistentEventType.Add, Some(OnlinePartyReplication)) -> RowDefs
              .rawThinAddEventParser(
                stringInterning = stringInterning,
                allQueryingPartiesO = requestingPartiesForReassignment,
              ),
          )
          .queryMultipleRows(
            fetchByEventSequentialIds(
              tableName = "lapi_events_activate_contract",
              eventSequentialIds = eventSequentialIds,
            )
          )(connection)
      case EventPayloadSourceForUpdatesLedgerEffects.Deactivate =>
        RowDefs.eventTypeAndCategory
          .branch(
            (PersistentEventType.ConsumingExercise, None) -> RowDefs.rawExercisedEventParser(
              stringInterning = stringInterning,
              allQueryingPartiesO = requestingPartiesForTx,
              eventIsAcsDeltaForParticipant = true,
            ),
            (PersistentEventType.Unassign, None) -> RowDefs.rawUnassignEventParser(
              stringInterning = stringInterning,
              allQueryingPartiesO = requestingPartiesForReassignment,
            ),
            (PersistentEventType.Remove, Some(PurgeTxStyle)) -> RowDefs.rawRemoveEventParser(
              stringInterning = stringInterning,
              allQueryingPartiesO = requestingPartiesForTx,
            ),
            (PersistentEventType.Remove, Some(Purge)) -> RowDefs.rawRemoveEventParser(
              stringInterning = stringInterning,
              allQueryingPartiesO = requestingPartiesForReassignment,
            ),
            (PersistentEventType.Remove, Some(OnlinePartyReplication)) -> RowDefs
              .rawRemoveEventParser(
                stringInterning = stringInterning,
                allQueryingPartiesO = requestingPartiesForReassignment,
              ),
          )
          .queryMultipleRows(
            fetchByEventSequentialIds(
              tableName = "lapi_events_deactivate_contract",
              eventSequentialIds = eventSequentialIds,
            )
          )(connection)
      case EventPayloadSourceForUpdatesLedgerEffects.VariousWitnessed =>
        RowDefs.eventType
          .branch(
            PersistentEventType.WitnessedCreate -> RowDefs.rawThinCreatedEventParser(
              stringInterning = stringInterning,
              allQueryingPartiesO = requestingPartiesForTx,
              witnessIsAcsDelta = false,
              eventIsAcsDeltaForParticipant = false,
            ),
            PersistentEventType.WitnessedConsumingExercise -> RowDefs.rawExercisedEventParser(
              stringInterning = stringInterning,
              allQueryingPartiesO = requestingPartiesForTx,
              eventIsAcsDeltaForParticipant = false,
            ),
            PersistentEventType.NonConsumingExercise -> RowDefs.rawExercisedEventParser(
              stringInterning = stringInterning,
              allQueryingPartiesO = requestingPartiesForTx,
              eventIsAcsDeltaForParticipant = false,
            ),
          )
          .queryMultipleRows(
            fetchByEventSequentialIds(
              tableName = "lapi_events_various_witnessed",
              eventSequentialIds = eventSequentialIds,
            )
          )(connection)
    }

  private def fetchSize(eventSequentialIds: SequentialIdBatch): Int =
    eventSequentialIds match {
      case SequentialIdBatch.EventSeqIdRange(fromInclusive, toInclusive) =>
        Math.min(toInclusive - fromInclusive + 1, Int.MaxValue).toInt
      case SequentialIdBatch.Ids(ids) => ids.size
    }

}
