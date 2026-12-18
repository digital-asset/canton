// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.store.dao.events

import com.daml.ledger.api.v2.state_service.{
  ActiveContract,
  GetActiveContractsResponse,
  IncompleteAssigned,
  IncompleteUnassigned,
}
import com.daml.metrics.Timed
import com.daml.nameof.NameOf.qualifiedNameOfCurrentFunc
import com.daml.tracing
import com.daml.tracing.{SpanAttribute, Spans}
import com.digitalasset.canton.data.Offset
import com.digitalasset.canton.ledger.api.messages.state.{
  AcsContinuationPointerActiveContracts,
  AcsContinuationPointerIncompleteReassignments,
  AcsContinuationToken,
  AcsRangeInfo,
}
import com.digitalasset.canton.ledger.api.util.PageTokenUtils.Checksum
import com.digitalasset.canton.ledger.api.util.TimestampConversion
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.LoggingContextWithTrace.implicitExtractTraceContext
import com.digitalasset.canton.logging.{LoggingContextWithTrace, NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.metrics.LedgerApiServerMetrics
import com.digitalasset.canton.networking.grpc.CantonGrpcUtil.GrpcErrors.AbortedDueToShutdown
import com.digitalasset.canton.platform.config.{
  ActiveContractsServiceStreamsConfig,
  ActiveContractsServiceStreamsConfigOverrides,
}
import com.digitalasset.canton.platform.store.LedgerApiContractStore
import com.digitalasset.canton.platform.store.ScalaPbStreamingOptimizations.ScalaPbMessageWithPrecomputedSerializedSize
import com.digitalasset.canton.platform.store.backend.EventStorageBackend
import com.digitalasset.canton.platform.store.backend.EventStorageBackend.SequentialIdBatch.{
  EventSeqIdRange,
  Ids,
}
import com.digitalasset.canton.platform.store.backend.EventStorageBackend.{
  FatCreatedEventProperties,
  RawFatActiveContract,
  RawFatAssignEvent,
  RawThinAssignEvent,
  RawUnassignEvent,
}
import com.digitalasset.canton.platform.store.backend.common.EventPayloadSourceForUpdatesAcsDelta
import com.digitalasset.canton.platform.store.cache.AchsStateCache
import com.digitalasset.canton.platform.store.dao.PaginatingAsyncStream.{
  IdFilterPageQuery,
  IdPageBounds,
  PaginationFromTo,
  PaginationInput,
}
import com.digitalasset.canton.platform.store.dao.events.UpdateReader.endSpanOnTermination
import com.digitalasset.canton.platform.store.dao.{
  DbDispatcher,
  EventProjectionProperties,
  PaginatingAsyncStream,
}
import com.digitalasset.canton.platform.store.utils.{
  ConcurrencyLimiter,
  QueueBasedConcurrencyLimiter,
  Telemetry,
}
import com.digitalasset.canton.platform.{
  ContractIdEventFilter,
  EventFilter,
  FatContract,
  TemplatePartyFilter,
}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.ErrorUtil
import com.digitalasset.canton.util.PekkoUtil.syntax.*
import com.digitalasset.daml.lf.data.Ref
import com.digitalasset.daml.lf.data.Ref.FullIdentifier
import io.opentelemetry.api.trace.Tracer
import org.apache.pekko.NotUsed
import org.apache.pekko.stream.scaladsl.Source
import org.apache.pekko.stream.{Attributes, OverflowStrategy}

import java.sql.Connection
import scala.concurrent.{ExecutionContext, Future}
import scala.util.chaining.*

/** Streams ACS events (active contracts) in a two step process consisting of:
  *   1. fetching event sequential ids of the active contracts based on the filtering constraints,
  *   1. fetching the active contracts based on the fetched event sequential ids.
  *
  * Details: An input filtering constraint (consisting of parties and template ids) is converted
  * into decomposed filtering constraints (a constraint with exactly one party and at most one
  * template id). For each decomposed filter, the matching event sequential ids are fetched in
  * parallel and then merged into a strictly increasing sequence. The elements from this sequence
  * are then batched and the batch ids serve as the input to the payload fetching step.
  */
class ACSReader(
    config: ActiveContractsServiceStreamsConfig,
    globalIdQueriesLimiter: ConcurrencyLimiter,
    globalPayloadQueriesLimiter: ConcurrencyLimiter,
    dispatcher: DbDispatcher,
    queryValidRange: QueryValidRange,
    eventStorageBackend: EventStorageBackend,
    lfValueTranslation: LfValueTranslation,
    contractStore: LedgerApiContractStore,
    achsStateCache: AchsStateCache,
    incompleteOffsets: (
        Offset,
        Option[Set[Ref.Party]],
        TraceContext,
    ) => FutureUnlessShutdown[Vector[Offset]],
    metrics: LedgerApiServerMetrics,
    tracer: Tracer,
    val loggerFactory: NamedLoggerFactory,
)(implicit executionContext: ExecutionContext)
    extends NamedLogging {

  private val dbMetrics = metrics.index.db

  private val paginatingAsyncStream = new PaginatingAsyncStream(loggerFactory)

  def streamActiveContracts(
      filter: EventFilter,
      activeAt: (Offset, Long),
      eventProjectionProperties: EventProjectionProperties,
      rangeInfo: AcsRangeInfo,
      configOverrides: Option[ActiveContractsServiceStreamsConfigOverrides],
      includeIncompleteReassignments: Boolean,
  )(implicit
      loggingContext: LoggingContextWithTrace
  ): Source[GetActiveContractsResponse, NotUsed] = {
    val filteringConstraints = filter match {
      case (f: TemplatePartyFilter) => f
      case (_: ContractIdEventFilter) =>
        ErrorUtil.internalError(
          new IllegalArgumentException(
            "This should not happen as ACS queries validation rejects contract id filters"
          )
        )
    }
    val (activeAtOffset, activeAtLong) = activeAt
    val span =
      Telemetry.Updates.createSpan(tracer, activeAtOffset)(qualifiedNameOfCurrentFunc)
    val event =
      tracing.Event("contract", Map((SpanAttribute.Offset, activeAtLong.toString)))
    Spans.addEventToSpan(event, span)
    logger.debug(
      s"getActiveContracts($activeAtOffset, $filteringConstraints, $eventProjectionProperties, includeIncompleteReassignments=$includeIncompleteReassignments)"
    )
    doStreamActiveContracts(
      filteringConstraints,
      activeAt,
      eventProjectionProperties,
      rangeInfo,
      configOverrides,
      includeIncompleteReassignments,
    )
      .watchTermination()(endSpanOnTermination(span))
  }

  private def doStreamActiveContracts(
      filter: TemplatePartyFilter,
      activeAt: (Offset, Long),
      eventProjectionProperties: EventProjectionProperties,
      rangeInfo: AcsRangeInfo,
      configOverrides: Option[ActiveContractsServiceStreamsConfigOverrides],
      includeIncompleteReassignments: Boolean,
  )(implicit
      loggingContext: LoggingContextWithTrace
  ): Source[GetActiveContractsResponse, NotUsed] = {
    val (activeAtOffset, activeAtEventSeqId) = activeAt
    def withValidatedActiveAt[T](query: => Future[T]) =
      queryValidRange.withOffsetNotBeforePruning(
        activeAtOffset,
        pruned =>
          ACSReader.acsBeforePruningErrorReason(
            acsOffset = activeAtOffset,
            prunedUpToOffset = pruned,
          ),
        ledgerEnd =>
          ACSReader.acsAfterLedgerEndErrorReason(
            acsOffset = activeAtOffset,
            ledgerEndOffset = ledgerEnd,
          ),
      )(query)

    val effectiveConfig = configOverrides.fold(config) {
      case ActiveContractsServiceStreamsConfigOverrides(
            maxParallelActiveIdQueries,
            maxParallelPayloadCreateQueries,
          ) =>
        config.copy(
          maxParallelActiveIdQueries = maxParallelActiveIdQueries,
          maxParallelPayloadCreateQueries = maxParallelPayloadCreateQueries,
        )
    }
    val allFilterParties = filter.allFilterParties
    val decomposedFilters = FilterUtils
      .decomposeTemplatePartyFilters(filter)
      .toVector
    val activeIdQueriesLimiter =
      new QueueBasedConcurrencyLimiter(effectiveConfig.maxParallelActiveIdQueries, executionContext)
    val localPayloadQueriesLimiter =
      new QueueBasedConcurrencyLimiter(
        effectiveConfig.maxParallelPayloadCreateQueries,
        executionContext,
      )
    val idQueryPageSizing = IdPageSizing.calculateFrom(
      maxIdPageSize = Math.min(
        rangeInfo.limit.map(_.toInt).getOrElse(effectiveConfig.maxIdsPerIdPage),
        effectiveConfig.maxIdsPerIdPage,
      ),
      workingMemoryInBytesForIdPages = effectiveConfig.maxWorkingMemoryInBytesForIdPages,
      numOfDecomposedFilters = decomposedFilters.size,
      numOfPagesInIdPageBuffer = effectiveConfig.maxPagesPerIdPagesBuffer,
      loggerFactory = loggerFactory,
    )

    def achsIsValid: Boolean = activeAtEventSeqId >= achsStateCache.get().validAt

    def fetchAchsIdFilterPageQuery(
        filter: DecomposedTemplatePartyFilter
    ): IdFilterPageQuery = {
      val achsQuery: IdFilterPageQuery =
        eventStorageBackend.updateStreamingQueries.fetchAchsIds(
          templatePartyFilter = filter,
          activeAtEventSeqId = activeAtEventSeqId,
        )

      new ACSReader.AchsValidatingIdFilterPageQuery(
        achsQuery = achsQuery,
        achsIsValid = () => achsIsValid,
        getLastPopulated = () => achsStateCache.get().lastPointers.lastPopulated,
      )
    }

    def fetchActiveIds(initialFromIdInclusive: Long)(
        filter: DecomposedTemplatePartyFilter
    ): Source[Long, NotUsed] =
      if (achsStateCache.get().lastPointers.lastPopulated == 0 || !achsIsValid) {
        if (!achsIsValid) {
          val achsState = achsStateCache.get()
          metrics.index.achsSkips.inc()
          logger.info(
            s"ACHS for $filter skipped since " +
              s"validAt (${achsState.validAt}) already surpassed requested activeAt ($activeAtEventSeqId), " +
              s"falling back to filter tables"
          )
        }
        fetchActiveIdsFromFilterTables(
          achsLastInput = None,
          initialFromIdInclusive = initialFromIdInclusive,
        )(filter)
          .buffer(effectiveConfig.maxPagesPerIdPagesBuffer, OverflowStrategy.backpressure)
          .mapConcat(_._2)
      } else {
        EventSeqIdRange
          .nonEmptyAscending(
            startInclusive = initialFromIdInclusive,
            endInclusive = activeAtEventSeqId,
          )
          .fold(Source.empty[Long]) { initialEventSeqIdRange =>
            paginatingAsyncStream
              .streamIdPagesFromSeekPaginationWithIdFilter(
                idStreamName = s"ActiveContractIds(ACHS) $filter",
                idPageSizing = idQueryPageSizing,
                initialEventSeqIdRange = initialEventSeqIdRange,
                descendingOrder = false,
              )(fetchAchsIdFilterPageQuery(filter))(
                executeFetchBounds = f =>
                  activeIdQueriesLimiter.execute(
                    globalIdQueriesLimiter.execute(
                      dispatcher.executeSql(metrics.index.db.getAchsIdRanges)(f)
                    )
                  ),
                idFilterQueryParallelism = effectiveConfig.idFilterQueryParallelism,
                executeFetchPage = f =>
                  activeIdQueriesLimiter.execute(
                    globalIdQueriesLimiter.execute(
                      dispatcher.executeSql(
                        metrics.index.db.getAchsFilteredIds
                      )(f)
                    )
                  ),
              )
              .takeWhile(_ => achsIsValid)
              .foldConcat(Option.empty[PaginationInput]) { case (_prev, (input, ids)) =>
                Some(input)
              } { (achsLastInput: Option[PaginationInput]) =>
                val resumeFrom = achsLastInput
                  .map(_.fromTo.eventSeqIdRange.endInclusive)
                  .getOrElse(0L)

                if (!achsIsValid) {
                  val achsState = achsStateCache.get()
                  metrics.index.achsMidstreamFallbacks.inc()
                  logger.info(
                    s"ACHS stream for $filter fell back to filter tables from $resumeFrom since " +
                      s"validAt (${achsState.validAt}) surpassed activeAtEventSeqId ($activeAtEventSeqId), "
                  )
                } else {
                  logger.debug(
                    s"ACHS stream for $filter completed, continuing with filter tables from $resumeFrom"
                  )
                }
                fetchActiveIdsFromFilterTables(
                  achsLastInput = achsLastInput,
                  initialFromIdInclusive = initialFromIdInclusive,
                )(filter)
              }(executionContext)
              .buffer(effectiveConfig.maxPagesPerIdPagesBuffer, OverflowStrategy.backpressure)
              .mapConcat(_._2)
          }
      }

    def fetchActiveIdsFromFilterTables(
        achsLastInput: Option[PaginationInput],
        initialFromIdInclusive: Long,
    )(
        filter: DecomposedTemplatePartyFilter
    ): Source[(PaginationInput, Vector[Long]), NotUsed] = {
      val startInclusive = achsLastInput
        .map(_.fromTo.eventSeqIdRange.endInclusive + 1)
        .getOrElse(initialFromIdInclusive)
      // the ACHS stream may have already caught up to activeAt
      EventSeqIdRange
        .nonEmptyAscending(startInclusive = startInclusive, endInclusive = activeAtEventSeqId)
        .fold(Source.empty[(PaginationInput, Vector[Long])]) { initialEventSeqIdRange =>
          paginatingAsyncStream
            .streamIdPagesFromSeekPaginationWithIdFilter(
              idStreamName = s"ActiveContractIds(Non-ACHS) $filter",
              idPageSizing = achsLastInput
                .map(lastInput =>
                  idQueryPageSizing.copy(
                    minPageSize = lastInput.limit
                  )
                )
                .getOrElse(idQueryPageSizing),
              initialEventSeqIdRange = initialEventSeqIdRange,
              descendingOrder = false,
            )(
              eventStorageBackend.updateStreamingQueries.fetchActiveIds(
                templatePartyFilter = filter,
                activeAtEventSeqId = activeAtEventSeqId,
              )
            )(
              executeFetchBounds = f =>
                activeIdQueriesLimiter.execute(
                  globalIdQueriesLimiter.execute(
                    dispatcher.executeSql(metrics.index.db.getActiveContractIdRanges)(f)
                  )
                ),
              idFilterQueryParallelism = effectiveConfig.idFilterQueryParallelism,
              executeFetchPage = f =>
                activeIdQueriesLimiter.execute(
                  globalIdQueriesLimiter.execute(
                    dispatcher.executeSql(
                      metrics.index.db.getFilteredActiveContractIds
                    )(f)
                  )
                ),
            )
        }
    }

    def withFatContracts[T](
        internalContractId: T => Long
    )(payloads: Vector[T]): Future[Vector[(T, Option[FatContract])]] =
      for {
        contractsM <- contractStore
          .lookupBatchedNonReadThrough(
            payloads.map(internalContractId)
          )
      } yield payloads.map { payload =>
        payload -> contractsM
          .get(internalContractId(payload))
          .map(_.inst)
      }

    def resolveFatInstance[T, U](
        internalContractId: T => Long,
        toFatInstance: (T, FatContract) => U,
    )(payloads: Vector[(T, Option[FatContract])]): Vector[U] =
      payloads.map {
        case (payload, None) =>
          throw new IllegalStateException(
            s"Contract for internal contract id ${internalContractId(payload)} was not found in the contract store."
          )
        case (payload, Some(fatContract)) =>
          toFatInstance(payload, fatContract)
      }

    def fetchActivePayloads(
        ids: Iterable[Long]
    ): Future[Vector[RawFatActiveContract]] =
      localPayloadQueriesLimiter.execute(
        globalPayloadQueriesLimiter.execute(
          withValidatedActiveAt(
            dispatcher
              .executeSql(metrics.index.db.getActiveContractBatch) {
                Utils.wrapDbQuery(
                  eventStorageBackend.activeContractBatch(
                    eventSequentialIds = ids,
                    allFilterParties = allFilterParties,
                  )
                ) { result =>
                  val last = ids.lastOption
                    .map(last => s"until $last")
                    .getOrElse("")
                  s"activeContractBatch returned ${result.size}/${ids.size} $last"
                }
              }
              .flatMap(
                withFatContracts(_.thinCreatedEventProperties.internalContractId)
              )
          ).map(
            resolveFatInstance(
              internalContractId = _.thinCreatedEventProperties.internalContractId,
              toFatInstance = (thin, fatContract) =>
                RawFatActiveContract(
                  commonEventProperties = thin.commonEventProperties,
                  fatCreatedEventProperties = FatCreatedEventProperties(
                    thinCreatedEventProperties = thin.thinCreatedEventProperties,
                    fatContract = fatContract,
                  ),
                ),
            )
          )
        )
      )

    def fetchAssignIdsForOffsets(
        offsets: Iterable[Offset]
    ): Future[Vector[Long]] =
      globalIdQueriesLimiter.execute(
        dispatcher.executeSql(metrics.index.db.getAssingIdsForOffsets) {
          // all activations for an incomplete offset should be assignments
          Utils.wrapDbQuery(
            eventStorageBackend
              .lookupActivationSequentialIdByOffset(offsets.map(_.unwrap))
          ) { result =>
            val resultSize = result.size
            val inputSize = offsets.size
            val last = result.lastOption
              .map(last => s"until $last")
              .getOrElse("")
            s"Assign Ids for offsets returned #$resultSize (from $inputSize) $last"
          }
        }
      )

    def fetchUnassignIdsForOffsets(
        offsets: Iterable[Offset]
    ): Future[Vector[Long]] =
      globalIdQueriesLimiter.execute(
        dispatcher.executeSql(metrics.index.db.getUnassingIdsForOffsets) {
          // all deactivations for an incomplete offset should be unassignments
          Utils.wrapDbQuery(
            eventStorageBackend
              .lookupDeactivationSequentialIdByOffset(offsets.map(_.unwrap))
          ) { result =>
            val resultSize = result.size
            val inputSize = offsets.size
            val last = result.lastOption
              .map(last => s"until $last")
              .getOrElse("")
            s"Unassign Ids for offsets returned #$resultSize (from $inputSize) $last"
          }
        }
      )

    def fetchAssignPayloads(
        ids: Iterable[Long]
    ): Future[Vector[RawFatAssignEvent]] =
      if (ids.isEmpty) Future.successful(Vector.empty)
      else
        localPayloadQueriesLimiter.execute(
          globalPayloadQueriesLimiter.execute(
            withValidatedActiveAt(
              dispatcher
                .executeSql(
                  metrics.index.db.updatesAcsDeltaStream.fetchEventActivatePayloads
                )(
                  Utils.wrapDbQuery(
                    eventStorageBackend.fetchEventPayloadsAcsDelta(
                      EventPayloadSourceForUpdatesAcsDelta.Activate
                    )(
                      eventSequentialIds = Ids(ids),
                      requestingPartiesForTx = None,
                      requestingPartiesForReassignment = allFilterParties,
                    )
                  ) { result =>
                    val resultSize = result.size
                    val idsSize = ids.size
                    val last = ids.lastOption
                      .map(last => s"until $last")
                      .getOrElse("")
                    s"assignEventBatch returned $resultSize/$idsSize $last"
                  }
                )
                .map(_.collect { case raw: RawThinAssignEvent => raw })
                .flatMap(withFatContracts(_.thinCreatedEventProperties.internalContractId))
            ).map(
              resolveFatInstance(
                internalContractId = _.thinCreatedEventProperties.internalContractId,
                toFatInstance = (thin, fatContract) =>
                  RawFatAssignEvent(
                    reassignmentProperties = thin.reassignmentProperties,
                    fatCreatedEventProperties = FatCreatedEventProperties(
                      thinCreatedEventProperties = thin.thinCreatedEventProperties,
                      fatContract = fatContract,
                    ),
                    sourceSynchronizerId = thin.sourceSynchronizerId,
                  ),
              )
            )
          )
        )

    def fetchUnassignPayloads(
        ids: Iterable[Long]
    ): Future[Vector[RawUnassignEvent]] =
      localPayloadQueriesLimiter.execute(
        globalPayloadQueriesLimiter.execute(
          withValidatedActiveAt(
            dispatcher
              .executeSql(
                metrics.index.db.updatesAcsDeltaStream.fetchEventDeactivatePayloads
              )(
                Utils.wrapDbQuery(
                  eventStorageBackend.fetchEventPayloadsAcsDelta(
                    EventPayloadSourceForUpdatesAcsDelta.Deactivate
                  )(
                    eventSequentialIds = Ids(ids),
                    requestingPartiesForTx = None,
                    requestingPartiesForReassignment = allFilterParties,
                  )
                ) { result =>
                  val resultSize = result.size
                  val idsSize = ids.size
                  val last = ids.lastOption
                    .map(last => s"until $last")
                    .getOrElse("")
                  s"unassignEventBatch returned $resultSize/$idsSize $last"
                }
              )
              .map(_.collect { case raw: RawUnassignEvent => raw })
          )
        )
      )

    def fetchActivationEventsForUnassignedBatch(
        batch: Seq[RawUnassignEvent]
    ): Future[Seq[(RawUnassignEvent, RawFatActiveContract)]] = {
      val (unassignEventWithDeactivationRef, deactivatedEventSeqIds) = batch.view
        .flatMap(rawUnassignEvent =>
          rawUnassignEvent.deactivatedEventSeqId match {
            case Some(deactivatedEventSeqId) => Some(rawUnassignEvent -> deactivatedEventSeqId)
            case None =>
              // TODO(i12904): Review the impact of this
              logger.info(
                s"For an IncompleteUnassigned event (offset:${rawUnassignEvent.reassignmentProperties.commonEventProperties.offset} workflow-id:${rawUnassignEvent.reassignmentProperties.commonEventProperties.workflowId} contract-id:${rawUnassignEvent.contractId} template-id:${rawUnassignEvent.templateId} reassignment-counter:${rawUnassignEvent.reassignmentProperties.reassignmentCounter} synchronizer id:${rawUnassignEvent.reassignmentProperties.commonEventProperties.synchronizerId} event-sequential-id:${rawUnassignEvent.reassignmentProperties.commonEventProperties.eventSequentialId}) there is neither CreatedEvent nor AssignedEvent available. This entry will be dropped from the result."
              )
              None
          }
        )
        .toVector
        .unzip
      fetchActivePayloads(deactivatedEventSeqIds)
        .map(unassignEventWithDeactivationRef.zip)
    }

    val stringWildcardParties = filter.templateWildcardParties.map(_.map(_.toString))
    val templateFilters = filter.relation.map { case (key, value) =>
      key -> value
    }
    def eventMeetsConstraints(templateId: FullIdentifier, witnesses: Set[String]): Boolean =
      stringWildcardParties.fold(true)(_.exists(witnesses)) || (
        templateFilters.get(templateId.toNameTypeConRef) match {
          case Some(Some(filterParties)) => filterParties.exists(witnesses)
          case Some(None) => true // party wildcard
          case None =>
            false // templateId is not in the filter
        }
      )

    def unassignMeetsConstraints(rawUnassignEvent: RawUnassignEvent): Boolean =
      eventMeetsConstraints(
        rawUnassignEvent.templateId,
        rawUnassignEvent.witnessParties,
      )
    def assignMeetsConstraints(rawAssignEvent: RawFatAssignEvent): Boolean =
      eventMeetsConstraints(
        rawAssignEvent.templateId,
        rawAssignEvent.witnessParties,
      )

    // Pekko requires for this buffer's size to be a power of two.
    val inputBufferSize =
      Utils.largestSmallerOrEqualPowerOfTwo(effectiveConfig.maxParallelPayloadCreateQueries)

    def activeContractsStream(startSequentialIdInclusive: Long) =
      decomposedFilters
        .map(fetchActiveIds(initialFromIdInclusive = startSequentialIdInclusive))
        .pipe(EventIdsUtils.sortAndDeduplicateIds(descendingOrder = false))
        .optionalTake(rangeInfo.limit)
        .batchNForMaxConcurrency(
          maxBatchSize = effectiveConfig.maxPayloadsPerPayloadsPage,
          maxBatchCount = effectiveConfig.maxParallelPayloadCreateQueries + 1,
        )
        .addAttributes(Attributes.inputBuffer(initial = inputBufferSize, max = inputBufferSize))
        .mapAsync(effectiveConfig.maxParallelPayloadCreateQueries)(fetchActivePayloads)
        .mapConcat(identity)
        .mapAsync(effectiveConfig.contractProcessingParallelism)(
          toApiResponseActiveContract(eventProjectionProperties, rangeInfo.requestChecksum)
        )
    def incompleteReassignments(limit: Option[Long]) = Source.lazyFutureSource(() =>
      incompleteOffsets(
        activeAtOffset,
        filter.allFilterParties,
        loggingContext.traceContext,
      ).map { allOffsets =>
        val (sequentialIdToContinueFrom, offsetToContinueFrom) =
          rangeInfo.continuationPointer match {
            case Some(AcsContinuationPointerIncompleteReassignments(sequentialId, offset)) =>
              (sequentialId, Offset.tryFromLong(offset))
            case _ => (0L, Offset.firstOffset)
          }
        val offsets = allOffsets.filter(_ >= offsetToContinueFrom)
        def incompleteOffsetPages: () => Iterator[Vector[Offset]] =
          () =>
            offsets
              .sliding(effectiveConfig.maxIncompletePageSize, effectiveConfig.maxIncompletePageSize)

        val incompleteAssigned: Source[(Long, GetActiveContractsResponse), NotUsed] =
          Source
            .fromIterator(incompleteOffsetPages)
            .mapAsync(effectiveConfig.maxParallelActiveIdQueries)(
              fetchAssignIdsForOffsets
            )
            .mapConcat(identity)
            .dropWhile(_ <= sequentialIdToContinueFrom)
            .grouped(effectiveConfig.maxIncompletePageSize)
            .mapAsync(effectiveConfig.maxParallelPayloadCreateQueries)(
              fetchAssignPayloads
            )
            .mapConcat(_.filter(assignMeetsConstraints))
            .optionalTake(limit)
            .mapAsync(effectiveConfig.contractProcessingParallelism)(
              toApiResponseIncompleteAssigned(eventProjectionProperties, rangeInfo.requestChecksum)
            )

        val incompleteUnassigned: Source[(Long, GetActiveContractsResponse), NotUsed] =
          Source
            .fromIterator(incompleteOffsetPages)
            .mapAsync(effectiveConfig.maxParallelActiveIdQueries)(
              fetchUnassignIdsForOffsets
            )
            .mapConcat(identity)
            .dropWhile(_ <= sequentialIdToContinueFrom)
            .grouped(effectiveConfig.maxIncompletePageSize)
            .mapAsync(effectiveConfig.maxParallelPayloadCreateQueries)(
              fetchUnassignPayloads
            )
            .mapConcat(_.filter(unassignMeetsConstraints))
            .grouped(effectiveConfig.maxIncompletePageSize)
            .mapAsync(effectiveConfig.maxParallelPayloadCreateQueries)(
              fetchActivationEventsForUnassignedBatch
            )
            .mapConcat(identity)
            .optionalTake(limit)
            .mapAsync(effectiveConfig.contractProcessingParallelism)(
              toApiResponseIncompleteUnassigned(
                eventProjectionProperties,
                rangeInfo.requestChecksum,
              )
            )

        incompleteAssigned
          .mergeSorted(incompleteUnassigned)(Ordering.by(_._1))
          .map(_._2)
          .optionalTake(limit)
      }.onShutdown {
        Source.failed(
          AbortedDueToShutdown.Error().asGrpcError
        )
      }
    )

    val activeContracts = rangeInfo.continuationPointer match {
      case Some(AcsContinuationPointerIncompleteReassignments(_, _)) =>
        Source.empty
      case Some(AcsContinuationPointerActiveContracts(startSequentialIdExclusive)) =>
        // when the resume point is at or beyond the snapshot's last event sequential id (the client
        // already paged through the whole active contract set), fetchActiveIds yields an empty range
        activeContractsStream(startSequentialIdInclusive = startSequentialIdExclusive + 1L)
      case _ => activeContractsStream(startSequentialIdInclusive = 1L)
    }

    if (includeIncompleteReassignments)
      activeContracts.foldConcat(0L)((count, _) => count + 1L) { (count: Long) =>
        val rest = rangeInfo.limit.map(l => Math.max(0, l - count))
        if (rest.contains(0L)) Source.empty
        else incompleteReassignments(rest)
      }
    else activeContracts
  }

  private def toApiResponseActiveContract(
      eventProjectionProperties: EventProjectionProperties,
      checksum: Checksum,
  )(
      rawActiveContract: RawFatActiveContract
  )(implicit lc: LoggingContextWithTrace): Future[GetActiveContractsResponse] =
    Timed.future(
      future = Future.delegate(
        lfValueTranslation
          .toApiCreatedEvent(
            eventProjectionProperties = eventProjectionProperties,
            fatContractInstance = rawActiveContract.fatCreatedEventProperties.fatContract,
            offset = rawActiveContract.commonEventProperties.offset,
            nodeId = rawActiveContract.commonEventProperties.nodeId,
            representativePackageId = Ref.PackageId.assertFromString(
              rawActiveContract.fatCreatedEventProperties.thinCreatedEventProperties.representativePackageId
            ),
            witnesses = rawActiveContract.witnessParties,
            acsDelta = true,
          )
          .map(createdEvent =>
            GetActiveContractsResponse(
              workflowId = rawActiveContract.commonEventProperties.workflowId.getOrElse(""),
              contractEntry = GetActiveContractsResponse.ContractEntry.ActiveContract(
                ActiveContract(
                  createdEvent = Some(createdEvent),
                  synchronizerId = rawActiveContract.commonEventProperties.synchronizerId,
                  reassignmentCounter =
                    rawActiveContract.fatCreatedEventProperties.thinCreatedEventProperties.reassignmentCounter,
                  recordTime = Some(TimestampConversion.fromLf(rawActiveContract.recordTime)),
                )
              ),
              streamContinuationToken = AcsContinuationToken.activeContracts(
                sequentialId = rawActiveContract.eventSeqId,
                checksum = checksum,
              ),
            ).withPrecomputedSerializedSize()
          )
      ),
      timer = dbMetrics.getActiveContracts.translationTimer,
    )

  private def toApiResponseIncompleteAssigned(
      eventProjectionProperties: EventProjectionProperties,
      checksum: Checksum,
  )(
      rawFatAssign: RawFatAssignEvent
  )(implicit lc: LoggingContextWithTrace): Future[(Long, GetActiveContractsResponse)] =
    Timed.future(
      future = Future.delegate(
        lfValueTranslation
          .toApiCreatedEvent(
            eventProjectionProperties = eventProjectionProperties,
            fatContractInstance = rawFatAssign.fatCreatedEventProperties.fatContract,
            offset = rawFatAssign.reassignmentProperties.commonEventProperties.offset,
            nodeId = rawFatAssign.reassignmentProperties.commonEventProperties.nodeId,
            representativePackageId = Ref.PackageId.assertFromString(
              rawFatAssign.fatCreatedEventProperties.thinCreatedEventProperties.representativePackageId
            ),
            witnesses = rawFatAssign.witnessParties,
            acsDelta = true,
          )
          .map(createdEvent =>
            rawFatAssign.reassignmentProperties.commonEventProperties.offset -> GetActiveContractsResponse(
              workflowId = rawFatAssign.reassignmentProperties.commonEventProperties.workflowId
                .getOrElse(""),
              contractEntry = GetActiveContractsResponse.ContractEntry.IncompleteAssigned(
                IncompleteAssigned(
                  assignedEvent = Some(
                    UpdateReader.toAssignedEvent(rawFatAssign, createdEvent)
                  ),
                  synchronizerId = rawFatAssign.synchronizerId,
                  recordTime = Some(TimestampConversion.fromLf(rawFatAssign.recordTime)),
                )
              ),
              streamContinuationToken = AcsContinuationToken.incompleteReassignments(
                sequentialId = rawFatAssign.eventSeqId,
                offset = rawFatAssign.offset,
                checksum = checksum,
              ),
            ).withPrecomputedSerializedSize()
          )
      ),
      timer = dbMetrics.getActiveContracts.translationTimer,
    )

  private def toApiResponseIncompleteUnassigned(
      eventProjectionProperties: EventProjectionProperties,
      checksum: Checksum,
  )(
      rawUnassignEventWithActive: (RawUnassignEvent, RawFatActiveContract)
  )(implicit lc: LoggingContextWithTrace): Future[(Long, GetActiveContractsResponse)] = {
    val (rawUnassignEvent, rawFatActiveContract) = rawUnassignEventWithActive
    Timed.future(
      future = lfValueTranslation
        .toApiCreatedEvent(
          eventProjectionProperties = eventProjectionProperties,
          fatContractInstance = rawFatActiveContract.fatCreatedEventProperties.fatContract,
          offset = rawFatActiveContract.commonEventProperties.offset,
          nodeId = rawFatActiveContract.commonEventProperties.nodeId,
          representativePackageId = Ref.PackageId.assertFromString(
            rawFatActiveContract.fatCreatedEventProperties.thinCreatedEventProperties.representativePackageId
          ),
          witnesses = rawFatActiveContract.witnessParties,
          acsDelta = true,
        )
        .map(createdEvent =>
          rawUnassignEvent.reassignmentProperties.commonEventProperties.offset -> GetActiveContractsResponse(
            workflowId = rawUnassignEvent.reassignmentProperties.commonEventProperties.workflowId
              .getOrElse(""),
            contractEntry = GetActiveContractsResponse.ContractEntry.IncompleteUnassigned(
              IncompleteUnassigned(
                createdEvent = Some(createdEvent),
                unassignedEvent = Some(
                  UpdateReader.toUnassignedEvent(rawUnassignEvent)
                ),
                synchronizerId = rawUnassignEvent.synchronizerId,
                recordTime = Some(TimestampConversion.fromLf(rawUnassignEvent.recordTime)),
              )
            ),
            streamContinuationToken = AcsContinuationToken.incompleteReassignments(
              sequentialId = rawUnassignEvent.eventSeqId,
              offset = rawUnassignEvent.offset,
              checksum = checksum,
            ),
          ).withPrecomputedSerializedSize()
        ),
      timer = dbMetrics.getActiveContracts.translationTimer,
    )
  }

}

object ACSReader {

  /** A wrapper around an ACHS `IdFilterPageQuery` that guards each call with validity checks and
    * pins the upper bound to `lastPopulated`.
    *
    *   - `fetchPageBounds` returns `None` when `achsIsValid` is false (completing the stream). When
    *     valid, it adjusts the input's `endInclusive` to `lastPopulated`, and on the last page,
    *     also adjusts the returned bounds' `endInclusive` to `lastPopulated` so that the filter
    *     table continuation starts from the correct position.
    *   - `fetchPage` returns an empty vector when `achsIsValid` is false, otherwise delegates to
    *     the underlying query.
    *
    * @param achsQuery
    *   the underlying ACHS `IdFilterPageQuery` to delegate to
    * @param achsIsValid
    *   returns whether the ACHS cache is still valid for the requested `activeAtEventSeqId`
    * @param getLastPopulated
    *   returns the current `lastPopulated` event sequential id from the ACHS cache
    */
  private[store] class AchsValidatingIdFilterPageQuery(
      achsQuery: IdFilterPageQuery,
      achsIsValid: () => Boolean,
      getLastPopulated: () => Long,
  ) extends IdFilterPageQuery {
    override def fetchPageBounds(connection: Connection)(
        input: PaginationInput
    ): Option[IdPageBounds] =
      if (!achsIsValid()) None // this completes the stream
      else {
        val lastPopulated = getLastPopulated()
        // nothing populated in the requested range yet, this completes the stream
        if (lastPopulated < input.fromTo.eventSeqIdRange.startInclusive) None
        else {
          val adjustedInput = input.copy(
            // pin the upper bound to the moving target of last populated - as soon we were able to catch up, the stream completes
            fromTo = input.fromTo.withEndInclusive(lastPopulated)
          )
          achsQuery.fetchPageBounds(connection)(adjustedInput).map { bounds =>
            if (bounds.lastPage) {
              // on last page, pin endInclusive to lastPopulated so filter table continuation starts from here
              bounds.copy(fromTo = bounds.fromTo.withEndInclusive(lastPopulated))
            } else bounds
          }
        }
      }

    override def fetchPage(connection: Connection)(
        fromTo: PaginationFromTo
    ): Vector[Long] =
      // the takeWhile anyway will filter this out later so does not make sense to do the query
      if (!achsIsValid()) Vector.empty
      else achsQuery.fetchPage(connection)(fromTo)
  }

  def acsBeforePruningErrorReason(
      acsOffset: Offset,
      prunedUpToOffset: Offset,
  ): String =
    s"Active contracts request at offset ${acsOffset.unwrap} precedes pruned offset ${prunedUpToOffset.unwrap}"

  def acsAfterLedgerEndErrorReason(
      acsOffset: Offset,
      ledgerEndOffset: Option[Offset],
  ): String =
    s"Active contracts request at offset ${acsOffset.unwrap} preceded by ledger end offset ${ledgerEndOffset
        .fold(0L)(_.unwrap)}"

}
