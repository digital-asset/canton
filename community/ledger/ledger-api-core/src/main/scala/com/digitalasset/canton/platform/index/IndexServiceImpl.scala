// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.index

import com.daml.ledger.api.v2.command_completion_service.{
  CompletionStreamResponse,
  GetCompletionByHashResponse,
}
import com.daml.ledger.api.v2.event_query_service.GetEventsByContractIdResponse
import com.daml.ledger.api.v2.state_service.{GetActiveContractsResponse, GetHostedPartiesResponse}
import com.daml.ledger.api.v2.update_service.GetUpdateResponse.Update
import com.daml.ledger.api.v2.update_service.{
  GetUpdateResponse,
  GetUpdatesPageResponse,
  GetUpdatesResponse,
}
import com.daml.tracing.{Event, SpanAttribute, Spans}
import com.digitalasset.base.error.DamlErrorWithDefiniteAnswer
import com.digitalasset.base.error.utils.DecodedCantonError
import com.digitalasset.canton.concurrent.DirectExecutionContext.directExecutionContext
import com.digitalasset.canton.config.CantonRequireTypes.String185
import com.digitalasset.canton.config.NonNegativeFiniteDuration
import com.digitalasset.canton.data.{CantonTimestamp, Offset}
import com.digitalasset.canton.health.HealthStatus
import com.digitalasset.canton.ledger.api
import com.digitalasset.canton.ledger.api.messages.state.AcsRangeInfo
import com.digitalasset.canton.ledger.api.messages.update.{GetUpdatesPageRequest, UpdatesPageToken}
import com.digitalasset.canton.ledger.api.util.PageTokenUtils
import com.digitalasset.canton.ledger.api.{
  ContractIdUpdateFormat,
  CumulativeFilter,
  EventFormat,
  FilterType,
  TemplatePartyFilter,
  TemplatePartyUpdateFormat,
  TraceIdentifiers,
  UpdateFormat,
}
import com.digitalasset.canton.ledger.error.LedgerApiErrors.InterfaceViewUpgradeFailureWrapper
import com.digitalasset.canton.ledger.error.groups.RequestValidationErrors
import com.digitalasset.canton.ledger.error.{CommonErrors, LedgerApiErrors}
import com.digitalasset.canton.ledger.participant.state.InternalIndexService
import com.digitalasset.canton.ledger.participant.state.index.*
import com.digitalasset.canton.ledger.participant.state.index.IndexUpdateService.UpdateResponse.ProtoUpdate
import com.digitalasset.canton.ledger.participant.state.index.IndexUpdateService.UpdatesResponse.ProtoUpdates
import com.digitalasset.canton.ledger.participant.state.index.IndexUpdateService.{
  UpdateResponse,
  UpdatesResponse,
}
import com.digitalasset.canton.logging.LoggingContextWithTrace.implicitExtractTraceContext
import com.digitalasset.canton.logging.{
  ErrorLoggingContext,
  LoggingContextWithTrace,
  NamedLoggerFactory,
  NamedLogging,
  TracedLogger,
}
import com.digitalasset.canton.metrics.LedgerApiServerMetrics
import com.digitalasset.canton.pekkostreams.dispatcher.Dispatcher
import com.digitalasset.canton.pekkostreams.dispatcher.DispatcherImpl.DispatcherIsClosedException
import com.digitalasset.canton.pekkostreams.dispatcher.SubSource.RangeSource
import com.digitalasset.canton.platform.config.{
  ActiveContractsServiceStreamsConfigOverrides,
  UpdateServiceConfig,
}
import com.digitalasset.canton.platform.index.IndexServiceImpl.*
import com.digitalasset.canton.platform.index.IndexServiceOwner.GetPackagePreferenceForViewsUpgrading
import com.digitalasset.canton.platform.store.LedgerApiContractStore
import com.digitalasset.canton.platform.store.backend.LedgerEnd
import com.digitalasset.canton.platform.store.backend.common.UpdatePointwiseQueries.LookupKey
import com.digitalasset.canton.platform.store.cache.{LedgerEndCache, OffsetCheckpoint}
import com.digitalasset.canton.platform.store.dao.events.OffsetRange
import com.digitalasset.canton.platform.store.dao.{
  BufferedCommandCompletionsReader,
  EventProjectionProperties,
  LedgerDaoUpdateReader,
  LedgerReadDao,
}
import com.digitalasset.canton.platform.{
  InternalEventFormat,
  InternalTransactionFormat,
  InternalUpdateFormat,
  Party,
  PruneBuffers,
  *,
}
import com.digitalasset.canton.protocol.LfContractId
import com.digitalasset.canton.store.packagemeta.PackageMetadata
import com.digitalasset.canton.store.packagemeta.PackageMetadata.PackageResolution
import com.digitalasset.canton.topology.SynchronizerId
import com.digitalasset.canton.util.HexString
import com.digitalasset.canton.util.PekkoUtil.syntax.*
import com.digitalasset.canton.{ReassignmentCounter, config, platform}
import com.digitalasset.daml.lf.data.Ref
import com.digitalasset.daml.lf.data.Ref.{FullIdentifier, Identifier, NameTypeConRef, PackageId}
import com.google.protobuf.ByteString
import com.google.rpc.Status
import io.grpc.StatusRuntimeException
import org.apache.pekko.NotUsed
import org.apache.pekko.stream.Materializer
import org.apache.pekko.stream.scaladsl.{Flow, Sink, Source}

import scala.annotation.nowarn
import scala.collection.concurrent.TrieMap
import scala.concurrent.duration.DurationInt
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

private[index] class IndexServiceImpl(
    participantId: Ref.ParticipantId,
    ledgerDao: LedgerReadDao,
    updatesReader: LedgerDaoUpdateReader,
    acsChangesReader: AcsChangesReader,
    commandCompletionsReader: BufferedCommandCompletionsReader,
    contractStore: ContractStore,
    pruneBuffers: PruneBuffers,
    dispatcher: () => Dispatcher[Offset],
    fetchOffsetCheckpoint: () => Option[OffsetCheckpoint],
    getPackageMetadataSnapshot: ErrorLoggingContext => PackageMetadata,
    metrics: LedgerApiServerMetrics,
    idleStreamOffsetCheckpointTimeout: config.NonNegativeFiniteDuration,
    getPreferredPackages: GetPackagePreferenceForViewsUpgrading,
    override protected val loggerFactory: NamedLoggerFactory,
    materializer: Materializer,
    executionContext: ExecutionContext,
    ledgerEndCache: LedgerEndCache,
    updateServiceConfig: UpdateServiceConfig,
    maxRejectedCompletionsByHash: Int,
    acsFilteringParallelism: Int,
    lapiContractStore: LedgerApiContractStore,
) extends IndexService
    with NamedLogging {

  // A Pekko stream buffer is added at the end of all streaming queries,
  // allowing to absorb temporary downstream backpressure.
  // (e.g. when the client is temporarily slower than upstream delivery throughput)
  private val LedgerApiStreamsBufferSize = 128

  private val maximumLedgerTimeService = new ContractStoreBasedMaximumLedgerTimeService(
    contractStore,
    loggerFactory,
  )
  override def getParticipantId(): Future[Ref.ParticipantId] =
    Future.successful(participantId)

  override def currentHealth(): HealthStatus = ledgerDao.currentHealth()

  override def updates(
      startExclusive: Option[Offset],
      endInclusive: Option[Offset],
      updateFormat: UpdateFormat[FilterType],
      descendingOrder: Boolean,
      skipPruningChecks: Boolean,
  )(implicit loggingContext: LoggingContextWithTrace): Source[UpdatesResponse, NotUsed] = {
    val interfaceViewPackageUpgrade = createViewUpgradeMemoized
    val contextualizedErrorLogger = ErrorLoggingContext(logger, loggingContext)
    val isTailingStream = endInclusive.isEmpty

    withValidatedUpdateFormatSource[UpdatesResponse](
      updateFormat,
      getPackageMetadataSnapshot(contextualizedErrorLogger),
    ) {
      between(startExclusive, endInclusive) { (from, to) =>
        from.foreach(offset =>
          Spans.setCurrentSpanAttribute(SpanAttribute.OffsetFrom, offset.toDecimalString)
        )
        to.foreach(offset =>
          Spans.setCurrentSpanAttribute(SpanAttribute.OffsetTo, offset.toDecimalString)
        )
        dispatcher()
          .startingAt(
            startExclusive = from,
            subSource = RangeSource {
              val memoInternalUpdateFormat = buildInternalUpdateFormat(
                updateFormat,
                interfaceViewPackageUpgrade,
                lapiContractStore,
              )(executionContext, contextualizedErrorLogger).map(fun =>
                memoizedInternalUpdateFormat(getPackageMetadataSnapshot, fun)(
                  contextualizedErrorLogger
                )
              )(executionContext)
              (startInclusive, endInclusive) =>
                val baseSource =
                  Source
                    .future(memoInternalUpdateFormat)
                    .mapConcat(_().toList)
                    .flatMapConcat { internalUpdateFormat =>
                      updatesReader
                        .getUpdates(
                          offsetRange = OffsetRange(
                            startInclusive = startInclusive,
                            endInclusive = endInclusive,
                          ),
                          internalUpdateFormat = internalUpdateFormat,
                          descendingOrder = descendingOrder,
                          skipPruningChecks = skipPruningChecks,
                          limit = None,
                        )
                    }

                val source = updateFormat.includeAcsChanges match {
                  case None => baseSource
                  case Some(synchronizerId) =>
                    baseSource.via(
                      acsChangesReader.withAcsChanges(
                        synchronizerId = synchronizerId,
                        offsetRange =
                          OffsetRange(startInclusive = startInclusive, endInclusive = endInclusive),
                        descendingOrder = descendingOrder,
                        skipPruningChecks = skipPruningChecks,
                      )
                    )
                }

                source
                  .map { case (offset, update) =>
                    (offset, UpdateResponse.expandToGetUpdatesResponse(update))
                  }
                  .via(
                    rangeDecorator(
                      startInclusive,
                      endInclusive,
                    )
                  )
            },
            endInclusive = to,
          )
          // when a tailing stream is requested add checkpoint messages
          .via(
            checkpointFlow(
              startExclusive = startExclusive,
              cond = isTailingStream,
              fetchOffsetCheckpoint = fetchOffsetCheckpoint,
              responseFromCheckpoint = updatesResponse,
            )
          )
          .mapError(shutdownError)
          .buffered(metrics.index.updatesBufferSize, LedgerApiStreamsBufferSize)
      }.wireTap {
        case ProtoUpdates(Some(protoUpdate), _) =>
          protoUpdate.update match {
            case GetUpdatesResponse.Update.Transaction(transaction) =>
              Spans.addEventToCurrentSpan(
                Event(transaction.commandId, TraceIdentifiers.fromTransaction(transaction))
              )
            case _ => ()
          }
        case _ => ()
      }
    }
  }

  @nowarn("msg=Marked as deprecated in proto file")
  override def acs(
      synchronizerId: SynchronizerId,
      activeAt: Offset,
      stakeholders1: Set[Party],
      stakeholders2: Set[Party],
      configOverrides: ActiveContractsServiceStreamsConfigOverrides,
      continuationToken: Option[ByteString],
  )(implicit
      loggingContext: LoggingContextWithTrace
  ): Source[InternalIndexService.ActiveContract, NotUsed] = {
    val eventFormat = // TODO (#36902) implement contract id filter for ACS
      EventFormat(
        filter = TemplatePartyFilter(
          filtersByParty =
            stakeholders1.view.map(_ -> CumulativeFilter.templateWildcardFilter()).toMap,
          filtersForAnyParty =
            Option.when(stakeholders1.isEmpty)(CumulativeFilter.templateWildcardFilter()),
        ),
        verbose = false,
      )
    val synchronizerIdString = synchronizerId.toProtoPrimitive

    getActiveContracts(
      eventFormat = eventFormat,
      activeAt = Some(activeAt),
      rangeInfo = AcsRangeInfo.assertFromContinuationTokenBytes(continuationToken),
      configOverrides = Some(configOverrides),
      includeIncompleteReassignments = true,
    ).async
      .mapAsync(parallelism = acsFilteringParallelism) { getActiveContractsResponse =>
        Future {
          getActiveContractsResponse.contractEntry.activeContract
            .filter(
              _.synchronizerId == synchronizerIdString
            )
            .flatMap { activeContract =>
              activeContract.createdEvent.flatMap { createdEvent =>
                val stakeholders =
                  (createdEvent.signatories.view ++ createdEvent.observers.view)
                    .map(Party.assertFromString)
                    .toSet
                Option
                  .when(stakeholders2.isEmpty || stakeholders.exists(stakeholders2))(
                    InternalIndexService.ActiveContract(
                      contractId = LfContractId.assertFromString(createdEvent.contractId),
                      stakeholders = stakeholders,
                      reassignmentCounter = ReassignmentCounter(activeContract.reassignmentCounter),
                      continuationToken = getActiveContractsResponse.streamContinuationToken,
                    )
                  )
              }
            }
        }(executionContext)
      }
      .collect { case Some(contract) => contract }
  }

  //  this flow adds checkpoint messages if the condition is met in the following way:
  //  a checkpoint message is fetched in the beginning of each batch (RangeBegin decorator)
  //  and applied exactly after an element that has the same or greater offset
  // if the condition is not true the original elements are streamed and the range decorators are ignored
  private def checkpointFlow[T](
      startExclusive: Option[Offset],
      cond: Boolean,
      fetchOffsetCheckpoint: () => Option[OffsetCheckpoint],
      responseFromCheckpoint: OffsetCheckpoint => T,
      idleStreamOffsetCheckpointTimeout: NonNegativeFiniteDuration =
        idleStreamOffsetCheckpointTimeout,
  ): Flow[(Offset, Carrier[T]), T, NotUsed] =
    if (cond) {
      // keepAlive flow so that we create a checkpoint for idle streams
      Flow[(Offset, Carrier[T])]
        .keepAlive(
          idleStreamOffsetCheckpointTimeout.underlying,
          () => (Offset.MaxValue, Timeout), // the offset for timeout is ignored
        )
        // send the first timeout almost immediately to fetch the initial checkpoint without waiting
        .mergePreferred(
          Source.single((Offset.MaxValue, Timeout)).delay(500.millis),
          preferred = false,
        )
        .via(
          injectCheckpoints(
            fetchOffsetCheckpoint = fetchOffsetCheckpoint,
            responseFromCheckpoint = responseFromCheckpoint,
            startExclusive = startExclusive,
          )
        )
        .map(_._2)
    } else
      Flow[(Offset, Carrier[T])].collect { case (_offset, Element(elem)) =>
        elem
      }

  override def getCompletions(
      startExclusive: Option[Offset],
      userId: Option[Ref.UserId],
      parties: Set[Ref.Party],
  )(implicit loggingContext: LoggingContextWithTrace): Source[CompletionStreamResponse, NotUsed] =
    Source
      .single(startExclusive)
      .flatMapConcat { beginOpt =>
        dispatcher()
          .startingAt(
            startExclusive = beginOpt,
            subSource = RangeSource((startInclusive, endInclusive) =>
              commandCompletionsReader
                .getCommandCompletions(
                  OffsetRange(startInclusive = startInclusive, endInclusive = endInclusive),
                  userId,
                  parties,
                )
                .via(
                  rangeDecorator(
                    startInclusive,
                    endInclusive,
                  )
                )
            ),
            endInclusive = None,
          )
          .via(
            checkpointFlow(
              startExclusive = startExclusive,
              cond = true,
              fetchOffsetCheckpoint = fetchOffsetCheckpoint,
              responseFromCheckpoint = completionsResponse,
            )
          )
          .mapError(shutdownError)
      }
      .buffered(metrics.index.completionsBufferSize, LedgerApiStreamsBufferSize)

  override def getCompletionByHash(
      hash: ByteString,
      parties: Set[Party],
  )(implicit
      loggingContext: LoggingContextWithTrace
  ): Future[GetCompletionByHashResponse] =
    commandCompletionsReader
      .getCompletionByHash(hash.toByteArray, maxRejectedCompletionsByHash, parties)
      .flatMap { completionsByHash =>
        val acceptedCompletion = completionsByHash.accepted
        val rejectedCompletions = completionsByHash.rejected
        if (acceptedCompletion.isEmpty && rejectedCompletions.isEmpty) {
          implicit val errorLoggingContext: ErrorLoggingContext =
            ErrorLoggingContext(logger, loggingContext)
          Future.failed(
            RequestValidationErrors.NotFound.Completion
              .RejectWithHash(HexString.toHexString(hash))
              .asGrpcError
          )
        } else
          Future.successful(
            GetCompletionByHashResponse(
              acceptedCompletion = acceptedCompletion,
              lastRejectedCompletions = rejectedCompletions,
            )
          )
      }(executionContext)

  override def getActiveContracts(
      eventFormat: EventFormat[api.TemplatePartyFilter],
      activeAt: Option[Offset],
      rangeInfo: AcsRangeInfo,
      configOverrides: Option[ActiveContractsServiceStreamsConfigOverrides],
      includeIncompleteReassignments: Boolean,
  )(implicit
      loggingContext: LoggingContextWithTrace
  ): Source[GetActiveContractsResponse, NotUsed] = {
    val interfaceViewPackageUpgrade = createViewUpgradeMemoized
    implicit val errorLoggingContext = ErrorLoggingContext(logger, loggingContext)
    foldToSource {
      val currentPackageMetadata = getPackageMetadataSnapshot(errorLoggingContext)
      for {
        _ <- checkUnknownIdentifiers(eventFormat, currentPackageMetadata).left
          .map(_.asGrpcError)
        endOffset = currentLedgerEnd().map(_.lastOffset)
        _ <- validatedAcsActiveAtOffset(
          activeAt = activeAt,
          ledgerEnd = endOffset,
        )
      } yield {
        val activeContractsSource =
          Source(
            templatePartyEventFormatProjection(
              eventFormat,
              currentPackageMetadata,
              interfaceViewPackageUpgrade,
            ).toList
          )
            .flatMapConcat { case InternalEventFormat(templateFilter, eventProjectionProperties) =>
              ledgerDao.updateReader
                .getActiveContracts(
                  activeAt = activeAt,
                  filter = templateFilter,
                  eventProjectionProperties = eventProjectionProperties,
                  rangeInfo = rangeInfo,
                  configOverrides = configOverrides,
                  includeIncompleteReassignments = includeIncompleteReassignments,
                )
            }
        activeContractsSource
          .buffered(metrics.index.activeContractsBufferSize, LedgerApiStreamsBufferSize)
      }
    }
  }

  override def lookupActiveContract(
      forParties: Set[Ref.Party],
      contractId: ContractId,
  )(implicit
      loggingContext: LoggingContextWithTrace
  ): Future[Option[FatContract]] =
    contractStore.lookupActiveContract(forParties, contractId)

  override def getUpdateBy(
      lookupKey: LookupKey,
      updateFormat: UpdateFormat[api.TemplatePartyFilter],
  )(implicit loggingContext: LoggingContextWithTrace): Future[Option[GetUpdateResponse]] = {
    val interfaceViewPackageUpgrade = createViewUpgradeMemoized
    val currentPackageMetadata = getPackageMetadataSnapshot(implicitly)
    checkUnknownIdentifiers(updateFormat, currentPackageMetadata).left
      .map(_.asGrpcError)
      .fold(
        Future.failed,
        _ => {
          buildInternalUpdateFormat(updateFormat, interfaceViewPackageUpgrade)(
            currentPackageMetadata
          ) match {
            case Some(internalUpdateFormat) =>
              updatesReader.lookupUpdateBy(lookupKey, internalUpdateFormat)
            case None => Future.successful(None)
          }
        },
      )
  }

  override def getEventsByContractId(
      contractId: ContractId,
      eventFormat: EventFormat[api.TemplatePartyFilter],
  )(implicit loggingContext: LoggingContextWithTrace): Future[GetEventsByContractIdResponse] = {
    val interfaceViewPackageUpgrade = createViewUpgradeMemoized
    val currentPackageMetadata = getPackageMetadataSnapshot(implicitly)
    checkUnknownIdentifiers(eventFormat, currentPackageMetadata).left
      .map(_.asGrpcError)
      .fold(
        Future.failed,
        _ =>
          ledgerDao.eventsReader.getEventsByContractId(
            contractId = contractId,
            internalEventFormatO = templatePartyEventFormatProjection(
              eventFormat,
              currentPackageMetadata,
              interfaceViewPackageUpgrade,
            ),
          ),
      )
  }

  override def getParties(parties: Seq[Ref.Party])(implicit
      loggingContext: LoggingContextWithTrace
  ): Future[List[IndexerPartyDetails]] =
    ledgerDao.getParties(parties)

  override def listKnownParties(
      fromExcl: Option[Party],
      filterString: Option[String185],
      maxResults: Int,
      validAtEventSeqId: Option[Long],
  )(implicit
      loggingContext: LoggingContextWithTrace
  ): Future[IndexerKnownPartiesPage] =
    ledgerDao.listKnownParties(fromExcl, filterString, maxResults, validAtEventSeqId)

  override def prune(
      previousPruneUpToInclusive: Option[Offset],
      previousIncompleteReassignmentOffsets: Vector[Offset],
      pruneUpToInclusive: Offset,
      incompleteReassignmentOffsets: Vector[Offset],
  )(implicit
      loggingContext: LoggingContextWithTrace
  ): Future[Unit] = {
    pruneBuffers(pruneUpToInclusive)
    ledgerDao
      .prune(
        previousPruneUpToInclusive = previousPruneUpToInclusive,
        previousIncompleteReassignmentOffsets = previousIncompleteReassignmentOffsets,
        pruneUpToInclusive = pruneUpToInclusive,
        incompleteReassignmentOffsets = incompleteReassignmentOffsets,
      )
  }

  override def indexDbPrunedUpto(implicit
      loggingContext: LoggingContextWithTrace
  ): Future[Option[Offset]] =
    ledgerDao.indexDbPrunedUpTo

  override def isPruningInProgress: Boolean = ledgerDao.isPruningInProgress

  override def currentLedgerEnd(): Option[LedgerEnd] = ledgerEndCache()

  override def highestOffsetBeforeOrFirstAt(
      synchronizerId: SynchronizerId,
      recordTime: CantonTimestamp,
  )(implicit
      loggingContext: LoggingContextWithTrace
  ): Future[Option[Offset]] =
    ledgerDao.updateReader
      .highestOffsetBeforeOrFirstAt(synchronizerId, recordTime)

  override def hostedParties(
      filter: IndexerHostedPartyFilter,
      validAt: Offset,
      fromExcl: Option[Ref.Party],
      limit: Option[Int],
      continuationChecksum: PageTokenUtils.Checksum,
  )(implicit
      loggingContext: LoggingContextWithTrace
  ): Source[GetHostedPartiesResponse, NotUsed] =
    ledgerDao.hostedParties(filter, validAt, fromExcl, limit, continuationChecksum)

  private def between[A](
      startExclusive: Option[Offset],
      endInclusive: Option[Offset],
  )(f: (Option[Offset], Option[Offset]) => Source[A, NotUsed])(implicit
      loggingContext: LoggingContextWithTrace
  ): Source[A, NotUsed] =
    Source.single(startExclusive).flatMapConcat { begin =>
      endInclusive
        .map(off => Source.single(Some(off)))
        .getOrElse(Source.single(None))
        .flatMapConcat {
          case Some(end) if begin.contains(end) =>
            Source.empty
          case Some(end) if begin > Some(end) =>
            Source.failed(
              RequestValidationErrors.OffsetOutOfRange
                .Reject(
                  s"End offset ${end.unwrap} is before begin offset ${begin.fold(0L)(_.unwrap)}."
                )(ErrorLoggingContext(logger, loggingContext))
                .asGrpcError
            )
          case endOpt: Option[Offset] =>
            f(begin, endOpt)
        }
    }

  private def shutdownError(implicit
      loggingContext: LoggingContextWithTrace
  ): PartialFunction[scala.Throwable, scala.Throwable] = { case _: DispatcherIsClosedException =>
    toGrpcError
  }

  private def toGrpcError(implicit
      loggingContext: LoggingContextWithTrace
  ): StatusRuntimeException =
    CommonErrors.ServiceNotRunning
      .Reject("Index Service")(ErrorLoggingContext(logger, loggingContext))
      .asGrpcError

  override def lookupContractState(contractId: ContractId)(implicit
      loggingContext: LoggingContextWithTrace
  ): Future[ContractState] =
    contractStore.lookupContractState(contractId)

  override def lookupMaximumLedgerTimeAfterInterpretation(ids: Set[ContractId])(implicit
      loggingContext: LoggingContextWithTrace
  ): Future[MaximumLedgerTime] =
    maximumLedgerTimeService.lookupMaximumLedgerTimeAfterInterpretation(ids)

  override def latestPrunedOffset()(implicit
      loggingContext: LoggingContextWithTrace
  ): Future[Option[Offset]] =
    ledgerDao.indexDbPrunedUpTo

  private def updatesPageAscendingOrder(getUpdatesPageRequest: GetUpdatesPageRequest)(implicit
      loggingContext: LoggingContextWithTrace
  ): Future[GetUpdatesPageResponse] = {
    val isFirstPageOfAscendingDynamicLowerBound =
      getUpdatesPageRequest.startExclusive.isEmpty && getUpdatesPageRequest.continueStreamFromIncl.isEmpty
    val limit =
      if (isFirstPageOfAscendingDynamicLowerBound) { // special case for the first page of ascending with dynamic bound
        ((getUpdatesPageRequest.maxPageSize + 1) * updateServiceConfig.ascendingFirstPageDynamicBoundOverfetch.unwrap).ceil.toInt
      } else {
        getUpdatesPageRequest.maxPageSize + 1
      }

    implicit val ec: ExecutionContext = executionContext

    val ledgerEndBeforeFetch = currentLedgerEnd().map(_.lastOffset)
    for {
      calculatedBeginExclusive <- getUpdatesPageRequest.continueStreamFromIncl
        .map(_.decrement)
        .orElse(getUpdatesPageRequest.startExclusive) match {
        case Some(beginExclOffset) => Future.successful(beginExclOffset)
        case None => ledgerDao.indexDbPrunedUpTo // Dynamic bound and first page
      }
      calculatedEndInclusive: Option[Offset] = getUpdatesPageRequest.endInclusive.orElse(
        ledgerEndBeforeFetch
      )
      transactions <-
        fetchTransactionsWithEmptyRangeSupport(
          getUpdatesPageRequest = getUpdatesPageRequest,
          limit = limit,
          calculatedBeginExclusive = calculatedBeginExclusive,
          calculatedEndInclusive = calculatedEndInclusive,
          skipPruningChecks = isFirstPageOfAscendingDynamicLowerBound,
        )
      pruningOffsetAfterFetch <- ledgerDao.indexDbPrunedUpTo
    } yield {
      processAscendingPageData(
        getUpdatesPageRequest = getUpdatesPageRequest,
        loggingContext = loggingContext,
        isFirstPageOfAscendingDynamicLowerBound = isFirstPageOfAscendingDynamicLowerBound,
        limit = limit,
        calculatedBeginExclusive = calculatedBeginExclusive,
        calculatedEndInclusive = calculatedEndInclusive,
        transactions = transactions,
        pruningOffsetAfterFetch = pruningOffsetAfterFetch,
        logger = logger,
      )
    }
  }

  private def updatesPageDescendingOrder(
      getUpdatesPageRequest: GetUpdatesPageRequest
  )(implicit
      loggingContext: LoggingContextWithTrace
  ): Future[GetUpdatesPageResponse] = {
    val limit: Int = getUpdatesPageRequest.maxPageSize + 1

    implicit val ec: ExecutionContext = executionContext
    for {
      pruningOffsetBeforeFetch <- ledgerDao.indexDbPrunedUpTo
      ledgerEndBeforeFetch = currentLedgerEnd().map(_.lastOffset)
      calculatedBeginExclusive: Option[Offset] = getUpdatesPageRequest.startExclusive.getOrElse(
        pruningOffsetBeforeFetch
      )
      calculatedEndInclusive: Option[Offset] = getUpdatesPageRequest.continueStreamFromIncl.orElse(
        getUpdatesPageRequest.endInclusive.orElse(ledgerEndBeforeFetch)
      )
      transactions <- fetchTransactionsWithEmptyRangeSupport(
        getUpdatesPageRequest = getUpdatesPageRequest,
        limit = limit,
        calculatedBeginExclusive = calculatedBeginExclusive,
        calculatedEndInclusive = calculatedEndInclusive,
        skipPruningChecks =
          getUpdatesPageRequest.startExclusive.isEmpty, // With  strict bound we'll fail inside this function when interfering with pruning
      )
      pruningOffsetAfterFetch <- ledgerDao.indexDbPrunedUpTo
    } yield {
      val trimmedTransactions =
        (getUpdatesPageRequest.startExclusive, pruningOffsetAfterFetch) match {
          case (None, Some(pruningOffet)) =>
            transactions.takeWhile(u =>
              updatesToOffset(u) > pruningOffet
            ) // Only if both: dunamic bound and ledger already pruned we need to check if we fetched something before pruning bound
          case _ => transactions
        }
      if (trimmedTransactions.lengthIs == getUpdatesPageRequest.maxPageSize + 1) { // There is still at least one element in the next page
        GetUpdatesPageResponse(
          updates = trimmedTransactions.take(getUpdatesPageRequest.maxPageSize),
          lowestPageOffsetExclusive =
            updatesToOffset(trimmedTransactions(getUpdatesPageRequest.maxPageSize)).unwrap,
          highestPageOffsetInclusive = calculatedEndInclusive.fold(0L)(_.unwrap),
          nextPageToken = Some(
            UpdatesPageToken(
              lowestPageOffsetExclusive =
                Some(updatesToOffset(trimmedTransactions(getUpdatesPageRequest.maxPageSize))),
              highestPageOffsetInclusive = calculatedEndInclusive,
              participantIdChecksum = getUpdatesPageRequest.participantChecksum,
              requestChecksum = getUpdatesPageRequest.requestChecksum,
            ).toOpaqueByteString
          ),
        )
      } else {
        GetUpdatesPageResponse(
          updates = trimmedTransactions,
          lowestPageOffsetExclusive = getUpdatesPageRequest.startExclusive
            .getOrElse(pruningOffsetAfterFetch)
            .fold(0L)(
              _.unwrap
            ), // With strict bound we return the bound. With dynamic bound we return pruning offset. Falback to before ledger start if neither is set.
          highestPageOffsetInclusive = calculatedEndInclusive.fold(0L)(_.unwrap),
          nextPageToken = None,
        )
      }
    }
  }

  private def fetchTransactionsWithEmptyRangeSupport(
      getUpdatesPageRequest: GetUpdatesPageRequest,
      limit: Int,
      calculatedBeginExclusive: Option[Offset],
      calculatedEndInclusive: Option[Offset],
      skipPruningChecks: Boolean,
  )(implicit
      loggingContext: LoggingContextWithTrace
  ): Future[Seq[GetUpdateResponse]] = {
    val interfaceViewPackageUpgrade = createViewUpgradeMemoized
    val contextualizedErrorLogger = ErrorLoggingContext(logger, loggingContext)
    val beginInclusive = calculatedBeginExclusive.fold(Offset.firstOffset)(_.increment)
    withValidatedUpdateFormatFuture(
      getUpdatesPageRequest.updateFormat,
      getPackageMetadataSnapshot(contextualizedErrorLogger),
    )(
      (
        calculatedEndInclusive.filter(_ >= beginInclusive) match {
          case None => Future.successful(Seq.empty)
          case Some(endInclusive) =>
            Spans.setCurrentSpanAttribute(SpanAttribute.OffsetFrom, beginInclusive.toDecimalString)
            Spans.setCurrentSpanAttribute(SpanAttribute.OffsetTo, endInclusive.toDecimalString)
            Source
              .future(
                buildInternalUpdateFormat(
                  getUpdatesPageRequest.updateFormat,
                  interfaceViewPackageUpgrade,
                  lapiContractStore,
                )(executionContext, errorLoggingContext)
              )
              .mapConcat(
                _(getPackageMetadataSnapshot(contextualizedErrorLogger))(
                  contextualizedErrorLogger
                ).toList
              )
              .flatMapConcat(format =>
                updatesReader
                  .getUpdates(
                    offsetRange = OffsetRange(beginInclusive, endInclusive),
                    internalUpdateFormat = format,
                    descendingOrder = getUpdatesPageRequest.descendingOrder,
                    skipPruningChecks = skipPruningChecks,
                    limit = Some(limit),
                  )
              )
              .collect { case (_, ProtoUpdate(Some(response), _)) => response }
              .runWith(Sink.seq)(materializer)
        }
      )
    )
  }

  def updatesPage(
      getUpdatesPageRequest: GetUpdatesPageRequest
  )(implicit
      loggingContext: LoggingContextWithTrace
  ): Future[GetUpdatesPageResponse] =
    if (getUpdatesPageRequest.descendingOrder) {
      updatesPageDescendingOrder(getUpdatesPageRequest)
    } else {
      updatesPageAscendingOrder(getUpdatesPageRequest)
    }

  private def createViewUpgradeMemoized(implicit
      loggingContextWithTrace: LoggingContextWithTrace
  ): InterfaceViewPackageUpgrade = {
    val memoizedSelection =
      TrieMap.empty[(Identifier, Ref.PackageName), Future[Either[Status, Ref.PackageId]]]
    val contextualizedErrorLogger = ErrorLoggingContext(logger, loggingContextWithTrace)
    implicit val directExecutionContextImplicit: ExecutionContext = directExecutionContext

    def handlePreferredPackageVersionError(
        computeUpgradeResult: Try[Either[String, Ref.PackageId]],
        packageName: Ref.PackageName,
    ): Try[Either[Status, PackageId]] =
      computeUpgradeResult
        .map(
          _.left.map(reason =>
            LedgerApiErrors.NoVettedInterfaceImplementationPackage
              .Reject(packageName, reason)
              .asGrpcStatus
          )
        )
        .recoverWith { case sre: StatusRuntimeException =>
          DecodedCantonError
            .fromStatusRuntimeException(sre)
            .fold(
              errorCodeDecodeFailure => {
                logger.warn(s"Could not decode error: $errorCodeDecodeFailure")
                Failure(sre)
              },
              decodedError =>
                // TODO(#25385): Make the NotConnectedToAnySynchronizer error available to this module
                //               and use its reference code id directly instead of the String representation
                if (decodedError.code.id == "NOT_CONNECTED_TO_ANY_SYNCHRONIZER") {
                  Success(Left(InterfaceViewUpgradeFailureWrapper(decodedError).asGrpcStatus))
                } else Failure(sre),
            )
        }

    def computeUpgradeViewPackage(
        packageName: Ref.PackageName,
        packageIdsWithInterfaceInstance: Set[Ref.PackageId],
    )(implicit
        loggingContextWithTrace: LoggingContextWithTrace
    ): Future[Either[Status, Ref.PackageId]] =
      getPreferredPackages(
        packageName,
        packageIdsWithInterfaceInstance,
        "Package-ids with interface instances for the requested interface",
        loggingContextWithTrace,
      ).asGrpcFuture
        .transform(handlePreferredPackageVersionError(_, packageName))

    // Computes the package-id for up/downgrading the interface instance used for computing an interface view.
    // The selection picks the highest-versioned vetted package-id for the package name of the original create event.
    // For performance reasons, the result is memoized for the entire lifetime of a stream / query
    (interfaceId: Identifier, originalCreateTemplate: Identifier) => {
      val packageMetadataSnapshot = getPackageMetadataSnapshot(contextualizedErrorLogger)
      val packageIdVersionMap = packageMetadataSnapshot.packageIdVersionMap

      packageIdVersionMap
        .get(originalCreateTemplate.packageId)
        .map { case (name, _version) => Future.successful(name) }
        .getOrElse(
          // Expectation is that all the callers are Ledger API-internal
          // and have implicitly or explicitly validated that the requested package-id is known
          // (i.e. it is in the packageIdVersionMap)
          Future.failed(
            LedgerApiErrors.InternalError
              .Generic(
                s"PackageId ${originalCreateTemplate.packageId} not found in the packageIdVersionMap ($packageIdVersionMap)"
              )
              .asGrpcError
          )
        )
        .flatMap { packageName =>
          val directImplementationsOfInterface =
            packageMetadataSnapshot.interfacesImplementedBy.getOrElse(interfaceId, Set.empty)
          memoizedSelection
            .getOrElseUpdate(
              interfaceId -> packageName,
              computeUpgradeViewPackage(
                packageName = packageName,
                // Used to filter down the candidate package-ids for upgrade that actually implement the interface
                // to ensure that the interface view can be computed.
                // If no direct implementations are vetted, the view computation fails with NO_VETTED_INTERFACE_IMPLEMENTATION_PACKAGE
                packageIdsWithInterfaceInstance = directImplementationsOfInterface.map(_.packageId),
              ),
            )
            .map(result =>
              result.map(upgradedViewPackageId =>
                originalCreateTemplate.copy(pkg = upgradedViewPackageId)
              )
            )
        }
    }
  }

  override def lookupContractKey(
      readers: Set[Party],
      key: Key,
      pageToken: Option[Long],
      limit: Int,
  )(implicit loggingContext: LoggingContextWithTrace): Future[ContractKeyPage] =
    contractStore.lookupContractKey(readers, key, pageToken, limit)
}

object IndexServiceImpl {

  trait InterfaceViewPackageUpgrade {

    /** Computes an optimal package-id of the ``originalCreateTemplate`` interface instance that's
      * used for rendering a view for interface ``interfaceId``.
      *
      * @param interfaceId
      *   The interface-id of the view being requested
      * @param representativeCreateTemplate
      *   The template-id of the contract's representative package
      *
      * @return
      *   the identifier for the ``originalCreateTemplate`` with the package-id adjusted to the
      *   selection result
      */
    def upgrade(
        interfaceId: Identifier,
        representativeCreateTemplate: Identifier,
    ): Future[Either[Status, Identifier]]
  }

  private[index] def checkUnknownIdentifiers(
      apiEventFormat: EventFormat[FilterType],
      metadata: PackageMetadata,
  )(implicit
      contextualizedErrorLogger: ErrorLoggingContext
  ): Either[DamlErrorWithDefiniteAnswer, Unit] = {
    val unknownPackageNames = Set.newBuilder[Ref.PackageName]
    val packageNamesWithNoTemplatesForQualifiedNameBuilder =
      Set.newBuilder[(Ref.PackageName, Ref.QualifiedName)]
    val packageNamesWithNoInterfacesForQualifiedNameBuilder =
      Set.newBuilder[(Ref.PackageName, Ref.QualifiedName)]

    def checkNameTypeConRef(
        knownIds: Set[Identifier],
        handleUnknownIdForPkgName: ((Ref.PackageName, Ref.QualifiedName)) => Unit,
        handleUnknownPkgName: Ref.PackageName => Unit,
    )(nameTypeConRef: NameTypeConRef): Unit = {
      val packageName = nameTypeConRef.pkg.name
      metadata.packageNameMap.get(packageName) match {
        case Some(PackageResolution(_, allPackageIdsForName))
            if !allPackageIdsForName.view
              .map(Ref.Identifier(_, nameTypeConRef.qualifiedName))
              .exists(knownIds) =>
          handleUnknownIdForPkgName(packageName -> nameTypeConRef.qualifiedName)
        case None => handleUnknownPkgName(packageName)
        case _ => ()
      }
    }

    apiEventFormat.filter match {
      case TemplatePartyFilter(filtersByParty, filtersForAnyParty) => {
        val cumulativeFilters = filtersByParty.iterator.map(
          _._2
        ) ++ filtersForAnyParty.iterator

        cumulativeFilters.foreach {
          case CumulativeFilter(templateFilters, interfaceFilters, _wildcardFilters) =>
            templateFilters.iterator
              .map(_.templateTypeRef)
              .foreach(
                checkNameTypeConRef(
                  metadata.templates,
                  packageNamesWithNoTemplatesForQualifiedNameBuilder += _,
                  unknownPackageNames += _,
                )
              )
            interfaceFilters.iterator
              .map(_.interfaceTypeRef)
              .foreach(
                checkNameTypeConRef(
                  metadata.interfaces,
                  packageNamesWithNoInterfacesForQualifiedNameBuilder += _,
                  unknownPackageNames += _,
                )
              )
        }

      }
      case api.ContractIdFilter(_, _, _, includeInterfaceViews) =>
        includeInterfaceViews
          .foreach(
            checkNameTypeConRef(
              metadata.interfaces,
              packageNamesWithNoInterfacesForQualifiedNameBuilder += _,
              unknownPackageNames += _,
            )
          )

    }

    val packageNames = unknownPackageNames.result()
    val packageNamesWithNoTemplatesForQualifiedName =
      packageNamesWithNoTemplatesForQualifiedNameBuilder.result()
    val packageNamesWithNoInterfacesForQualifiedName =
      packageNamesWithNoInterfacesForQualifiedNameBuilder.result()

    for {
      _ <- Either.cond(
        packageNames.isEmpty,
        (),
        RequestValidationErrors.NotFound.PackageNamesNotFound.Reject(packageNames),
      )
      _ <- Either.cond(
        packageNamesWithNoTemplatesForQualifiedName.isEmpty,
        (),
        RequestValidationErrors.NotFound.NoTemplatesForPackageNameAndQualifiedName.Reject(
          packageNamesWithNoTemplatesForQualifiedName
        ),
      )
      _ <- Either.cond(
        packageNamesWithNoInterfacesForQualifiedName.isEmpty,
        (),
        RequestValidationErrors.NotFound.NoInterfaceForPackageNameAndQualifiedName.Reject(
          packageNamesWithNoInterfacesForQualifiedName
        ),
      )
    } yield ()
  }

  private[index] def checkUnknownIdentifiers(
      apiUpdateFormat: UpdateFormat[FilterType],
      metadata: PackageMetadata,
  )(implicit
      contextualizedErrorLogger: ErrorLoggingContext
  ): Either[DamlErrorWithDefiniteAnswer, Unit] = for {
    _ <- apiUpdateFormat.includeTransactions
      .map(transactionFormat => checkUnknownIdentifiers(transactionFormat.eventFormat, metadata))
      .getOrElse(Right(()))
    _ <- apiUpdateFormat.includeReassignments
      .map(checkUnknownIdentifiers(_, metadata))
      .getOrElse(Right(()))
  } yield ()

  private[index] def foldToSource[A](
      either: Either[StatusRuntimeException, Source[A, NotUsed]]
  ): Source[A, NotUsed] = either.fold(Source.failed, identity)

  private[index] def validateUpdateFormat(
      apiUpdateFormat: UpdateFormat[FilterType],
      metadata: PackageMetadata,
  )(implicit errorLogger: ErrorLoggingContext): Either[StatusRuntimeException, Unit] =
    checkUnknownIdentifiers(apiUpdateFormat, metadata)(errorLogger).left
      .map(_.asGrpcError)

  private[index] def withValidatedUpdateFormatSource[T](
      apiUpdateFormat: UpdateFormat[FilterType],
      metadata: PackageMetadata,
  )(
      source: => Source[T, NotUsed]
  )(implicit errorLogger: ErrorLoggingContext): Source[T, NotUsed] =
    foldToSource(
      for {
        _ <- validateUpdateFormat(apiUpdateFormat, metadata)
      } yield source
    )

  private[index] def withValidatedUpdateFormatFuture[T](
      apiUpdateFormat: UpdateFormat[FilterType],
      metadata: PackageMetadata,
  )(
      future: => Future[T]
  )(implicit errorLogger: ErrorLoggingContext): Future[T] =
    (for {
      _ <- validateUpdateFormat(apiUpdateFormat, metadata)
    } yield future).fold(Future.failed, identity)

  private[index] def validatedAcsActiveAtOffset[T](
      activeAt: Option[Offset],
      ledgerEnd: Option[Offset],
  )(implicit errorLogger: ErrorLoggingContext): Either[StatusRuntimeException, Unit] =
    Either.cond(
      activeAt <= ledgerEnd,
      (),
      RequestValidationErrors.OffsetAfterLedgerEnd
        .Reject(
          offsetType = "active_at_offset",
          requestedOffset = activeAt.fold(0L)(_.unwrap),
          ledgerEnd = ledgerEnd.fold(0L)(_.unwrap),
        )
        .asGrpcError,
    )

  @SuppressWarnings(Array("org.wartremover.warts.Null", "org.wartremover.warts.Var"))
  private[index] def memoizedInternalUpdateFormat(
      getPackageMetadataSnapshot: ErrorLoggingContext => PackageMetadata,
      calculateInternalUpdateFormat: PackageMetadata => ErrorLoggingContext => Option[
        InternalUpdateFormat
      ],
  )(implicit
      contextualizedErrorLogger: ErrorLoggingContext
  ): () => Option[InternalUpdateFormat] = {
    @volatile var metadata: PackageMetadata = null
    @volatile var internalUpdateFormat: Option[InternalUpdateFormat] = None

    () =>
      val currentMetadata = getPackageMetadataSnapshot(contextualizedErrorLogger)
      if (metadata ne currentMetadata) {
        metadata = currentMetadata
        internalUpdateFormat = calculateInternalUpdateFormat(metadata)(contextualizedErrorLogger)
      }
      internalUpdateFormat
  }

  private def buildInternalUpdateFormat(
      updateFormat: UpdateFormat[api.TemplatePartyFilter],
      interfaceViewPackageUpgrade: InterfaceViewPackageUpgrade,
  )(
      metadata: PackageMetadata
  )(implicit
      contextualizedErrorLogger: ErrorLoggingContext
  ): Option[InternalUpdateFormat] = {
    val internalTransactionFormat = updateFormat.includeTransactions.flatMap(transactionFormat =>
      templatePartyEventFormatProjection(
        eventFormat = transactionFormat.eventFormat,
        metadata = metadata,
        interfaceViewPackageUpgrade = interfaceViewPackageUpgrade,
      ).map(internalEventFormat =>
        InternalTransactionFormat(
          internalEventFormat = internalEventFormat,
          transactionShape = transactionFormat.transactionShape,
        )
      )
    )
    val reassignmentsInternalEventFormat = updateFormat.includeReassignments.flatMap(eventFormat =>
      templatePartyEventFormatProjection(
        eventFormat = eventFormat,
        metadata = metadata,
        interfaceViewPackageUpgrade = interfaceViewPackageUpgrade,
      )
    )

    val topologyEvents = updateFormat.includeTopologyEvents

    if (
      (internalTransactionFormat.isEmpty &&
      reassignmentsInternalEventFormat.isEmpty &&
      topologyEvents.isEmpty &&
      updateFormat.includeAcsCommitments.isEmpty)
    )
      None
    else
      Some(
        InternalUpdateFormat(
          includeTransactions = internalTransactionFormat,
          includeReassignments = reassignmentsInternalEventFormat,
          includeTopologyEvents = topologyEvents,
          includeAcsCommitments = updateFormat.includeAcsCommitments,
        )
      )
  }

  private def buildInternalUpdateFormat(
      updateFormat: UpdateFormat[FilterType],
      interfaceViewPackageUpgrade: InterfaceViewPackageUpgrade,
      contractStore: LedgerApiContractStore,
  )(implicit
      executionContext: ExecutionContext,
      errorLoggingContext: ErrorLoggingContext,
  ): Future[PackageMetadata => ErrorLoggingContext => Option[InternalUpdateFormat]] =
    lookupInternalContractIds(updateFormat, contractStore).map(
      updateFormatProjection(updateFormat, interfaceViewPackageUpgrade, _)
    )

  /** The only asynchronous step of computing the internal formats: resolves all the contract ids of
    * the contract filters of the given event formats with a single lookup.
    */
  private def lookupInternalContractIds(
      updateFormat: UpdateFormat[FilterType],
      lapiContractStore: LedgerApiContractStore,
  )(implicit contextualizedErrorLogger: ErrorLoggingContext): Future[Map[ContractId, Long]] = {

    val contractIds = updateFormat match {
      case contractIdFormat: ContractIdUpdateFormat =>
        (contractIdFormat.includeTransactions.map(_.eventFormat).toList ++
          contractIdFormat.includeReassignments.toList)
          .flatMap(_.filter.contractIds)
          .toSet
      case _: TemplatePartyUpdateFormat => Set.empty[ContractId]
    }
    if (contractIds.isEmpty) Future.successful(Map.empty)
    else
      lapiContractStore.lookupBatchedInternalIdsNonReadThrough(contractIds)(
        contextualizedErrorLogger.traceContext
      )
  }

  private def eventFormatProjection(
      eventFormat: EventFormat[FilterType],
      metadata: PackageMetadata,
      interfaceViewPackageUpgrade: InterfaceViewPackageUpgrade,
      internalContractIds: Map[ContractId, Long],
  )(implicit contextualizedErrorLogger: ErrorLoggingContext): Option[InternalEventFormat] =
    eventFormat.filter match {
      case (templatePatyFilter: api.TemplatePartyFilter) =>
        templatePartyEventFormatProjection(
          EventFormat(templatePatyFilter, eventFormat.verbose),
          metadata,
          interfaceViewPackageUpgrade,
        )
      case (contractIdFilter: api.ContractIdFilter) =>
        contractIdEventFormatProjection(
          EventFormat(contractIdFilter, eventFormat.verbose),
          metadata,
          interfaceViewPackageUpgrade,
          internalContractIds,
        )
    }

  private[index] def updateFormatProjection(
      updateFormat: UpdateFormat[FilterType],
      interfaceViewPackageUpgrade: InterfaceViewPackageUpgrade,
      contractIds: Map[ContractId, Long],
  )(
      metadata: PackageMetadata
  )(contextualizedErrorLogger: ErrorLoggingContext): Option[InternalUpdateFormat] = {
    implicit val errorLogger: ErrorLoggingContext = contextualizedErrorLogger
    lazy val internalTransactionFormat =
      updateFormat.includeTransactions.flatMap(transactionFormat =>
        eventFormatProjection(
          eventFormat = transactionFormat.eventFormat,
          metadata = metadata,
          interfaceViewPackageUpgrade = interfaceViewPackageUpgrade,
          contractIds,
        ).map(internalEventFormat =>
          InternalTransactionFormat(
            internalEventFormat = internalEventFormat,
            transactionShape = transactionFormat.transactionShape,
          )
        )
      )
    lazy val reassignmentsInternalEventFormat =
      updateFormat.includeReassignments.flatMap(eventFormat =>
        eventFormatProjection(
          eventFormat = eventFormat,
          metadata = metadata,
          interfaceViewPackageUpgrade = interfaceViewPackageUpgrade,
          contractIds,
        )
      )

    val topologyEvents = updateFormat.includeTopologyEvents
    val noContractIdResolved = updateFormat match {
      case contractIdFormat: api.ContractIdUpdateFormat =>
        (contractIdFormat.includeTransactions.nonEmpty ||
          contractIdFormat.includeReassignments.nonEmpty) && contractIds.isEmpty
      case _: TemplatePartyUpdateFormat => false
    }
    if (
      noContractIdResolved ||
      (internalTransactionFormat.isEmpty &&
        reassignmentsInternalEventFormat.isEmpty &&
        topologyEvents.isEmpty &&
        updateFormat.includeAcsCommitments.isEmpty)
    )
      None
    else
      Some(
        InternalUpdateFormat(
          includeTransactions = internalTransactionFormat,
          includeReassignments = reassignmentsInternalEventFormat,
          includeTopologyEvents = topologyEvents,
          includeAcsCommitments = updateFormat.includeAcsCommitments,
        )
      )
  }

  private def templatePartyEventFormatProjection(
      eventFormat: EventFormat[TemplatePartyFilter],
      metadata: PackageMetadata,
      interfaceViewPackageUpgrade: InterfaceViewPackageUpgrade,
  )(implicit contextualizedErrorLogger: ErrorLoggingContext): Option[InternalEventFormat] = {
    val templateFilter: Map[NameTypeConRef, Option[Set[Party]]] =
      IndexServiceImpl.templateFilter(metadata, eventFormat.filter)
    val templateWildcardFilter: Option[Set[Party]] =
      IndexServiceImpl.wildcardFilter(eventFormat.filter)
    if (
      templateFilter.isEmpty && templateWildcardFilter.fold(false)(
        _.isEmpty
      )
    ) {
      None
    } else {
      val eventProjectionProperties = EventProjectionProperties(
        eventFormat = eventFormat,
        interfaceImplementedBy =
          interfaceId => interfacesImplementedByWithUpgrades(metadata, interfaceId),
        resolveTypeConRef = metadata.resolveTypeConRef,
        interfaceViewPackageUpgrade = interfaceViewPackageUpgrade,
      )
      Some(
        InternalEventFormat(
          eventFilter = platform.TemplatePartyFilter(
            relation = templateFilter,
            templateWildcardParties = templateWildcardFilter,
          ),
          eventProjectionProperties = eventProjectionProperties,
        )
      )
    }
  }

  private def contractIdEventFormatProjection(
      eventFormat: EventFormat[api.ContractIdFilter],
      metadata: PackageMetadata,
      interfaceViewPackageUpgrade: InterfaceViewPackageUpgrade,
      internalContractIds: Map[ContractId, Long],
  )(implicit contextualizedErrorLogger: ErrorLoggingContext): Option[InternalEventFormat] = {
    val eventProjectionProperties = EventProjectionProperties(
      eventFormat = eventFormat,
      interfaceImplementedBy =
        interfaceId => interfacesImplementedByWithUpgrades(metadata, interfaceId),
      resolveTypeConRef = metadata.resolveTypeConRef,
      interfaceViewPackageUpgrade = interfaceViewPackageUpgrade,
    )
    val contractIdFilter = ContractIdEventFilter(
      contractIds = internalContractIds.view
        .filterKeys(eventFormat.filter.contractIds)
        .toSet
        .toMap,
      readAsParty = eventFormat.filter.readAsParty.map(_.toSet),
    )
    Some(
      InternalEventFormat(
        eventFilter = contractIdFilter,
        eventProjectionProperties = eventProjectionProperties,
      )
    )
  }

  // TODO(#25385): Unit test coverage
  private def interfacesImplementedByWithUpgrades(
      metadata: PackageMetadata,
      interfaceId: FullIdentifier,
  )(implicit contextualizedErrorLogger: ErrorLoggingContext): Set[FullIdentifier] =
    metadata.interfacesImplementedBy.getOrElse(interfaceId.toIdentifier, Set.empty).flatMap {
      originalInterfaceImplementation =>
        val packageIdVersionMap = metadata.packageIdVersionMap
        val (packageName, _packageVersion) =
          packageIdVersionMap.getOrElse(
            originalInterfaceImplementation.packageId,
            // The original implementation template-id is extracted from the package metadata
            // hence its package name must be present in the packageIdVersionMap
            throw LedgerApiErrors.InternalError
              .Generic(
                s"Package-name missing for original implementor package-id ${originalInterfaceImplementation.packageId} from packageIdVersionMap: $packageIdVersionMap"
              )
              .asGrpcError,
          )
        metadata
          .resolveTypeConRef(
            Ref.NameTypeConRef(
              Ref.PackageRef.Name(packageName),
              originalInterfaceImplementation.qualifiedName,
            )
          )
    }

  private def templateIds(
      metadata: PackageMetadata,
      cumulativeFilter: CumulativeFilter,
  )(implicit contextualizedErrorLogger: ErrorLoggingContext): Set[NameTypeConRef] = {
    val fromInterfacesDefs = cumulativeFilter.interfaceFilters.view
      .map(_.interfaceTypeRef)
      .flatMap(metadata.resolveTypeConRef)
      .flatMap(interfacesImplementedByWithUpgrades(metadata, _).view)
      .map(_.toNameTypeConRef)
      .toSet

    val fromTemplateDefs = cumulativeFilter.templateFilters.view
      .map(_.templateTypeRef)
      .flatMap(metadata.resolveTypeConRef)
      .map(_.toNameTypeConRef)

    fromInterfacesDefs ++ fromTemplateDefs
  }

  private[index] def templateFilter(
      metadata: PackageMetadata,
      eventFormat: TemplatePartyFilter,
  )(implicit
      contextualizedErrorLogger: ErrorLoggingContext
  ): Map[NameTypeConRef, Option[Set[Party]]] = {
    val templatesFilterByParty =
      eventFormat.filtersByParty.view.foldLeft(Map.empty[NameTypeConRef, Option[Set[Party]]]) {
        case (acc, (party, cumulativeFilter)) =>
          templateIds(metadata, cumulativeFilter).foldLeft(acc) { case (acc, templateId) =>
            val updatedPartySet = acc.getOrElse(templateId, Some(Set.empty[Party])).map(_ + party)
            acc.updated(templateId, updatedPartySet)
          }
      }

    // templates filter for all the parties
    val templatesFilterForAnyParty: Map[NameTypeConRef, Option[Set[Party]]] =
      eventFormat.filtersForAnyParty
        .fold(Set.empty[NameTypeConRef])(templateIds(metadata, _))
        .map((_, None))
        .toMap

    // a filter for a specific template that is defined for any party will prevail the filters
    // defined for specific parties
    templatesFilterByParty ++ templatesFilterForAnyParty

  }

  // template-wildcard for the parties or party-wildcards of the filter given
  private[index] def wildcardFilter(
      eventFormat: TemplatePartyFilter
  ): Option[Set[Party]] = {
    val emptyFiltersMessage =
      "Found transaction filter with both template and interface filters being empty, but the" +
        "request should have already been rejected in validation"
    eventFormat.filtersForAnyParty match {
      case Some(CumulativeFilter(_, _, templateWildcardFilter))
          if templateWildcardFilter.isDefined =>
        None // party-wildcard
      case Some(
            CumulativeFilter(templateIds, interfaceFilters, templateWildcardFilter)
          ) if templateIds.isEmpty && interfaceFilters.isEmpty && templateWildcardFilter.isEmpty =>
        throw new RuntimeException(emptyFiltersMessage)
      case _ =>
        Some(eventFormat.filtersByParty.view.collect {
          case (party, CumulativeFilter(_, _, templateWildcardFilter))
              if templateWildcardFilter.isDefined =>
            party
          case (
                _party,
                CumulativeFilter(templateIds, interfaceFilters, templateWildcardFilter),
              )
              if templateIds.isEmpty && interfaceFilters.isEmpty && templateWildcardFilter.isEmpty =>
            throw new RuntimeException(emptyFiltersMessage)
        }.toSet)
    }
  }

  // adds a RangeBegin message exactly before the original elements
  // and a RangeEnd message exactly after the original elements
  // the decorators are added along with the offset they are referring to
  // the decorators' offsets are both inclusive
  private[index] def rangeDecorator[T](
      startInclusive: Offset,
      endInclusive: Offset,
  ): Flow[(Offset, T), (Offset, Carrier[T]), NotUsed] =
    Flow[(Offset, T)]
      .map[(Offset, Carrier[T])] { case (off, elem) =>
        (off, Element(elem))
      }
      .prepend(
        Source.single((startInclusive, RangeBegin))
      )
      .concat(Source.single((endInclusive, RangeEnd)))

  def injectCheckpoints[T](
      fetchOffsetCheckpoint: () => Option[OffsetCheckpoint],
      responseFromCheckpoint: OffsetCheckpoint => T,
      startExclusive: Option[Offset],
  ): Flow[(Offset, Carrier[T]), (Offset, T), NotUsed] =
    Flow[(Offset, Carrier[T])]
      .statefulMap[
        (Option[OffsetCheckpoint], Option[OffsetCheckpoint], Option[(Offset, Carrier[T])]),
        Seq[(Offset, T)],
      ](create = () => (None, None, None))(
        f = { case ((lastFetchedCheckpointO, lastStreamedCheckpointO, processedElemO), elem) =>
          elem match {
            // range begin received
            case (startInclusive, RangeBegin) =>
              val fetchedCheckpointO = fetchOffsetCheckpoint()
              // we allow checkpoints that predate the current range only for RangeBegin to allow checkpoints
              // that arrived delayed
              val response =
                if (fetchedCheckpointO != lastStreamedCheckpointO)
                  fetchedCheckpointO.collect {
                    case c: OffsetCheckpoint
                        if Some(c.offset) == startInclusive.decrement
                          && Option(c.offset) >= processedElemO.map(_._1) =>
                      (c.offset, responseFromCheckpoint(c))
                  }.toList
                else Seq.empty
              val streamedCheckpointO =
                if (response.nonEmpty) fetchedCheckpointO else lastStreamedCheckpointO
              val relevantCheckpointO = fetchedCheckpointO.collect {
                case c: OffsetCheckpoint if c.offset >= startInclusive => c
              }
              ((relevantCheckpointO, streamedCheckpointO, Some(elem)), response)
            // regular element received
            case (currentOffset, Element(currElem)) =>
              val prepend = lastFetchedCheckpointO.collect {
                case c: OffsetCheckpoint if c.offset < currentOffset =>
                  (c.offset, responseFromCheckpoint(c))
              }
              val responses = prepend.toList :+ (currentOffset, currElem)
              val newCheckpointO =
                lastFetchedCheckpointO.collect { case c: OffsetCheckpoint if prepend.isEmpty => c }
              val streamedCheckpointO =
                if (prepend.nonEmpty) lastFetchedCheckpointO else lastStreamedCheckpointO
              ((newCheckpointO, streamedCheckpointO, Some(elem)), responses)
            // range end indicator received
            case (endInclusive, RangeEnd) =>
              val responses = lastFetchedCheckpointO.collect {
                case c: OffsetCheckpoint if c.offset <= endInclusive =>
                  (c.offset, responseFromCheckpoint(c))
              }.toList
              val newCheckpointO =
                lastFetchedCheckpointO.collect {
                  case c: OffsetCheckpoint if responses.isEmpty => c
                }
              val streamedCheckpointO =
                if (responses.nonEmpty) lastFetchedCheckpointO else lastStreamedCheckpointO
              ((newCheckpointO, streamedCheckpointO, Some(elem)), responses)
            case (_, Timeout) =>
              val relevantCheckpointO = fetchOffsetCheckpoint().collect {
                case c: OffsetCheckpoint
                    if lastStreamedCheckpointO.fold(true)(_.offset < c.offset) &&
                      // check that we are not in the middle of a range or no elements have been processed (either
                      // because we are polling elements at ledger end or because Timeout arrived before any other element)
                      processedElemO
                        .fold(startExclusive == Option(c.offset))(e =>
                          e._2.isRangeEnd && e._1 == c.offset
                        ) =>
                  c
              }
              val response =
                relevantCheckpointO
                  .map(c => (c.offset, responseFromCheckpoint(c)))
                  .toList
              (
                (
                  relevantCheckpointO.orElse(lastFetchedCheckpointO),
                  relevantCheckpointO.orElse(lastStreamedCheckpointO),
                  processedElemO,
                ),
                response,
              )
          }
        },
        onComplete = _ => None,
      )
      .mapConcat(identity)

  sealed abstract class Carrier[+T] {
    def isRangeEnd: Boolean = false
    def isTimeout: Boolean = false
  }

  final case object RangeBegin extends Carrier[Nothing]
  final case object RangeEnd extends Carrier[Nothing] {
    override def isRangeEnd: Boolean = true
  }
  final case class Element[T](element: T) extends Carrier[T]
  final case object Timeout extends Carrier[Nothing] {
    override def isTimeout: Boolean = true
  }

  private def updatesResponse(
      offsetCheckpoint: OffsetCheckpoint
  ): UpdatesResponse =
    UpdatesResponse.ProtoUpdates(
      Some(GetUpdatesResponse.defaultInstance.withOffsetCheckpoint(offsetCheckpoint.toApi)),
      synchronizerParametersResponse = None,
    )

  private def completionsResponse(
      offsetCheckpoint: OffsetCheckpoint
  ): CompletionStreamResponse =
    CompletionStreamResponse.defaultInstance.withOffsetCheckpoint(offsetCheckpoint.toApi)

  private def updatesToOffset(getUpdateResponse: GetUpdateResponse): Offset =
    getUpdateResponse.update match {
      case Update.Empty =>
        throw new IllegalStateException("Empty update not expected at this point of pipeline")
      case Update.Transaction(value) => Offset.tryFromLong(value.offset)
      case Update.Reassignment(value) => Offset.tryFromLong(value.offset)
      case Update.TopologyTransaction(value) => Offset.tryFromLong(value.offset)
    }

  def processAscendingPageData(
      getUpdatesPageRequest: GetUpdatesPageRequest,
      loggingContext: LoggingContextWithTrace,
      isFirstPageOfAscendingDynamicLowerBound: Boolean,
      limit: Int,
      calculatedBeginExclusive: Option[Offset],
      calculatedEndInclusive: Option[Offset],
      transactions: Seq[GetUpdateResponse],
      pruningOffsetAfterFetch: Option[Offset],
      logger: TracedLogger,
  ): GetUpdatesPageResponse =
    pruningOffsetAfterFetch match {
      case Some(pruningOffset) if isFirstPageOfAscendingDynamicLowerBound =>
        lazy val trimmedTransactions =
          transactions.dropWhile(r => pruningOffset >= updatesToOffset(r))
        val fetchedEnoughForFirstPage =
          calculatedEndInclusive.exists(
            _ < pruningOffset
          ) // Trivial exclusion -- no overlap with pruning
            || transactions.sizeIs < limit // Fetched up to calculatedEndInclusive -- if page is shorter it's the last page, so OK.
            || trimmedTransactions.lengthIs >= getUpdatesPageRequest.maxPageSize + 1 // Non-trivial case where we need to look into transactions

        if (fetchedEnoughForFirstPage) {
          buildAscendingPage(
            getUpdatesPageRequest = getUpdatesPageRequest,
            calculatedBeginExclusive = pruningOffsetAfterFetch,
            calculatedEndInclusive = calculatedEndInclusive,
            transactions = trimmedTransactions,
          )
        } else {
          throw RequestValidationErrors.ParticipantPrunedDataAccessed
            .Reject(
              cause =
                "Pruning offset moves faster than participant is able to generate page. You may want to tweak page size or ask the node administrator to increase ascending_first_page_dynamic_bound_overfetch config setting.",
              earliestOffset =
                pruningOffset.unwrap, // If we are here pruning offset definitely exists
            )(
              ErrorLoggingContext(logger, loggingContext)
            )
            .asGrpcError
        }
      case _ =>
        buildAscendingPage(
          getUpdatesPageRequest = getUpdatesPageRequest,
          calculatedBeginExclusive = calculatedBeginExclusive,
          calculatedEndInclusive = calculatedEndInclusive,
          transactions = transactions,
        )
    }

  private def buildAscendingPage(
      getUpdatesPageRequest: GetUpdatesPageRequest,
      calculatedBeginExclusive: Option[Offset],
      calculatedEndInclusive: Option[Offset],
      transactions: Seq[GetUpdateResponse],
  ): GetUpdatesPageResponse =
    if (transactions.lengthIs >= getUpdatesPageRequest.maxPageSize + 1) { // Full page (note: it may be larger than maxPageSize+1 due to overfetch for the first page)
      GetUpdatesPageResponse(
        updates = transactions.take(getUpdatesPageRequest.maxPageSize),
        lowestPageOffsetExclusive = calculatedBeginExclusive.fold(0L)(_.unwrap),
        highestPageOffsetInclusive =
          updatesToOffset(transactions(getUpdatesPageRequest.maxPageSize)).unwrap - 1,
        nextPageToken = Some(
          UpdatesPageToken(
            lowestPageOffsetExclusive = calculatedBeginExclusive,
            highestPageOffsetInclusive =
              updatesToOffset(transactions(getUpdatesPageRequest.maxPageSize)).decrement,
            participantIdChecksum = getUpdatesPageRequest.participantChecksum,
            requestChecksum = getUpdatesPageRequest.requestChecksum,
          ).toOpaqueByteString
        ),
      )
    } else { // Last page or ledger end with dynamic bound
      GetUpdatesPageResponse(
        updates = transactions,
        lowestPageOffsetExclusive = calculatedBeginExclusive.fold(0L)(_.unwrap),
        highestPageOffsetInclusive = calculatedEndInclusive.fold(0L)(_.unwrap),
        nextPageToken = getUpdatesPageRequest.endInclusive match {
          case Some(_) => None
          case None =>
            Some(
              UpdatesPageToken(
                lowestPageOffsetExclusive = calculatedBeginExclusive,
                highestPageOffsetInclusive = calculatedEndInclusive,
                participantIdChecksum = getUpdatesPageRequest.participantChecksum,
                requestChecksum = getUpdatesPageRequest.requestChecksum,
              ).toOpaqueByteString
            )
        },
      )
    }
}
