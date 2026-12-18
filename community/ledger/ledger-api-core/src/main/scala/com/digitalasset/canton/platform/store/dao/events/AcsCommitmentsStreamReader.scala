// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.store.dao.events

import com.digitalasset.canton.data.Offset
import com.digitalasset.canton.ledger.participant.state.index.IndexUpdateService.{
  ReceivedAcsCommitment,
  UpdateResponse,
}
import com.digitalasset.canton.logging.LoggingContextWithTrace.implicitExtractTraceContext
import com.digitalasset.canton.logging.{LoggingContextWithTrace, NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.metrics.LedgerApiServerMetrics
import com.digitalasset.canton.platform.store.backend.EventStorageBackend.RawAcsCommitment
import com.digitalasset.canton.platform.store.backend.EventStorageBackend.SequentialIdBatch.Ids
import com.digitalasset.canton.platform.store.backend.{Conversions, EventStorageBackend}
import com.digitalasset.canton.platform.store.dao.events.AcsCommitmentsStreamReader.AcsCommitmentsStreamQueryParams
import com.digitalasset.canton.platform.store.dao.{DbDispatcher, PaginatingAsyncStream}
import com.digitalasset.canton.platform.store.utils.{
  ConcurrencyLimiter,
  QueueBasedConcurrencyLimiter,
}
import com.digitalasset.canton.topology.SynchronizerId
import com.digitalasset.canton.util.PekkoUtil.syntax.*
import com.google.protobuf.ByteString
import org.apache.pekko.NotUsed
import org.apache.pekko.stream.Attributes
import org.apache.pekko.stream.scaladsl.Source

import scala.concurrent.ExecutionContext

class AcsCommitmentsStreamReader(
    globalIdQueriesLimiter: ConcurrencyLimiter,
    globalPayloadQueriesLimiter: ConcurrencyLimiter,
    dbDispatcher: DbDispatcher,
    queryValidRange: QueryValidRange,
    eventStorageBackend: EventStorageBackend,
    metrics: LedgerApiServerMetrics,
    val loggerFactory: NamedLoggerFactory,
)(implicit executionContext: ExecutionContext)
    extends NamedLogging {

  private val paginatingAsyncStream = new PaginatingAsyncStream(loggerFactory)

  private val dbMetrics = metrics.index.db

  def streamAcsCommitments(
      params: AcsCommitmentsStreamQueryParams
  )(implicit
      loggingContext: LoggingContextWithTrace
  ): Source[(Offset, UpdateResponse.AcsCommitment), NotUsed] = {

    val idQueriesLimiter =
      new QueueBasedConcurrencyLimiter(params.maxParallelIdQueries, executionContext)

    val ids: Source[Iterable[Long], NotUsed] =
      paginatingAsyncStream
        .streamIdsFromSeekPaginationWithoutIdFilter(
          idStreamName = s"Event IDs for ACS commitments for synchronizer ${params.synchronizerId}",
          idPageSizing = params.idPageSizing,
          idPageBufferSize = params.maxPagesPerIdPagesBuffer,
          initialEventSeqIdRange = params.queryRange.eventSeqIdRange,
          descendingOrder = params.descendingOrder,
        )(eventStorageBackend.fetchAcsCommitmentIds(params.synchronizerId))(
          executeIdQuery = f =>
            idQueriesLimiter.execute {
              globalIdQueriesLimiter.execute {
                dbDispatcher
                  .executeSql(dbMetrics.acsCommitmentsStream.fetchAcsCommitmentIds)(f)
              }
            }
        )
        .batchNForMaxConcurrency(
          maxBatchSize = params.maxPayloadsPerPayloadsPage,
          maxBatchCount = params.maxParallelPayloadQueries + 1,
        )

    // Pekko requires for this buffer's size to be a power of two.
    val inputBufferSize = Utils.largestSmallerOrEqualPowerOfTwo(params.maxParallelPayloadQueries)
    val offsetRange = params.queryRange.offsetRange
    ids.async
      .addAttributes(Attributes.inputBuffer(initial = inputBufferSize, max = inputBufferSize))
      .mapAsync(params.maxParallelPayloadQueries)(ids =>
        params.payloadQueriesLimiter
          .execute {
            globalPayloadQueriesLimiter.execute {
              queryValidRange.withRangeNotPruned(
                offsetRange = offsetRange,
                errorPruning = (prunedOffset: Offset) =>
                  s"ACS commitments request for $offsetRange precedes pruned offset ${prunedOffset.unwrap}",
                errorLedgerEnd = (ledgerEndOffset: Option[Offset]) =>
                  s"ACS commitments request for $offsetRange is beyond ledger end offset ${ledgerEndOffset
                      .fold(0L)(_.unwrap)}",
              )(
                dbDispatcher.executeSql(dbMetrics.acsCommitmentsStream.fetchAcsCommitments)(
                  eventStorageBackend.fetchAcsCommitments(
                    eventSequentialIds = Ids(ids),
                    synchronizerId = params.synchronizerId,
                    descendingOrder = params.descendingOrder,
                  )
                )
              )
            }
          }
          .map(_.map(toUpdateResponse))
      )
      .mapConcat(identity)
  }

  private def toUpdateResponse(raw: RawAcsCommitment): (Offset, UpdateResponse.AcsCommitment) =
    raw.offset -> UpdateResponse.AcsCommitment(
      ReceivedAcsCommitment(
        offset = raw.offset,
        updateId = raw.updateId,
        synchronizerId = raw.synchronizerId,
        recordTime = raw.recordTime,
        payload = ByteString.copyFrom(raw.payload),
        traceContext = Conversions.traceContextFrom(noTracingLogger)(raw.traceContext),
      )
    )
}

object AcsCommitmentsStreamReader {

  final case class AcsCommitmentsStreamQueryParams(
      queryRange: EventsRange,
      synchronizerId: SynchronizerId,
      descendingOrder: Boolean,
      payloadQueriesLimiter: ConcurrencyLimiter,
      idPageSizing: IdPageSizing,
      maxParallelIdQueries: Int,
      maxPagesPerIdPagesBuffer: Int,
      maxPayloadsPerPayloadsPage: Int,
      maxParallelPayloadQueries: Int,
  )
}
