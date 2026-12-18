// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.store.dao

import com.digitalasset.canton.concurrent.DirectExecutionContext.directExecutionContext
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.platform.store.backend.EventStorageBackend.SequentialIdBatch.EventSeqIdRange
import com.digitalasset.canton.platform.store.dao.events.{IdPageSizing, Utils}
import com.digitalasset.canton.tracing.TraceContext
import org.apache.pekko.NotUsed
import org.apache.pekko.stream.OverflowStrategy
import org.apache.pekko.stream.scaladsl.Source

import java.sql.Connection
import scala.concurrent.Future

private[platform] class PaginatingAsyncStream(
    override protected val loggerFactory: NamedLoggerFactory
) extends NamedLogging {

  import PaginatingAsyncStream.*

  /** Concatenates the results of multiple asynchronous calls into a single [[Source]], passing the
    * last seen event's offset to the next iteration query, so it can continue reading events from
    * this point.
    *
    * This is to implement pagination based on generic offset. The main purpose of the pagination is
    * to break down large queries into smaller batches. The reason for this is that we are currently
    * using simple blocking JDBC APIs and a long-running stream would end up occupying a thread in
    * the DB pool, severely limiting the ability of keeping multiple, concurrent, long-running
    * streams while serving lookup calls.
    *
    * @param startFromOffset
    *   initial offset
    * @param getOffset
    *   function that returns the offset to continue from given the last element of a page, or
    *   `None` when the stream should terminate (e.g. the page ended at the requested upper bound)
    * @param query
    *   a function that fetches results starting from provided offset
    * @tparam Off
    *   the type of the offset
    * @tparam T
    *   the type of the items returned in each call
    */
  def streamFromSeekPagination[Off, T](startFromOffset: Off, getOffset: T => Option[Off])(
      query: Off => Future[Vector[T]]
  ): Source[T, NotUsed] =
    Source
      .unfoldAsync(Option(startFromOffset)) {
        case None =>
          Future.successful(None) // finished reading the whole thing
        case Some(offset) =>
          query(offset).map { result =>
            val nextPageOffset: Option[Off] = result.lastOption.flatMap(getOffset)
            Some((nextPageOffset, result))
          }(directExecutionContext)
      }
      .flatMapConcat(Source(_))

  def streamIdsFromSeekPaginationWithoutIdFilter(
      idStreamName: String,
      idPageSizing: IdPageSizing,
      idPageBufferSize: Int,
      initialEventSeqIdRange: EventSeqIdRange,
      descendingOrder: Boolean,
  )(
      fetchPageDbQuery: IdPageQuery
  )(
      executeIdQuery: (Connection => IdPage) => Future[IdPage]
  )(implicit
      traceContext: TraceContext
  ): Source[Long, NotUsed] = {
    assert(idPageBufferSize > 0)
    def fetchPageQuery(paginationInput: PaginationInput): Connection => IdPage =
      c =>
        Utils.wrapDbQuery(fetchPageDbQuery.fetchPage(c)) { result =>
          val limit = paginationInput.limit
          val range = paginationInput.fromTo.eventSeqIdRange
          val resultSize = result.ids.size
          s"ID query [$idStreamName] for next ID page returned: limit:$limit range:$range  #IDs:$resultSize"
        }(implicitly)(paginationInput)

    val initialFromTo = PaginationFromTo.of(
      eventSeqIdRange = initialEventSeqIdRange,
      descending = descendingOrder,
    )
    val initialState = IdPaginationState(
      fromIdInclusive = initialFromTo.fromInclusive,
      pageSize = idPageSizing.minPageSize,
      last = false,
    )
    Source
      .unfoldAsync[IdPaginationState, Vector[Long]](initialState) { state =>
        if (state.last) Future.successful(None)
        else
          executeIdQuery(
            fetchPageQuery(
              PaginationInput(
                fromTo = initialFromTo.withStartInclusive(state.fromIdInclusive),
                limit = state.pageSize,
              )
            )
          ).map(page =>
            page.ids.lastOption.map(last =>
              IdPaginationState(
                fromIdInclusive = nextFromInclusive(last, descendingOrder),
                pageSize = Math.min(state.pageSize * 4, idPageSizing.maxPageSize),
                last = page.lastPage,
              ) -> page.ids
            )
          )(directExecutionContext)
      }
      .buffer(idPageBufferSize, OverflowStrategy.backpressure)
      .mapConcat(identity)
  }

  def streamIdsFromSeekPaginationWithIdFilter(
      idStreamName: String,
      idPageSizing: IdPageSizing,
      idPageBufferSize: Int,
      initialEventSeqIdRange: EventSeqIdRange,
      descendingOrder: Boolean,
  )(
      fetchPageDbQuery: IdFilterPageQuery
  )(
      executeFetchBounds: (Connection => Option[IdPageBounds]) => Future[Option[IdPageBounds]],
      idFilterQueryParallelism: Int,
      executeFetchPage: (Connection => Vector[Long]) => Future[Vector[Long]],
  )(implicit
      traceContext: TraceContext
  ): Source[Long, NotUsed] = {
    assert(idPageBufferSize > 0)
    streamIdPagesFromSeekPaginationWithIdFilter(
      idStreamName = idStreamName,
      idPageSizing = idPageSizing,
      initialEventSeqIdRange = initialEventSeqIdRange,
      descendingOrder = descendingOrder,
    )(fetchPageDbQuery)(
      executeFetchBounds = executeFetchBounds,
      idFilterQueryParallelism = idFilterQueryParallelism,
      executeFetchPage = executeFetchPage,
    )
      .buffer(idPageBufferSize, OverflowStrategy.backpressure)
      .mapConcat(_._2)
  }

  def streamIdPagesFromSeekPaginationWithIdFilter(
      idStreamName: String,
      idPageSizing: IdPageSizing,
      initialEventSeqIdRange: EventSeqIdRange,
      descendingOrder: Boolean,
  )(
      fetchPageDbQuery: IdFilterPageQuery
  )(
      executeFetchBounds: (Connection => Option[IdPageBounds]) => Future[Option[IdPageBounds]],
      idFilterQueryParallelism: Int,
      executeFetchPage: (Connection => Vector[Long]) => Future[Vector[Long]],
  )(implicit
      traceContext: TraceContext
  ): Source[(PaginationInput, Vector[Long]), NotUsed] = {
    def fetchBoundsQuery(
        paginationInput: PaginationInput
    ): Connection => Option[IdPageBounds] =
      c =>
        Utils.wrapDbQuery(fetchPageDbQuery.fetchPageBounds(c)) { result =>
          val limit = paginationInput.limit
          val from = paginationInput.fromTo.fromInclusive
          val to = result.map(_.fromTo.toInclusive)
          s"ID query [$idStreamName] for next ID page bounds returned: limit:$limit from:$from to:$to"
        }(implicitly)(paginationInput)

    def fetchPageQuery(
        paginationFromTo: PaginationFromTo
    ): Connection => Vector[Long] =
      c =>
        Utils.wrapDbQuery(fetchPageDbQuery.fetchPage(c)) { result =>
          val range = paginationFromTo.eventSeqIdRange
          val resultSize = result.size
          s"ID query [$idStreamName] for next ID page returned: range:$range #IDs:$resultSize"
        }(implicitly)(paginationFromTo)

    val initialFromTo = PaginationFromTo.of(
      eventSeqIdRange = initialEventSeqIdRange,
      descending = descendingOrder,
    )
    val initialState = IdPaginationState(
      fromIdInclusive = initialFromTo.fromInclusive,
      pageSize = idPageSizing.minPageSize,
      last = false,
    )
    Source
      .unfoldAsync[IdPaginationState, PaginationInput](initialState) { state =>
        if (state.last) Future.successful(None)
        else {
          val fromTo = initialFromTo.withStartInclusive(state.fromIdInclusive)
          executeFetchBounds(
            fetchBoundsQuery(
              PaginationInput(
                fromTo = fromTo,
                limit = state.pageSize,
              )
            )
          ).map(
            _.map(pageBounds =>
              IdPaginationState(
                fromIdInclusive = nextFromInclusive(
                  pageBounds.fromTo.toInclusive,
                  descendingOrder,
                ),
                pageSize = Math.min(state.pageSize * 4, idPageSizing.maxPageSize),
                last = pageBounds.lastPage,
              ) -> PaginationInput(
                fromTo = pageBounds.fromTo,
                limit = state.pageSize,
              )
            )
          )(directExecutionContext)
        }
      }
      .mapAsync(idFilterQueryParallelism)(paginationInput =>
        executeFetchPage(
          fetchPageQuery(paginationInput.fromTo)
        ).map(paginationInput -> _)(directExecutionContext)
      )
  }
}

object PaginatingAsyncStream {

  final case class IdPaginationState(fromIdInclusive: Long, pageSize: Int, last: Boolean)

  private def nextFromInclusive(lastConsumedInclusive: Long, descending: Boolean): Long =
    if (descending) lastConsumedInclusive - 1 else lastConsumedInclusive + 1

  /** Describes the bounds for generating a paginated stream. The stream can be either ascending or
    * descending.
    *
    * @param eventSeqIdRange
    *   the event sequential id range to stream, always ascending regardless of the traversal
    *   direction. Use [[PaginationFromTo.fromInclusive]] and [[PaginationFromTo.toInclusive]] for
    *   the direction-aware bounds.
    * @param descending
    *   whether the stream is traversed from the highest to the lowest event sequential id.
    */
  final case class PaginationFromTo(
      eventSeqIdRange: EventSeqIdRange,
      descending: Boolean,
  ) {

    /** The first id to read in the traversal direction. */
    def fromInclusive: Long =
      if (descending) eventSeqIdRange.endInclusive else eventSeqIdRange.startInclusive

    /** The last id to read in the traversal direction. */
    def toInclusive: Long =
      if (descending) eventSeqIdRange.startInclusive else eventSeqIdRange.endInclusive

    def withStartInclusive(id: Long): PaginationFromTo =
      copy(eventSeqIdRange =
        if (descending) eventSeqIdRange.copy(endInclusive = id)
        else eventSeqIdRange.copy(startInclusive = id)
      )

    def withEndInclusive(id: Long): PaginationFromTo =
      copy(eventSeqIdRange =
        if (descending) eventSeqIdRange.copy(startInclusive = id)
        else eventSeqIdRange.copy(endInclusive = id)
      )
  }

  object PaginationFromTo {
    def ascending(eventSeqIdRange: EventSeqIdRange): PaginationFromTo =
      PaginationFromTo(eventSeqIdRange = eventSeqIdRange, descending = false)

    def descending(eventSeqIdRange: EventSeqIdRange): PaginationFromTo =
      PaginationFromTo(eventSeqIdRange = eventSeqIdRange, descending = true)

    def of(
        eventSeqIdRange: EventSeqIdRange,
        descending: Boolean,
    ): PaginationFromTo =
      if (descending)
        PaginationFromTo.descending(eventSeqIdRange)
      else
        ascending(eventSeqIdRange)
  }

  trait IdFilterPageQuery {
    def fetchPageBounds(connection: Connection)(input: PaginationInput): Option[IdPageBounds]
    def fetchPage(connection: Connection)(fromTo: PaginationFromTo): Vector[Long]
  }

  final case class IdPageBounds(
      fromTo: PaginationFromTo,
      lastPage: Boolean,
  )

  trait IdPageQuery {
    def fetchPage(connection: Connection)(input: PaginationInput): IdPage
  }

  final case class IdPage(
      ids: Vector[Long],
      lastPage: Boolean,
  )

  final case class PaginationInput(
      fromTo: PaginationFromTo,
      limit: Int,
  )
}
