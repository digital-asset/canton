// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.store.interning

import com.digitalasset.canton.tracing.TraceContext

import scala.concurrent.Future

/** In-memory reader serving the loading methods of the persistence based reader over generated
  * entries, so that the benchmarks measure StringInterningImpl rather than a database.
  *
  * @param entries
  *   the entries ordered by id, the entry with id `i` at index `i - 1`
  */
class BenchmarkRawStringInterningReader(entries: Array[(Int, String)])
    extends RawStringInterningReader {

  // the entries ordered by their string, for the paged loading
  private val entriesByString: Array[(Int, String)] = entries.sortBy(_._2)

  // the index of the first entry whose string is greater than `fromExclusive`
  private def indexAfter(fromExclusive: String): Int = {
    @annotation.tailrec
    def search(low: Int, high: Int): Int =
      if (low >= high) low
      else {
        val middle = (low + high) >>> 1
        if (entriesByString(middle)._2 <= fromExclusive) search(middle + 1, high)
        else search(low, middle)
      }
    search(0, entriesByString.length)
  }

  override def loadStringInterningEntries(fromIdExclusive: Int, untilIdInclusive: Int)(implicit
      traceContext: TraceContext
  ): Future[Vector[(Int, String)]] =
    Future.successful(entries.slice(fromIdExclusive, untilIdInclusive).toVector)

  override def lastExternalStringInRange(prefix: String, fromExclusive: String, limit: Int)(implicit
      traceContext: TraceContext
  ): Future[Option[String]] =
    Future.successful {
      val from = indexAfter(fromExclusive)
      entriesByString.view
        .slice(from, from + limit)
        .takeWhile { case (_, string) => string.startsWith(prefix) }
        .lastOption
        .map(_._2)
    }

  override def loadStringInterningEntriesRange(fromExclusive: String, toInclusive: String)(implicit
      traceContext: TraceContext
  ): Future[Vector[(Int, String)]] =
    Future.successful(
      entriesByString.view
        .drop(indexAfter(fromExclusive))
        .takeWhile { case (_, string) => string <= toInclusive }
        .toVector
    )

  override def batchLookupInternalIds(rawStrings: Iterable[String])(implicit
      traceContext: TraceContext
  ): Future[Map[String, Int]] = notUsed("batchLookupInternalIds")

  override def batchLookupExternalStrings(ids: Iterable[Int])(implicit
      traceContext: TraceContext
  ): Future[Map[Int, String]] = notUsed("batchLookupExternalStrings")

  private def notUsed[A](method: String): Future[A] =
    Future.failed(new UnsupportedOperationException(s"$method is not used by the benchmarks"))
}
