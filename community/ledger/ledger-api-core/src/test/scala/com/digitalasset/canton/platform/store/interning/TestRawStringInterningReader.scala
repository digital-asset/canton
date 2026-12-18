// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.store.interning

import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.tracing.TraceContext

import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.Future

private[interning] class TestRawStringInterningReader(initialEntries: Seq[(Int, String)])
    extends RawStringInterningReader {
  private val entries: Map[String, Int] = initialEntries.map(_.swap).toMap
  private val recordedInternalIdLookups: AtomicReference[Vector[Set[String]]] =
    new AtomicReference(Vector.empty)
  private val recordedExternalStringLookups: AtomicReference[Vector[Set[Int]]] =
    new AtomicReference(Vector.empty)
  private val recordedEntryLoads: AtomicReference[Vector[(Int, Int)]] =
    new AtomicReference(Vector.empty)
  private val recordedRangeLoads: AtomicReference[Vector[(String, String)]] =
    new AtomicReference(Vector.empty)

  def internalIdLookups: Vector[Set[String]] = recordedInternalIdLookups.get()

  def externalStringLookups: Vector[Set[Int]] = recordedExternalStringLookups.get()

  // (fromIdExclusive, untilIdInclusive) of each loadStringInterningEntries call
  def entryLoads: Vector[(Int, Int)] = recordedEntryLoads.get()

  // (fromExclusive, toInclusive) of each loadStringInterningEntriesRange call
  def rangeLoads: Vector[(String, String)] = recordedRangeLoads.get()

  override def batchLookupInternalIds(rawStrings: Iterable[String])(implicit
      traceContext: TraceContext
  ): Future[Map[String, Int]] = {
    if (rawStrings.nonEmpty) recordedInternalIdLookups.updateAndGet(_ :+ rawStrings.toSet).discard
    Future.successful(rawStrings.view.flatMap(s => entries.get(s).map(s -> _)).toMap)
  }

  override def batchLookupExternalStrings(ids: Iterable[Int])(implicit
      traceContext: TraceContext
  ): Future[Map[Int, String]] = {
    if (ids.nonEmpty) recordedExternalStringLookups.updateAndGet(_ :+ ids.toSet).discard
    val idSet = ids.toSet
    Future.successful(entries.view.collect { case (s, id) if idSet(id) => id -> s }.toMap)
  }

  override def lastExternalStringInRange(prefix: String, fromExclusive: String, limit: Int)(implicit
      traceContext: TraceContext
  ): Future[Option[String]] =
    Future.successful(
      entries.keys
        .filter(s => s > fromExclusive && s.startsWith(prefix))
        .toVector
        .sorted
        .take(limit)
        .lastOption
    )

  override def loadStringInterningEntriesRange(fromExclusive: String, toInclusive: String)(implicit
      traceContext: TraceContext
  ): Future[Vector[(Int, String)]] = {
    recordedRangeLoads.updateAndGet(_ :+ (fromExclusive -> toInclusive)).discard
    Future.successful(
      entries
        .filter { case (s, _) => s > fromExclusive && s <= toInclusive }
        .toVector
        .sortBy { case (s, _) => s }
        .map(_.swap)
    )
  }

  override def loadStringInterningEntries(fromIdExclusive: Int, untilIdInclusive: Int)(implicit
      traceContext: TraceContext
  ): Future[Vector[(Int, String)]] = {
    recordedEntryLoads.updateAndGet(_ :+ (fromIdExclusive -> untilIdInclusive)).discard
    Future.successful(
      entries.view
        .map(_.swap)
        .filter { case (id, _) => id > fromIdExclusive && id <= untilIdInclusive }
        .toVector
        .sortBy(_._1)
    )
  }
}
