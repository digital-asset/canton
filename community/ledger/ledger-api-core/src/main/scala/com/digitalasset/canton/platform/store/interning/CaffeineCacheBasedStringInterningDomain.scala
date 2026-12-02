// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.store.interning

import com.daml.metrics.CacheMetrics
import com.digitalasset.canton.caching.ScaffeineCache
import com.digitalasset.canton.config.CacheConfigWithSizeOnly
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.tracing.TraceContext
import com.github.blemale.scaffeine.Cache

import scala.collection.mutable
import scala.concurrent.{ExecutionContext, Future}

class CaffeineCacheBasedStringInterningDomain[T](
    override val to: String => T,
    override val from: T => String,
    override val prefix: String,
    cacheConfigToInternal: CacheConfigWithSizeOnly,
    cacheMetricsToInternal: CacheMetrics,
    cacheConfigToExternal: CacheConfigWithSizeOnly,
    cacheMetricsToExternal: CacheMetrics,
    stringInterningReader: RawStringInterningReader,
    override val loggerFactory: NamedLoggerFactory,
)(implicit executionContext: ExecutionContext)
    extends CachedStringInterningDomainInt[T]
    with NamedLogging {
  private val toExternal: Cache[Int, T] = ScaffeineCache.build(
    cache = cacheConfigToExternal.buildScaffeine(loggerFactory),
    metrics = Some(cacheMetricsToExternal),
  )
  private val toInternal: Cache[T, Int] = ScaffeineCache.build(
    cache = cacheConfigToInternal.buildScaffeine(loggerFactory),
    metrics = Some(cacheMetricsToInternal),
  )

  override val initializationRequired: Boolean = false

  override def add(id: Int, t: T): Unit = {
    toExternal.put(id, t).discard
    toInternal.put(t, id).discard
  }

  override def resetTo(id: Int): Unit = {
    toExternal.invalidateAll()
    toExternal.cleanUp()
    toInternal.invalidateAll()
    toInternal.cleanUp()
  }

  override def internalizeIfPresent(t: T): Option[Int] = toInternal.getIfPresent(t)
  override def externalizeIfPresent(id: Int): Option[T] = toExternal.getIfPresent(id)

  override val unsafe: AsyncStringInterningAccessor[String] =
    new AsyncStringInterningAccessor[String] {
      override def internalizeAsync(t: String)(implicit
          traceContext: TraceContext
      ): Future[Option[Int]] =
        CaffeineCacheBasedStringInterningDomain.this.internalizeAsync(to(t))

      override def internalizeManyAsync(
          ts: Iterable[String]
      )(implicit traceContext: TraceContext): Future[Map[String, Int]] =
        CaffeineCacheBasedStringInterningDomain.this
          .internalizeManyAsync(ts.map(to))
          .map(_.map { case (key, value) => from(key) -> value })

      override def externalizeAsync(
          id: Int
      )(implicit traceContext: TraceContext): Future[Option[String]] =
        CaffeineCacheBasedStringInterningDomain.this
          .externalizeAsync(id)
          .map(_.map(from))

      override def externalizeManyAsync(
          ids: Iterable[Int]
      )(implicit traceContext: TraceContext): Future[Map[Int, String]] =
        CaffeineCacheBasedStringInterningDomain.this
          .externalizeManyAsync(ids)
          .map(_.map { case (key, value) => key -> from(value) })
    }

  override def internalizeAsync(t: T)(implicit traceContext: TraceContext): Future[Option[Int]] =
    internalizeManyAsync(List(t)).map(_.get(t))

  override def internalizeManyAsync(
      ts: Iterable[T]
  )(implicit traceContext: TraceContext): Future[Map[T, Int]] = {
    val (resolvedFromCache, missing) = ts
      .partitionMap(t =>
        internalizeIfPresent(t) match {
          case Some(id) => Left(t -> id)
          case None => Right(t)
        }
      )
    stringInterningReader
      .batchLookupInternalIds(missing.view.map(toPrefixed))
      .map { found =>
        val resolvedFromDatabase = found.flatMap { case (key, value) =>
          fromPrefixed(key).map(_ -> value)
        }
        // read-through
        resolvedFromDatabase.foreach { case (t, id) => add(id, t) }
        resolvedFromDatabase ++ resolvedFromCache
      }
  }

  override def externalizeAsync(id: Int)(implicit traceContext: TraceContext): Future[Option[T]] =
    externalizeManyAsync(List(id)).map(_.get(id))

  override def externalizeManyAsync(
      ids: Iterable[Int]
  )(implicit traceContext: TraceContext): Future[Map[Int, T]] = {
    val (resolvedFromCache, missing) = ids
      .partitionMap(id =>
        externalizeIfPresent(id) match {
          case Some(t) => Left(id -> t)
          case None => Right(id)
        }
      )
    stringInterningReader
      .batchLookupExternalStrings(missing)
      .map { found =>
        val resolvedFromDatabase = found.flatMap { case (key, value) =>
          fromPrefixed(value).map(key -> _)
        }
        // read-through
        resolvedFromDatabase.foreach { case (id, t) => add(id, t) }
        resolvedFromDatabase ++ resolvedFromCache
      }
  }
}

class CacheBasedStringInternalizingBuilderDomain[T](
    domain: CachedStringInterningDomainInt[T],
    unknownRawStrings: mutable.HashSet[String],
    readyForLookup: () => Boolean,
) extends StringInternalizingBuilderDomainInt[T] {
  private val lookupTable: mutable.HashMap[T, Int] = mutable.HashMap.empty

  override def add(t: T): Unit = {
    assert(!readyForLookup())
    domain.internalizeIfPresent(t) match {
      case Some(id) =>
        if (!lookupTable.contains(t)) {
          lookupTable.put(t, id).discard
        }

      case None =>
        val rawString = domain.toPrefixed(t)
        if (!unknownRawStrings.contains(rawString)) {
          unknownRawStrings.add(rawString).discard
        }
    }
  }

  override def resolvedRawString(id: Int, rawString: String): Unit = {
    assert(!readyForLookup())
    domain.fromPrefixed(rawString).foreach { t =>
      // read-through always to increase recency
      domain.add(id, t)
      if (!lookupTable.contains(t)) {
        lookupTable.put(t, id).discard
      }
    }
  }

  override def lookup(t: T): Int = {
    assert(readyForLookup())
    lookupTable(t)
  }

  override def lookupIfExists(t: T): Option[Int] = {
    assert(unknownRawStrings.isEmpty)
    lookupTable.get(t)
  }
}

class CacheBasedStringExternalizingBuilderDomain[T](
    domain: CachedStringInterningDomainInt[T],
    unknownIds: mutable.HashSet[Int],
    readyForLookup: () => Boolean,
) extends StringExternalizingBuilderDomainInt[T] {
  private val lookupTable: mutable.HashMap[Int, T] = mutable.HashMap.empty

  override def add(id: Int): Unit = {
    assert(!readyForLookup())
    domain.externalizeIfPresent(id) match {
      case Some(t) =>
        if (!lookupTable.contains(id)) {
          lookupTable.put(id, t).discard
        }

      case None =>
        if (!unknownIds.contains(id)) {
          unknownIds.add(id).discard
        }
    }
  }

  override def resolvedRawString(id: Int, rawString: String): Unit = {
    assert(!readyForLookup())
    domain.fromPrefixed(rawString).foreach { t =>
      // read-through always to increase recency
      domain.add(id, t)
      if (!lookupTable.contains(id)) {
        lookupTable.put(id, t).discard
      }
    }
  }

  override def lookup(id: Int): T = {
    assert(readyForLookup())
    lookupTable(id)
  }
}
