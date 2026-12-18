// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.store.cache

import com.daml.metrics.CacheMetrics
import com.daml.metrics.api.MetricHandle.Counter
import com.daml.metrics.api.noop.NoOpTimer
import com.daml.metrics.api.testing.InMemoryMetricsFactory
import com.daml.metrics.api.testing.InMemoryMetricsFactory.InMemoryCounter
import com.daml.metrics.api.{MetricInfo, MetricName, MetricQualification}
import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.caching.SizedCache
import com.digitalasset.canton.concurrent.DirectExecutionContext
import org.scalatest.Ignore
import org.scalatest.wordspec.AnyWordSpec

import java.util.concurrent.atomic.AtomicLong
import scala.util.Random

/** Benchmark showing how caching contract deactivations affects [[StateCache]] hit rates.
  *
  * This benchmark justifies a design decision taken in the contract state cache write-back policy:
  * archived contracts are not written back, which improves the cache's hit rate in scenarios with
  * infrequent fetches of archived contracts. Such scenarios are deemed the common case in practice.
  *
  * Note: In the participant node implementation, archivals are still cached on read-throughs to
  * also cater for scenarios where archived contracts are read frequently.
  *
  * '''Benchmark scenario''' The benchmark evaluates a series of (potentially contending) simple
  * contract command lifecycles on the Ledger API:
  *   - On each time step Tx, contract C(Tx) is created and makes its way into the cache
  *   - After delay S time steps, at Tx + S, N competing commands (N >= 1.0) use C(Tx), in order:
  *     - `active_reads = max(1.0, N / 2)` commands read the contract as active. At least one, to
  *       ensure an active read happens before any archived reads
  *     - contract C(Tx) is archived (one command wins)
  *     - the remaining `archived_reads = N - active_reads` commands read the contract as archived
  *   - The number of contracts CN cycled must be greater than the cache size L and delay S
  *
  * Output (hit rate over all reads):
  * {{{
  *  N       delay   cache archived  invalidate archived
  *  1.0     1       44.4%           100.0%
  *  1.0     20      12.8%           100.0%
  *  1.0     400     0.0%            26.4%
  *  1.1     1       51.1%           90.6%
  *  1.1     20      20.4%           90.6%
  *  1.1     400     9.4%            18.5%
  *  2.0     1       80.1%           50.0%
  *  2.0     20      56.5%           50.0%
  *  2.0     400     50.0%           0.0%
  *  4.0     1       94.2%           75.0%
  *  4.0     20      78.2%           75.0%
  *  4.0     400     75.0%           50.0%
  * }}}
  *
  * where
  *   - N = the number of competing commands archiving the same contract
  *   - delay = the number of time steps between contract creation and its archival
  *   - cache archived = the hit rate when caching archived contracts
  *   - invalidate archived = the hit rate when invalidating on archive (the improvement this
  *     benchmark justifies)
  *
  * Conclusion:
  *   - Cache invalidation on contract archival significantly improves the overall hit rate when the
  *     number of archived reads is small (e.g. 90.6% vs 51.1% for a delay of 1 and N = 1.1). This
  *     means the archive happens on the next command or after a few other contract creations, a
  *     usual Daml workflow pattern.
  *   - Caching archived contracts wins when archived reads are frequent (N >= 2), as the first
  *     archived read of each contract misses after invalidation.
  *   - When the delay exceeds the cache size (400 in our case), both policies hit rarely on active
  *     reads.
  */
@Ignore
class StateCacheHitRatioSpec extends AnyWordSpec with BaseTest {

  // Direct EC so that eviction runs inline and the cache never exceeds its size
  private implicit val ec: DirectExecutionContext = DirectExecutionContext.directExecutionContext

  private val cacheSize = 100L
  private val contracts = 1000

  "StateCache hit ratio benchmark" should {
    "compare caching archives vs invalidating on archive" in {
      println("N\tdelay\tcache archived\tinvalidate archived")

      for {
        commands <- Seq(1.0, 1.1, 2.0, 4.0)
        delay <- Seq(1, 20, 400)
      } {
        def rate(invalidateOnArchive: Boolean) =
          f"${measureHitRate(invalidateOnArchive, delay, commands) * 100}%.1f%%"
        println(s"$commands\t$delay\t${rate(false)}\t\t${rate(true)}")
      }
    }
  }

  private def measureHitRate(
      invalidateOnArchive: Boolean,
      delay: Int,
      commands: Double,
  ): Double = {
    val env = new CacheTestEnv
    import env.*

    val random = new Random(0)
    val seqIdx = new AtomicLong(0L)
    def put(key: String, value: String): Unit =
      stateCache.putBatch(seqIdx.incrementAndGet(), Map(key -> value), invalidations = Set.empty)

    // Reads `key` `avgReads` times on average. On a miss, simulates the read-through
    def read(key: String, expected: String, avgReads: Double): Unit = {
      def doRead(): Unit =
        stateCache.get(key) match {
          case Some(value) => value shouldBe expected
          case None => put(key, expected)
        }

      val fullReads = avgReads.toInt
      (1 to fullReads).foreach(_ => doRead())
      if (random.nextDouble() < avgReads - fullReads) doRead()
    }

    (1 to contracts + delay).foreach { step =>
      if (step <= contracts) put(s"key-$step", "active")

      val i = step - delay
      if (i >= 1 && i <= contracts) {
        val key = s"key-$i"

        // 'delay' steps later, we simulate consuming exercise(s):
        // roughly half of the reads are active (but at least one)
        val activeReads = Math.max(1.0, commands / 2.0)
        read(key, "active", activeReads)

        // The contract is archived once (one command wins)
        if (invalidateOnArchive)
          stateCache.putBatch(seqIdx.incrementAndGet(), Map.empty, invalidations = Set(key))
        else put(key, "archived")

        // The rest of the contended reads are for archived contracts
        val archivedReads = commands - activeReads
        read(key, "archived", archivedReads)
      }
    }

    def count(counter: Counter): Double =
      counter.asInstanceOf[InMemoryCounter].markers.values.map(_.get()).sum.toDouble
    val hits = count(metrics.hitCount)
    hits / (hits + count(metrics.missCount))
  }

  private class CacheTestEnv {
    val metrics = new CacheMetrics("benchmark", new InMemoryMetricsFactory)
    val stateCache = StateCache[String, String](
      initialCacheEventSeqIdIndex = 0L,
      emptyLedgerState = "",
      cache = SizedCache.from[String, String](SizedCache.Configuration(cacheSize), metrics),
      registerUpdateTimer =
        NoOpTimer(MetricInfo(MetricName("state_update"), "", MetricQualification.Debug)),
      loggerFactory = loggerFactory,
    )
  }
}
