// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils

import cats.syntax.either.*
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.google.common.annotations.VisibleForTesting

import scala.collection.mutable
import scala.concurrent.duration.FiniteDuration

/** A utility class that suppresses recently used keys for a given duration. This class is not
  * thread-safe and should be used in a single-threaded context.
  */
class RecentKeySuppressor[Key](
    suppressionWindow: FiniteDuration,
    cleanUpPeriodOfUsage: PositiveInt,
    keyValid: Key => Boolean,
    currentTimeInNanon: () => Long = () => System.nanoTime(),
) {

  // The long is the time in nanoseconds when the key was last used.
  private val recentlyUsedKeys =
    mutable.Map.empty[Key, Long]

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private var usageCountSinceCleanup = 0

  def isSuppressed(key: Key): Boolean = {
    val now = currentTimeInNanon()
    maybeCleanupRecentlyUsedKeys(now)
    recentlyUsedKeys
      .get(key)
      .exists { previouslyUsedAt =>
        now < safeAddWithFallback(previouslyUsedAt, suppressionWindow.toNanos)(Long.MaxValue)
      }
  }

  def markKeyAsUsed(key: Key): Unit = {
    val now = currentTimeInNanon()
    recentlyUsedKeys.update(key, now)
  }

  private def safeAddWithFallback(a: Long, b: Long)(fallBack: Long): Long =
    Either
      .catchOnly[ArithmeticException](java.lang.Math.addExact(a, b))
      .getOrElse(fallBack)

  private def maybeCleanupRecentlyUsedKeys(now: Long): Unit = {
    usageCountSinceCleanup += 1
    if (usageCountSinceCleanup >= cleanUpPeriodOfUsage.value) {
      usageCountSinceCleanup = 0
      val staleCutoff = safeAddWithFallback(now, -suppressionWindow.toNanos)(0L)
      recentlyUsedKeys.filterInPlace { case (key, usedAt) =>
        usedAt >= staleCutoff && keyValid(key)
      }
    }
  }

  @VisibleForTesting
  def toMap: Map[Key, Long] =
    recentlyUsedKeys.toMap
}
