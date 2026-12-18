// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.config

import com.digitalasset.canton.config.RequireTypes.PositiveInt

/** String interning configuration.
  *
  * @param initializationParallelism
  *   Number of parallel queries that load the string interning entries of a domain during
  *   initialization.
  * @param initializationMaxBatchSize
  *   Maximum number of string interning entries of a domain loaded by a single query during
  *   initialization.
  * @param batchLoadingThreshold
  *   Number of string interning ids to load above which the entries are loaded per domain in
  *   batches. Up to this number they are loaded by a single query.
  */
final case class StringInterningConfig(
    initializationParallelism: PositiveInt = StringInterningConfig.DefaultInitializationParallelism,
    initializationMaxBatchSize: PositiveInt =
      StringInterningConfig.DefaultInitializationMaxBatchSize,
    batchLoadingThreshold: PositiveInt = StringInterningConfig.DefaultBatchLoadingThreshold,
)
object StringInterningConfig {
  val DefaultInitializationParallelism: PositiveInt = PositiveInt.tryCreate(3)
  val DefaultInitializationMaxBatchSize: PositiveInt = PositiveInt.tryCreate(20)
  val DefaultBatchLoadingThreshold: PositiveInt = PositiveInt.tryCreate(10)
}
