// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.mempool

import com.digitalasset.canton.config.RequireTypes.PositiveInt

import scala.concurrent.duration.FiniteDuration

final case class MempoolModuleConfig(
    maxQueueSize: Int,
    maxQueueBytes: PositiveInt,
    minRequestsInBatch: Short,
    maxBatchCreationInterval: FiniteDuration,
    checkTags: Boolean = true,
)
