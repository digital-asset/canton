// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.admin.inspection

import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.platform.store.backend.EventStorageBackend.SynchronizerOffset
import com.digitalasset.canton.topology.SynchronizerId
import com.digitalasset.canton.tracing.TraceContext

import scala.concurrent.ExecutionContext

class SynchronizerOffsetInMemoryStore private (sortedOffsets: Seq[SynchronizerOffset])
    extends SynchronizerOffsetStore {

  def lastSynchronizerOffsetBeforeOrAt(
      synchronizerId: SynchronizerId,
      beforeOrAtRecordTimeInclusive: CantonTimestamp,
  )(implicit
      traceContext: TraceContext,
      ec: ExecutionContext,
  ): FutureUnlessShutdown[Option[SynchronizerOffset]] =
    FutureUnlessShutdown.pure(
      sortedOffsets.findLast(_.recordTime <= beforeOrAtRecordTimeInclusive.underlying)
    )

  def firstSynchronizerOffsetAfterOrAt(
      synchronizerId: SynchronizerId,
      afterOrAtRecordTimeInclusive: CantonTimestamp,
  )(implicit
      traceContext: TraceContext,
      ec: ExecutionContext,
  ): FutureUnlessShutdown[Option[SynchronizerOffset]] = FutureUnlessShutdown.pure(
    sortedOffsets.find(_.recordTime > afterOrAtRecordTimeInclusive.underlying)
  )
}

object SynchronizerOffsetInMemoryStore {
  def create(offsets: Seq[SynchronizerOffset]) = new SynchronizerOffsetInMemoryStore(
    offsets.sortBy(_.recordTime)
  )
}
