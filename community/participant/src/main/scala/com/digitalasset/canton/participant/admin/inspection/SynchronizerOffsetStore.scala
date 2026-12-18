// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.admin.inspection

import cats.Eval
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.participant.ledger.api.LedgerApiStore
import com.digitalasset.canton.platform.store.backend.EventStorageBackend.SynchronizerOffset
import com.digitalasset.canton.topology.SynchronizerId
import com.digitalasset.canton.tracing.TraceContext

import scala.concurrent.ExecutionContext

trait SynchronizerOffsetStore {
  def lastSynchronizerOffsetBeforeOrAt(
      synchronizerId: SynchronizerId,
      beforeOrAtRecordTimeInclusive: CantonTimestamp,
  )(implicit
      traceContext: TraceContext,
      ec: ExecutionContext,
  ): FutureUnlessShutdown[Option[SynchronizerOffset]]

  def firstSynchronizerOffsetAfterOrAt(
      synchronizerId: SynchronizerId,
      afterOrAtRecordTimeInclusive: CantonTimestamp,
  )(implicit
      traceContext: TraceContext,
      ec: ExecutionContext,
  ): FutureUnlessShutdown[Option[SynchronizerOffset]]
}

class SynchronizerOffsetStoreImpl(ledgerApiStoreEval: Eval[LedgerApiStore])
    extends SynchronizerOffsetStore {
  override def lastSynchronizerOffsetBeforeOrAt(
      synchronizerId: SynchronizerId,
      beforeOrAtRecordTimeInclusive: CantonTimestamp,
  )(implicit
      traceContext: TraceContext,
      ec: ExecutionContext,
  ): FutureUnlessShutdown[Option[SynchronizerOffset]] = ledgerApiStoreEval.value
    .lastSynchronizerOffsetBeforeOrAtRecordTime(synchronizerId, beforeOrAtRecordTimeInclusive)
    .map(_.flatMap(_.lastSynchronizerOffset))

  override def firstSynchronizerOffsetAfterOrAt(
      synchronizerId: SynchronizerId,
      afterOrAtRecordTimeInclusive: CantonTimestamp,
  )(implicit
      traceContext: TraceContext,
      ec: ExecutionContext,
  ): FutureUnlessShutdown[Option[SynchronizerOffset]] =
    ledgerApiStoreEval.value.firstSynchronizerOffsetAfterOrAt(
      synchronizerId,
      afterOrAtRecordTimeInclusive,
    )
}
