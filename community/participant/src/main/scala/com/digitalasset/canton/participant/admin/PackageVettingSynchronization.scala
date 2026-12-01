// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.admin

import cats.data.EitherT
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.topology.transaction.VettedPackage
import com.digitalasset.canton.topology.{PhysicalSynchronizerId, TopologyManagerError}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.EitherTUtil

// TODO(i25076) remove this synchronization logic once topology events are published on the ledger api
trait PackageVettingSynchronization {
  def sync(packages: Set[VettedPackage], psid: PhysicalSynchronizerId)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TopologyManagerError, Unit]
}

object PackageVettingSynchronization {
  object NoSync extends PackageVettingSynchronization {
    override def sync(packages: Set[VettedPackage], psid: PhysicalSynchronizerId)(implicit
        traceContext: TraceContext
    ): EitherT[FutureUnlessShutdown, TopologyManagerError, Unit] = EitherTUtil.unitUS
  }
}
