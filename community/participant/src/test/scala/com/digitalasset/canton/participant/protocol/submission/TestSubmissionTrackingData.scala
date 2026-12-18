// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol.submission

import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.config.RequireTypes.NonNegativeLong
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.participant.DefaultParticipantStateValues
import com.digitalasset.canton.topology.SynchronizerId

object TestSubmissionTrackingData {
  import BaseTest.*

  lazy val default: SubmissionTrackingData =
    TransactionSubmissionTrackingData.create(
      DefaultParticipantStateValues
        .completionInfo(List.empty, paidTrafficCost = NonNegativeLong.tryCreate(12356)),
      SubmissionTrackingData.TimeoutCause,
      SynchronizerId.tryFromString("da::default").toPhysical,
      transactionHash = None,
      maxSequencingTime = CantonTimestamp.MaxValue,
    )
}
