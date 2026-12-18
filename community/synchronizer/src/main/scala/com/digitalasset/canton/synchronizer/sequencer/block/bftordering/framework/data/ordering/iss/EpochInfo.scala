// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.iss

import cats.Eq
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.topology.TopologyActivationTime
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.{
  BlockNumber,
  EpochLength,
  EpochNumber,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.Miscellaneous.TestBootstrapTopologyActivationTime
import com.google.common.annotations.VisibleForTesting

final case class EpochInfo(
    number: EpochNumber,
    startBlockNumber: BlockNumber,
    length: EpochLength,
    topologyActivationTime: TopologyActivationTime,
) extends PrettyPrintingFromCompanion {

  def relativeBlockIndex(blockNumber: BlockNumber): Int =
    (blockNumber - startBlockNumber).toInt

  def next(
      length: EpochLength,
      topologyActivationTime: TopologyActivationTime,
  ): EpochInfo =
    copy(
      EpochNumber(number + 1),
      startOfNextEpochBlockNumber,
      length,
      topologyActivationTime,
    )

  def startOfNextEpochBlockNumber: BlockNumber =
    BlockNumber(startBlockNumber + length)

  def lastBlockNumber: BlockNumber = BlockNumber(startBlockNumber + length - 1)

  override def prettyCompanion: PrettyPrintingCompanion[EpochInfo] = EpochInfo
}

object EpochInfo extends PrettyPrintingCompanion[EpochInfo] {
  implicit val eqEpochInfo: Eq[EpochInfo] = Eq.fromUniversalEquals

  override protected val pretty: Pretty[EpochInfo] =
    prettyOfClass(
      param("number", _.number),
      param("startBlockNumber", _.startBlockNumber),
      param("length", _.length),
      param("topologyActivationTime", _.topologyActivationTime.value),
    )

  /** A convenience constructor for tests, also so that we don't have to provide timestamps. */
  @VisibleForTesting
  private[bftordering] def forTesting(
      number: Long,
      startBlockNumber: Long,
      length: Long,
      topologyActivationTime: TopologyActivationTime = TestBootstrapTopologyActivationTime,
  ): EpochInfo =
    apply(
      EpochNumber(number),
      BlockNumber(startBlockNumber),
      EpochLength(length),
      topologyActivationTime,
    )
}
