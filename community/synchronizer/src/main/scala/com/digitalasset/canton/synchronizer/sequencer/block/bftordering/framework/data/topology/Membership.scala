// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology

import cats.Eq
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.BftNodeId

final case class Membership(
    myId: BftNodeId,
    orderingTopology: OrderingTopology,
    leaders: Seq[BftNodeId],
    blacklistedNodes: Seq[BftNodeId],
) extends PrettyPrintingFromCompanion {
  val otherNodes: Set[BftNodeId] = orderingTopology.nodes - myId
  lazy val sortedNodes: Seq[BftNodeId] = orderingTopology.sortedNodes

  override def prettyCompanion: PrettyPrintingCompanion[Membership] = Membership
}

object Membership extends PrettyPrintingCompanion[Membership] {

  implicit val eqMembership: Eq[Membership] = Eq.fromUniversalEquals

  override protected val pretty: Pretty[Membership] =
    prettyOfClass(
      param("myId", _.myId.doubleQuoted),
      param("orderingTopology", _.orderingTopology),
      param("leaders", _.leaders.map(_.doubleQuoted)),
      param("blacklistedNodes", _.blacklistedNodes.map(_.doubleQuoted)),
    )
}
