// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.admin.data

import cats.Eq
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.google.protobuf.timestamp.Timestamp

sealed trait PartyOnboardingFlagStatus extends PrettyPrintingFromCompanion {
  val status: (Boolean, Option[CantonTimestamp])
}

case object FlagNotSet extends PartyOnboardingFlagStatus {
  override val status: (Boolean, Option[CantonTimestamp]) = (true, None)

  override def prettyCompanion: PrettyPrintingCompanion[FlagNotSet.this.type] =
    FlagNotSetPrettyPrintingCompanion
}

private object FlagNotSetPrettyPrintingCompanion extends PrettyPrintingCompanion[FlagNotSet.type] {
  override protected val pretty: Pretty[FlagNotSet.type] = prettyOfObject[FlagNotSet.type]
}

final case class FlagSet(safeToClear: CantonTimestamp) extends PartyOnboardingFlagStatus {
  override val status: (Boolean, Option[CantonTimestamp]) = (false, Some(safeToClear))

  override def prettyCompanion: PrettyPrintingCompanion[FlagSet] = FlagSet
}

object FlagSet extends PrettyPrintingCompanion[FlagSet] {
  override protected val pretty: Pretty[FlagSet] = prettyOfClass(
    param("earliest safe time to clear the flag", _.safeToClear)
  )
}

object PartyOnboardingFlagStatus {

  implicit val eqPartyOnboardingFlagStatus: Eq[PartyOnboardingFlagStatus] = Eq.fromUniversalEquals

  def toProtoV30(
      status: PartyOnboardingFlagStatus
  ): (Boolean, Option[Timestamp]) = {
    val (onboarded, timestamp) = status.status
    (onboarded, timestamp.map(_.toProtoTimestamp))
  }

}
