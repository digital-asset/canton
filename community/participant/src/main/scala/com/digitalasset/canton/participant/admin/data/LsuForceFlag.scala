// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.admin.data

import cats.syntax.eq.*
import com.digitalasset.canton.ProtoDeserializationError.UnrecognizedEnum
import com.digitalasset.canton.admin.participant.v30
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.topology.PhysicalSynchronizerId

/** Overrides a safety check of a logical synchronizer upgrade. */
sealed trait LsuForceFlag extends Product with Serializable {
  def toProtoV30: v30.LsuForceFlag
}

object LsuForceFlag {

  /** Accepts a successor whose serial is not the serial of the current synchronizer plus one. */
  case object AllowNonConsecutiveSerial extends LsuForceFlag {
    override def toProtoV30: v30.LsuForceFlag =
      v30.LsuForceFlag.LSU_FORCE_FLAG_ALLOW_NON_CONSECUTIVE_SERIAL
  }

  private val all: Map[v30.LsuForceFlag, LsuForceFlag] =
    Seq[LsuForceFlag](AllowNonConsecutiveSerial).map(flag => flag.toProtoV30 -> flag).toMap

  /** Rejects unspecified and unknown values, rather than ignoring an override the client relies on.
    */
  def fromProtoV30(flagP: v30.LsuForceFlag): ParsingResult[LsuForceFlag] =
    all.get(flagP).toRight(UnrecognizedEnum("force_flags", flagP.value))

  /** Checks that the successor serial is the current serial plus one, unless forced. */
  def checkConsecutiveSerial(
      currentPsid: PhysicalSynchronizerId,
      successorPsid: PhysicalSynchronizerId,
      forceFlags: Set[LsuForceFlag],
      isClientCheck: Boolean,
  ): Either[String, Unit] = {
    val forceFlag =
      if (isClientCheck)
        "AllowNonConsecutiveSerial"
      else
        v30.LsuForceFlag.LSU_FORCE_FLAG_ALLOW_NON_CONSECUTIVE_SERIAL.name

    Either.cond(
      forceFlags.contains(AllowNonConsecutiveSerial) ||
        successorPsid.serial.unwrap === currentPsid.serial.unwrap + 1,
      (),
      s"The serial of the successor ($successorPsid) must be the serial of the current physical synchronizer ($currentPsid) plus one. " +
        s"To bypass this check, set the force flag $forceFlag.",
    )
  }
}
