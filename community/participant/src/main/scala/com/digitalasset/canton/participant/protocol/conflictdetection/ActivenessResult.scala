// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol.conflictdetection

import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.participant.store.ActiveContractStore
import com.digitalasset.canton.protocol.{LfContractId, ReassignmentId}

/** The result of the activeness check for an [[ActivenessSet]]. If all sets are empty, the
  * activeness check was successful.
  *
  * @param contracts
  *   The contracts whose activeness check has failed
  * @param inactiveReassignments
  *   The reassignments that shall be completed, but that are not active.
  */
final case class ActivenessResult(
    contracts: ActivenessCheckResult[LfContractId, ActiveContractStore.Status],
    inactiveReassignments: Set[ReassignmentId],
) extends PrettyPrintingFromCompanion {

  def isSuccessful: Boolean =
    contracts.isSuccessful && inactiveReassignments.isEmpty

  override def prettyCompanion: PrettyPrintingCompanion[ActivenessResult] = ActivenessResult
}

object ActivenessResult extends PrettyPrintingCompanion[ActivenessResult] {
  override protected val pretty: Pretty[ActivenessResult] =
    prettyOfClass(
      param("contracts", _.contracts, !_.contracts.isEmpty),
      paramIfNonEmpty("inactiveReassignments", _.inactiveReassignments),
    )
}

/** The result of the activeness check for an [[ActivenessCheck]]. If all sets are empty, the
  * activeness check was successful.
  *
  * @param alreadyLocked
  *   The items that have already been locked at the activeness check.
  * @param notFresh
  *   The items that are supposed to not exist, but do.
  * @param notFree
  *   The items that shall be free, but are not.
  * @param notActive
  *   The contracts that shall be active, but are not.
  * @param priorStates
  *   The prior states for the items from [[ActivenessCheck.needPriorState]]. Does not contain items
  *   that were already locked as the prior state of a locked item is not known during conflict
  *   detection. Mapped to [[scala.None$]] if the item is fresh.
  */
private[conflictdetection] final case class ActivenessCheckResult[
    Key,
    Status <: PrettyPrintingFromCompanion,
](
    alreadyLocked: Set[Key],
    notFresh: Set[Key],
    unknown: Set[Key],
    notFree: Map[Key, Status],
    notActive: Map[Key, Status],
    priorStates: Map[Key, Option[Status]],
)(implicit val prettyK: Pretty[Key])
    extends PrettyPrintingFromCompanion {

  private[conflictdetection] def isEmpty: Boolean = isSuccessful && priorStates.isEmpty

  /** Returns whether all checks were successful. The caller must check the requested prior states
    * separately.
    */
  def isSuccessful: Boolean =
    alreadyLocked.isEmpty && notFresh.isEmpty && unknown.isEmpty && notFree.isEmpty && notActive.isEmpty

  override def prettyCompanion: PrettyPrintingCompanion[ActivenessCheckResult[?, ?]] =
    ActivenessCheckResult
}

private[conflictdetection] object ActivenessCheckResult
    extends PrettyPrintingCompanion[ActivenessCheckResult[?, ?]] {
  // The evidence for `Key` is only available on the instance
  override protected val pretty: Pretty[ActivenessCheckResult[?, ?]] = {
    case result: ActivenessCheckResult[k, s] =>
      implicit val prettyKey: Pretty[k] = result.prettyK
      prettyOfClass[ActivenessCheckResult[k, s]](
        paramIfNonEmpty("alreadyLocked", _.alreadyLocked),
        paramIfNonEmpty("notFresh", _.notFresh),
        paramIfNonEmpty("unknown", _.unknown),
        paramIfNonEmpty("notFree", _.notFree),
        paramIfNonEmpty("notActive", _.notActive),
        paramIfNonEmpty("priorStates", _.priorStates),
      ).treeOf(result)
  }
}
