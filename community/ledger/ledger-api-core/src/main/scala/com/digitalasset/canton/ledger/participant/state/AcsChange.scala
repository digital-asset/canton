// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.ledger.participant.state

import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.logging.{HasLoggerName, NamedLoggingContext}
import com.digitalasset.canton.platform.store.interning.StringInterning
import com.digitalasset.canton.protocol.LfContractId
import com.digitalasset.canton.{InternedPartyId, LfPartyId, ReassignmentCounter}

/** Represents a change to the ACS. The contracts are accompanied by their stakeholders.
  *
  * Note that we include the LfContractId (for uniqueness), but we do not include the contract hash
  * because the contract id already authenticates the contract contents.
  */

trait GenericAcsChange[T] {
  def activations: Map[LfContractId, GenericContractStakeholdersAndReassignmentCounter[T]]
  def deactivations: Map[LfContractId, GenericContractStakeholdersAndReassignmentCounter[T]]
}

final case class AcsChange(
    activations: Map[LfContractId, ContractStakeholdersAndReassignmentCounter],
    deactivations: Map[LfContractId, ContractStakeholdersAndReassignmentCounter],
) extends GenericAcsChange[LfPartyId]
    with PrettyPrintingFromCompanion {
  override def prettyCompanion: PrettyPrintingCompanion[AcsChange] = AcsChange
}

final case class InternalizedAcsChange(
    activations: Map[LfContractId, InternalizedContractStakeholdersAndReassignmentCounter],
    deactivations: Map[LfContractId, InternalizedContractStakeholdersAndReassignmentCounter],
) extends GenericAcsChange[InternedPartyId]

object InternalizedAcsChange {
  private def internalizeContractStakeholders(
      stringInterning: StringInterning,
      counter: ContractStakeholdersAndReassignmentCounter,
  ): InternalizedContractStakeholdersAndReassignmentCounter =
    InternalizedContractStakeholdersAndReassignmentCounter(
      counter.stakeholders.map(stringInterning.party.internalize),
      counter.reassignmentCounter,
    )

  def internalizeAcsChange(
      stringInterning: StringInterning,
      change: AcsChange,
  ): InternalizedAcsChange =
    InternalizedAcsChange(
      activations = change.activations.map { case (contractId, stakeholdersAndCounter) =>
        contractId -> internalizeContractStakeholders(stringInterning, stakeholdersAndCounter)
      },
      deactivations = change.deactivations.map { case (contractId, stakeholdersAndCounter) =>
        contractId -> internalizeContractStakeholders(stringInterning, stakeholdersAndCounter)
      },
    )
}

trait GenericContractStakeholdersAndReassignmentCounter[T] {
  def stakeholders: Set[T]
  def reassignmentCounter: ReassignmentCounter
}

final case class ContractStakeholdersAndReassignmentCounter(
    stakeholders: Set[LfPartyId],
    reassignmentCounter: ReassignmentCounter,
) extends GenericContractStakeholdersAndReassignmentCounter[LfPartyId]
    with PrettyPrintingFromCompanion {
  override def prettyCompanion
      : PrettyPrintingCompanion[ContractStakeholdersAndReassignmentCounter] =
    ContractStakeholdersAndReassignmentCounter
}

object ContractStakeholdersAndReassignmentCounter
    extends PrettyPrintingCompanion[ContractStakeholdersAndReassignmentCounter] {
  override protected val pretty: Pretty[ContractStakeholdersAndReassignmentCounter] =
    prettyOfClass(
      param("stakeholders", _.stakeholders),
      param("reassignment counter", _.reassignmentCounter),
    )
}

final case class InternalizedContractStakeholdersAndReassignmentCounter(
    stakeholders: Set[InternedPartyId],
    reassignmentCounter: ReassignmentCounter,
) extends GenericContractStakeholdersAndReassignmentCounter[InternedPartyId]
    with PrettyPrintingFromCompanion {
  override def prettyCompanion
      : PrettyPrintingCompanion[InternalizedContractStakeholdersAndReassignmentCounter] =
    InternalizedContractStakeholdersAndReassignmentCounter
}

object InternalizedContractStakeholdersAndReassignmentCounter
    extends PrettyPrintingCompanion[InternalizedContractStakeholdersAndReassignmentCounter] {
  override protected val pretty: Pretty[InternalizedContractStakeholdersAndReassignmentCounter] =
    prettyOfClass(
      param("stakeholders", _.stakeholders),
      param("reassignment counter", _.reassignmentCounter),
    )
}

object AcsChange extends PrettyPrintingCompanion[AcsChange] {
  override protected val pretty: Pretty[AcsChange] = prettyOfClass(
    param("activations", _.activations),
    param("deactivations", _.deactivations),
  )

  val empty: AcsChange = AcsChange(Map.empty, Map.empty)
}

/** Staged version of AcsChange, which requires reassignment counters for the archived contracts.
  * This AcsChange refers to one single Update, and should not contain transient contracts.
  */
sealed trait AcsChangeFactory {

  /** @return
    *   The non-transient archivals which for the reassignmentCounterForArchivals is needed
    */
  def archivalCids: Set[LfContractId]

  /** Building the final AcsChange.
    *
    * If a contract in archivalCids is missing in reassignmentCounterForArchivals, it will be
    * omitted from the result.
    *
    * @param reassignmentCounterForArchivals
    *   reassignment counters for archivalCids
    */
  def acsChange(
      reassignmentCounterForArchivals: Map[LfContractId, ReassignmentCounter]
  )(implicit loggingContext: NamedLoggingContext): AcsChange

  /** Whether contractId is affected by this AcsChange. For transient contracts this returns false.
    */
  def contractActivenessChanged(contractId: LfContractId): Boolean
}

final case class AcsChangeFactoryImpl(
    initialAcsChange: AcsChange,
    archivalDeactivations: Map[LfContractId, Set[LfPartyId]],
) extends AcsChangeFactory
    with HasLoggerName {
  // This invariant is used in contractActivenessChanged computation
  assert(
    !initialAcsChange.activations.keysIterator.exists(archivalDeactivations.contains) &&
      !initialAcsChange.activations.keysIterator.exists(initialAcsChange.deactivations.contains),
    "AcsChange should not include transients",
  )

  override def archivalCids: Set[LfContractId] = archivalDeactivations.keySet

  override def acsChange(
      reassignmentCounterForArchivals: Map[LfContractId, ReassignmentCounter]
  )(implicit loggingContext: NamedLoggingContext): AcsChange = {
    val enrichedArchivalDeactivations
        : Map[LfContractId, ContractStakeholdersAndReassignmentCounter] =
      archivalDeactivations.collect {
        case (contractId, stakeholders) if reassignmentCounterForArchivals.contains(contractId) =>
          contractId -> ContractStakeholdersAndReassignmentCounter(
            stakeholders = stakeholders,
            reassignmentCounter = reassignmentCounterForArchivals(contractId),
          )
      }
    initialAcsChange.copy(
      deactivations = initialAcsChange.deactivations ++ enrichedArchivalDeactivations
    )
  }

  override def contractActivenessChanged(contractId: LfContractId): Boolean =
    initialAcsChange.activations.contains(contractId) ||
      initialAcsChange.deactivations.contains(contractId) ||
      archivalDeactivations.contains(contractId)
}

final case class TestAcsChangeFactory(
    contractActivenessChanged: Boolean = true
) extends AcsChangeFactory {
  override def archivalCids: Set[LfContractId] = Set.empty
  override def acsChange(
      reassignmentCounterForArchivals: Map[LfContractId, ReassignmentCounter]
  )(implicit loggingContext: NamedLoggingContext): AcsChange = AcsChange.empty
  override def contractActivenessChanged(contractId: LfContractId): Boolean =
    contractActivenessChanged
}
