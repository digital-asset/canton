// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol.reassignment

import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.data.{CantonTimestamp, ReassignmentRef}
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.participant.protocol.reassignment.ReassignmentProcessingSteps.{
  ReassignmentProcessorError,
  SubmissionValidationError,
}
import com.digitalasset.canton.participant.protocol.submission.TransactionTreeFactory.PackageUnknownTo
import com.digitalasset.canton.protocol.{
  LfContractId,
  LfSerializationVersion,
  ReassignmentId,
  Stakeholders,
}
import com.digitalasset.canton.sequencing.protocol.MediatorGroupRecipient
import com.digitalasset.canton.topology.{ParticipantId, PhysicalSynchronizerId}
import com.digitalasset.canton.util.ReassignmentTag
import com.digitalasset.canton.util.ReassignmentTag.Target
import com.digitalasset.canton.{LfPackageId, LfPartyId}

trait ReassignmentValidationError
    extends Serializable
    with Product
    with PrettyPrintingFromCompanion {
  override def prettyCompanion: PrettyPrintingCompanion[this.type] =
    ReassignmentValidationError
  def message: String

  def toSubmissionValidationError: ReassignmentProcessorError =
    SubmissionValidationError(s"Submission failed because: $message")
}

object ReassignmentValidationError extends PrettyPrintingCompanion[ReassignmentValidationError] {

  final case class ReinterpretationAborted(reassignmentRef: ReassignmentRef, reason: String)
      extends ReassignmentValidationError {
    override def message: String =
      s"For `$reassignmentRef`: reinterpretation aborted for reason `$reason`"
  }

  final case class ReinterpretationError(reassignmentRef: ReassignmentRef, reason: String)
      extends ReassignmentValidationError {
    override def message: String =
      s"For `$reassignmentRef`: reinterpretation failed for reason `$reason`"
  }

  final case class MediatorInactive(
      reassignmentId: ReassignmentId,
      mediator: MediatorGroupRecipient,
  ) extends ReassignmentValidationError {
    override def message: String =
      s"For `$reassignmentId`: $mediator has been deactivated while processing the request"
  }

  final case class StakeholdersMismatch(
      reassignmentRef: ReassignmentRef,
      declaredViewStakeholders: Stakeholders,
      expectedStakeholders: Stakeholders,
  ) extends ReassignmentValidationError {
    override def message: String =
      s"For `$reassignmentRef`: stakeholders mismatch. " +
        s"Expected $expectedStakeholders, found $declaredViewStakeholders"
  }

  final case class MultiSynchronizerIsNotEnabled(
      participants: Set[ParticipantId],
      synchronizerId: PhysicalSynchronizerId,
  ) extends ReassignmentValidationError {
    override def message: String =
      s"Multi-synchronizer feature flag is not enabled for synchronizer $synchronizerId on the following participants: $participants"
  }

  final case class ContractValidationError(
      reassignmentRef: ReassignmentRef,
      contractId: LfContractId,
      representativePackageId: LfPackageId,
      reason: String,
  ) extends ReassignmentValidationError {
    override def message: String =
      s"For `$reassignmentRef`: contract authentication failure for $contractId when authenticating against $representativePackageId: $reason"
  }

  // TODO(i33170): Remove this workaround together with UpgradeFriendlyUnsafe.
  final case class StoredContractMismatch(
      reassignmentRef: ReassignmentRef,
      contractId: LfContractId,
  ) extends ReassignmentValidationError {
    override def message: String =
      s"For `$reassignmentRef`: contract $contractId in the request does not match the version in the contract store"
  }

  final case class NotHostedOnParticipant(
      reference: ReassignmentRef,
      party: LfPartyId,
      participantId: ParticipantId,
  ) extends ReassignmentValidationError {

    override def message: String =
      s"For $reference: $party is not hosted on $participantId"
  }

  final case class SubmitterMustBeStakeholder(
      reference: ReassignmentRef,
      submittingParty: LfPartyId,
      stakeholders: Set[LfPartyId],
  ) extends ReassignmentValidationError {
    override def message: String =
      s"For $reference: submitter `$submittingParty` is not a stakeholder. "
  }

  final case class StakeholderHostingErrors(message: String) extends ReassignmentValidationError

  object StakeholderHostingErrors {
    def stakeholderNotHostedOnSynchronizer(
        missingStakeholders: Set[LfPartyId],
        synchronizer: ReassignmentTag[?],
    ): StakeholderHostingErrors =
      StakeholderHostingErrors(
        s"The following stakeholders are not active on the ${synchronizer.kind} synchronizer: $missingStakeholders"
      )

    def stakeholdersNoReassigningParticipant(
        stakeholders: Set[LfPartyId]
    ): StakeholderHostingErrors =
      StakeholderHostingErrors(
        s"The following stakeholders are not hosted on any reassigning participants: $stakeholders"
      )

    def missingSignatoryReassigningParticipants(
        signatory: LfPartyId,
        synchronizer: String,
        threshold: PositiveInt,
        signatoryReassigningParticipants: Int,
    ): StakeholderHostingErrors = StakeholderHostingErrors(
      s"Signatory $signatory requires at least $threshold signatory reassigning participants on synchronizer $synchronizer, but only $signatoryReassigningParticipants are available"
    )
  }

  final case class ReassigningParticipantsMismatch(
      reassignmentRef: ReassignmentRef,
      expected: Set[ParticipantId],
      declared: Set[ParticipantId],
  ) extends ReassignmentValidationError {
    override def message: String =
      s"For `$reassignmentRef`: reassigning participants mismatch (expected: $expected, declared: $declared)"
  }

  final case class NonReassigningParticipantsDeclared(
      reassignmentRef: ReassignmentRef,
      targetTimestamp: Target[CantonTimestamp],
      reassigningParticipants: Set[ParticipantId],
      declared: Set[ParticipantId],
  ) extends ReassignmentValidationError {
    override def message: String =
      s"For `$reassignmentRef`: declared participants ${declared.diff(reassigningParticipants)} are not reassigning participants at target timestamp ${targetTimestamp.unwrap} (reassigning participants: $reassigningParticipants)"
  }

  final case class PackageIdUnknownOrUnvetted(
      contractIds: Set[LfContractId],
      unknownTo: List[PackageUnknownTo],
      synchronizerId: PhysicalSynchronizerId,
  ) extends ReassignmentValidationError {
    override def message: String =
      s"Cannot unassign contracts `$contractIds` on synchronizer `$synchronizerId`: ${unknownTo.mkString(", ")}"
  }

  final case class ContractSerializationVersionNotSupported(
      reassignmentRef: ReassignmentRef,
      targetSynchronizerId: PhysicalSynchronizerId,
      maxSynchronizerVersion: LfSerializationVersion,
      contractVersion: LfSerializationVersion,
  ) extends ReassignmentValidationError {
    override def message: String =
      s"For `$reassignmentRef`: contracts require serialization version $contractVersion but target synchronizer `$targetSynchronizerId` only supports up to version $maxSynchronizerVersion"
  }

  case object ReplayedReassignment extends ReassignmentValidationError {
    override def message: String = "The request belongs to a replayed reassignment"
  }

  final case class AbortedDueToShutdownOut(contractId: LfContractId)
      extends ReassignmentValidationError {
    override def message: String =
      s"Cannot unassign contract `$contractId`: aborted due to shutdown"
  }

  override protected val pretty: Pretty[ReassignmentValidationError] =
    prettyOfString(_.message)
}
