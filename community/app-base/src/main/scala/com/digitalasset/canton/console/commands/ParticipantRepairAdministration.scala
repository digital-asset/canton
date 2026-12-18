// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.console.commands

import better.files.File
import cats.syntax.either.*
import cats.syntax.foldable.*
import com.digitalasset.canton.admin.api.client.commands.ParticipantAdminCommands
import com.digitalasset.canton.admin.api.client.data.{
  PendingOperationMetadata,
  SequencerConnectionValidation,
  SynchronizerConnectionConfig,
}
import com.digitalasset.canton.admin.participant.v30.ExportAcsResponse
import com.digitalasset.canton.config.{ConsoleCommandTimeout, NonNegativeDuration}
import com.digitalasset.canton.console.{
  AdminCommandRunner,
  ConsoleCommandResult,
  ConsoleEnvironment,
  FeatureFlag,
  FeatureFlagFilter,
  Help,
  Helpful,
}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.grpc.OutputFileStreamObserver
import com.digitalasset.canton.logging.NamedLoggerFactory
import com.digitalasset.canton.participant.admin.data.{
  ActiveContract,
  ContractImportMode,
  LsuForceFlag,
  RepairContract,
  RepresentativePackageIdOverride,
}
import com.digitalasset.canton.protocol.LfContractId
import com.digitalasset.canton.topology.{
  PartyId,
  PhysicalSynchronizerId,
  Synchronizer,
  SynchronizerId,
}
import com.digitalasset.canton.tracing.NoTracing
import com.digitalasset.canton.util.ResourceUtil
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.canton.{ReassignmentCounter, SequencerCounter, SynchronizerAlias}
import io.grpc.Context

import java.util.UUID
import scala.concurrent.ExecutionContext
import scala.util.{Failure, Success, Try}

class ParticipantRepairAdministration(
    runner: AdminCommandRunner,
    val loggerFactory: NamedLoggerFactory,
)(implicit val consoleEnvironment: ConsoleEnvironment)
    extends FeatureFlagFilter
    with NoTracing
    with Helpful {
  private def timeouts: ConsoleCommandTimeout = consoleEnvironment.commandTimeouts
  private implicit def ec: ExecutionContext = consoleEnvironment.environment.executionContext

  @Help.Summary("Purge contracts with specified Contract IDs from local participant")
  @Help.Description(
    """This is a last resort command to recover from data corruption, e.g. in scenarios in
      |which participant contracts have somehow gotten out of sync and need to be manually
      |purged, or in situations in which stakeholders are no longer available to agree to their
      |archival. The participant needs to be disconnected from the synchronizer on which the
      |contracts with "contractIds" reside at the time of the call, and as of now the
      |synchronizer cannot have had any inflight requests.
      |The effects of the command will take affect upon reconnecting to the synchronizer.
      |The "ignoreAlreadyPurged" flag makes it possible to invoke the command multiple times
      |with the same parameters in case an earlier command invocation has failed.
      |As repair commands are powerful tools to recover from unforeseen data corruption, but
      |dangerous under normal operation, use of this command requires (temporarily) enabling the
      |"features.enable-repair-commands" configuration. In addition repair commands can run for
      |an unbounded time depending on the number of contract ids passed in. Be sure to not
      |connect the participant to the synchronizer until the call returns.
      """
  )
  def purge(
      synchronizerAlias: SynchronizerAlias,
      contractIds: Seq[LfContractId],
      ignoreAlreadyPurged: Boolean = true,
      forceRepairWhenTopologyTransactionAtLedgerEnd: Boolean = false,
  ): Unit = check(FeatureFlag.Repair) {
    consoleEnvironment.run {
      runner.adminCommand(
        ParticipantAdminCommands.ParticipantRepairManagement.PurgeContracts(
          synchronizerAlias = synchronizerAlias,
          contracts = contractIds,
          ignoreAlreadyPurged = ignoreAlreadyPurged,
          forceRepairWhenTopologyTransactionAtLedgerEnd =
            forceRepairWhenTopologyTransactionAtLedgerEnd,
        )
      )
    }
  }

  @Help.Summary("Migrate contracts from one synchronizer to another one", FeatureFlag.Repair)
  @Help.Description(
    """Migrates all contracts associated with a synchronizer to a new synchronizer.
      |This method will register the new synchronizer, connect to it and then re-associate all
      |contracts from the source synchronizer to the target synchronizer. Please note that this
      |migration needs to be done by all participants at the same time. The target synchronizer
      |should only be used once all participants have finished their migration.
      |
      |WARNING: The migration does not start in case of in-flight transactions on the source
      |synchronizer. Forcing the migration may lead to a ledger fork! Instead of forcing the
      |migration, ensure the source synchronizer has no in-flight transactions by reconnecting
      |all participants to the source synchronizer, halting activity on these participants and
      |waiting for the in-flight transactions to complete or time out. Forcing a migration is
      |intended for disaster recovery when a source synchronizer cannot be recovered anymore.
      |
      |Parameters:
      |- source: The synchronizer alias of the source synchronizer.
      |- target: The configuration for the target synchronizer.
      |- force: If true, migration is forced ignoring in-flight transactions. Defaults to false.
      |- forceRepairWhenTopologyTransactionAtLedgerEnd: force flag to proceed even if a topology
      |  transaction is at the ledger end. Defaults to false.
      """
  )
  def migrate_synchronizer(
      source: SynchronizerAlias,
      target: SynchronizerConnectionConfig,
      force: Boolean = false,
      forceRepairWhenTopologyTransactionAtLedgerEnd: Boolean = false,
  ): Unit =
    check(FeatureFlag.Repair) {
      consoleEnvironment.run {
        runner.adminCommand(
          ParticipantAdminCommands.ParticipantRepairManagement
            .MigrateSynchronizer(
              source,
              target.toInternal,
              force = force,
              forceRepairWhenTopologyTransactionAtLedgerEnd =
                forceRepairWhenTopologyTransactionAtLedgerEnd,
            )
        )
      }
    }

  object pending_operations {
    @Help.Summary("List all pending operation for the given filters", FeatureFlag.Repair)
    @Help.Description(
      """Lists pending operations matching the provided filters.
        |
        |Parameters:
        |- filterOperationName: Optional filter, restricts results to a specific operation type.
        |- filterSynchronizer: Optional filter, restricts results to a specific synchronizer.
        |- filterOperationKey: Optional filter, restricts results to a specific operation key.
        |
        |Returns:
        |- A sequence of pending operation metadata entries.
    """
    )
    def list(
        filterOperationName: Option[String] = None,
        filterSynchronizer: Option[Synchronizer] = None,
        filterOperationKey: Option[String] = None,
    ): Seq[PendingOperationMetadata] =
      check(FeatureFlag.Repair) {
        consoleEnvironment.run {
          runner.adminCommand(
            ParticipantAdminCommands.ParticipantRepairManagement
              .ListPendingOperations(filterOperationName, filterSynchronizer, filterOperationKey)
          )
        }
      }

    @Help.Summary("Delete pending operation for the given filters", FeatureFlag.Repair)
    @Help.Description(
      """Delete pending operation matching the provided filters.
        |
        |Parameters:
        |- operationName: restricts results to a specific operation type. Mandatory parameter.
        |- synchronizer: restricts results to a specific synchronizer. Mandatory parameter.
        |- operationKey: restricts results to a specific operation key. Mandatory parameter.
        |
        |Returns:
        |- Unit if the pending operation was successfully deleted, otherwise an error is raised.
    """
    )
    def delete(
        operationName: String,
        synchronizer: Synchronizer,
        operationKey: String,
    ): Unit =
      check(FeatureFlag.Repair) {
        consoleEnvironment.run {
          runner.adminCommand(
            ParticipantAdminCommands.ParticipantRepairManagement
              .DeletePendingOperation(operationName, synchronizer, operationKey)
          )
        }
      }

  }

  @Help.Summary("Change assignation of contracts from one synchronizer to another")
  @Help.Description(
    """This is a last resort command to recover from data corruption in scenarios in which a
      |synchronizer is irreparably broken and formerly connected participants need to change the
      |assignation of contracts to another, healthy synchronizer. The participant needs to be
      |disconnected from both the "sourceSynchronizer" and the "targetSynchronizer".
      |The target synchronizer cannot have had any inflight requests.
      |Contracts already assigned to the target synchronizer will be skipped, and this makes it
      |possible to invoke this command in an "idempotent" fashion in case an earlier attempt had
      |resulted in an error.
      |The "skipInactive" flag makes it possible to only change the assignment of active
      |contracts in the "sourceSynchronizer".
      |As repair commands are powerful tools to recover from unforeseen data corruption, but
      |dangerous under normal operation, use of this command requires (temporarily) enabling the
      |"features.enable-repair-commands" configuration. In addition repair commands can run for
      |an unbounded time depending on the number of contract ids passed in. Be sure to not
      |connect the participant to either synchronizer until the call returns.
      |
      |Parameters:
      |- contractsIds: Set of contract ids that should change assignation to the new
      |  synchronizer.
      |- sourceSynchronizerAlias: Alias of the source synchronizer.
      |- targetSynchronizerAlias: Alias of the target synchronizer.
      |- reassignmentCounterOverride: By default, the reassignment counter is increased by one
      |  during the change assignation procedure if the value of the reassignment counter needs
      |  to be forced, the new value can be passed in the map.
      |- skipInactive: (default true) whether to skip inactive contracts mentioned in the
      |  contractIds list
      |- forceRepairWhenTopologyTransactionAtLedgerEnd: force flag to proceed even if a topology
      |  transaction is at the ledger end. Defaults to false.
      """
  )
  def change_assignation(
      contractsIds: Seq[LfContractId],
      sourceSynchronizerAlias: SynchronizerAlias,
      targetSynchronizerAlias: SynchronizerAlias,
      reassignmentCounterOverride: Map[LfContractId, ReassignmentCounter] = Map.empty,
      skipInactive: Boolean = true,
      forceRepairWhenTopologyTransactionAtLedgerEnd: Boolean = false,
  ): Unit =
    check(FeatureFlag.Repair) {
      consoleEnvironment.run {
        runner.adminCommand(
          ParticipantAdminCommands.ParticipantRepairManagement
            .ChangeAssignation(
              sourceSynchronizerAlias = sourceSynchronizerAlias,
              targetSynchronizerAlias = targetSynchronizerAlias,
              skipInactive = skipInactive,
              contracts = contractsIds.map(cid => (cid, reassignmentCounterOverride.get(cid))),
              forceRepairWhenTopologyTransactionAtLedgerEnd =
                forceRepairWhenTopologyTransactionAtLedgerEnd,
            )
        )
      }
    }

  @Help.Summary("Export active contracts for the given set of parties to a file")
  @Help.Description(
    """This command exports the current Active Contract Set (ACS) for a given set of
      |parties to a GZIP-compressed ACS snapshot file. The resulting file can then be
      |imported into a participant's ACS using the `import_acs` command.
      |
      |Parameters:
      |- parties: Identifies contracts having at least one stakeholder from the given
      |  set. If the set is empty, the command exports the ACS for all parties hosted
      |  by the participant.
      |- ledgerOffset: The offset at which the ACS snapshot is exported.
      |- exportFilePath: The path denoting the file where the ACS snapshot will be
      |  stored. Defaults to "canton-acs-export.gz" when undefined.
      |- excludedStakeholders: When defined, any contract that has one or more of
      |  these parties as a stakeholder will be omitted from the ACS snapshot.
      |- synchronizerId: When defined, restricts the export to the given
      |  synchronizer.
      |- contractSynchronizerRenames: Changes the associated synchronizer ID of
      |  contracts from one synchronizer to another based on the mapping.
      |- timeout: A timeout for this operation to complete.
      """
  )
  def export_acs(
      parties: Set[PartyId],
      ledgerOffset: Long,
      exportFilePath: String = "canton-acs-export.gz",
      excludedStakeholders: Set[PartyId] = Set.empty,
      synchronizerId: Option[SynchronizerId] = None,
      contractSynchronizerRenames: Map[SynchronizerId, SynchronizerId] = Map.empty,
      timeout: NonNegativeDuration = timeouts.unbounded,
  ): Unit =
    consoleEnvironment.run {
      val file = File(exportFilePath)
      val responseObserver = new OutputFileStreamObserver[ExportAcsResponse](file, _.chunk)

      def call: ConsoleCommandResult[Context.CancellableContext] =
        runner.adminCommand(
          ParticipantAdminCommands.ParticipantRepairManagement.ExportAcs(
            parties,
            synchronizerId,
            ledgerOffset,
            responseObserver,
            contractSynchronizerRenames,
            excludedStakeholders,
          )
        )

      processResult(
        call,
        responseObserver.result,
        timeout,
        request = "exporting acs",
        cleanupOnError = () => file.delete(),
      )
    }

  @Help.Summary("Write active contracts to a file")
  @Help.Description(
    """Writes the specified contracts to a GZIP-compressed ACS snapshot file. The
      |resulting file can then be imported using the `import_acs` command.
      |
      |Parameters:
      |- contracts: Contracts to be written.
      |- protocolVersion: Protocol version of the synchronizer of the contracts.
      """
  )
  def write_contracts_to_file(
      contracts: Seq[com.daml.ledger.api.v2.state_service.ActiveContract],
      protocolVersion: ProtocolVersion,
      exportFilePath: String = "canton-acs-export.gz",
  ): Unit = {
    val output = File(exportFilePath).newGzipOutputStream()
    val res = contracts.traverse_ { lapiContract =>
      val contract = com.digitalasset.canton.participant.admin.data.ActiveContract
        .create(lapiContract)(protocolVersion)

      Try(contract.writeDelimitedTo(output))
    }
    output.close()

    res match {
      case Failure(exception) =>
        consoleEnvironment.raiseError(
          s"Unable to write contracts to file $exportFilePath: ${exception.getMessage}"
        )
      case Success(()) =>
    }
  }

  @Help.Summary("Import active contracts from an Active Contract Set (ACS) snapshot file")
  @Help.Description(
    """This command imports contracts from an ACS snapshot file into the participant's
      |ACS. While designed to work in tandem with the `export_acs` command, it can
      |also process any compatible ACS snapshot.
      |
      |The contract IDs of the imported contracts may be checked ahead of starting the
      |process. If any contract ID doesn't match the contract ID scheme associated to
      |the synchronizer where the contract is assigned to, the whole import process
      |fails depending on the value of `contractImportMode`.
      |
      |This operation assumes the provided snapshot file (located at `importFilePath`)
      |contains the complete and untampered ACS originating from a trusted source participant.
      |Because the target participant cannot independently verify the historical provenance
      |of the imported contracts, validation is performed on a best-effort basis,
      |even if `contractImportMode` is `Validation`.
      |Use only when the provided snapshot file comes from a known, trusted authority.
      |
      |Expert only: As validation of contract IDs may lengthen the import significantly,
      |you have the option to simply accept the contract IDs as they are using the
      |`ContractImportMode.Accept` mode.
      |
      |Parameters:
      |- synchronizerId: The identifier of the synchronizer managing the contracts to be
      |                  imported. Any contracts in the snapshot associated with a different
      |                  synchronizer will be safely ignored (dropped) and logged.
      |- importFilePath: The path denoting the file from where the ACS snapshot will be read.
      |  Defaults to "canton-acs-export.gz" when undefined.
      |- workflowIdPrefix: Sets a custom prefix for the workflow ID to easily identify all
      |  transactions generated by this import. Defaults to "import-<random_UUID>" when
      |  unspecified.
      |- contractImportMode: Choose between `Validation` (default, validates that contract IDs
      |  comply with the scheme associated to the synchronizer where the contracts are
      |  assigned), or `Accept` the contracts as they are (if you know what you are doing).
      |- representativePackageIdOverride: Defines override mappings for assigning representative
      |  package IDs to contracts upon ACS import.
      |- excludedStakeholders: When defined, any contract that has one or more of these
      |  parties as a stakeholder will not be added.
      |- forceRepairWhenTopologyTransactionAtLedgerEnd: force flag to proceed even if a topology
      |  transaction is at the ledger end. Defaults to false.
      """
  )
  def import_acs(
      synchronizerId: SynchronizerId,
      importFilePath: String = "canton-acs-export.gz",
      workflowIdPrefix: String = "",
      contractImportMode: ContractImportMode = ContractImportMode.Validation,
      representativePackageIdOverride: RepresentativePackageIdOverride =
        RepresentativePackageIdOverride.NoOverride,
      excludedStakeholders: Set[PartyId] = Set.empty,
      forceRepairWhenTopologyTransactionAtLedgerEnd: Boolean = false,
  ): Unit =
    check(FeatureFlag.Repair) {
      consoleEnvironment.run {
        runner.adminCommand(
          ParticipantAdminCommands.ParticipantRepairManagement.ImportAcs(
            new java.io.File(importFilePath),
            if (workflowIdPrefix.nonEmpty) workflowIdPrefix else s"import-${UUID.randomUUID}",
            contractImportMode,
            representativePackageIdOverride,
            excludedStakeholders,
            synchronizerId,
            forceRepairWhenTopologyTransactionAtLedgerEnd,
          )
        )
      }
    }

  @Help.Summary("Add specified contracts to a specific synchronizer on the participant")
  @Help.Description(
    """This is a last resort command to recover from data corruption, e.g., in
      |scenarios where participant contracts have somehow gotten out of sync and need
      |to be manually created.
      |
      |The participant needs to be disconnected from all synchronizers at the time of
      |the call, and as of now the synchronizer cannot have had any in-flight
      |requests.
      |
      |The effects of the command will take effect upon reconnecting to the
      |synchronizer.
      |
      |As repair commands are powerful tools to recover from unforeseen data
      |corruption, but dangerous under normal operation, use of this command requires
      |(temporarily) enabling the `features.enable-repair-commands` configuration. In
      |addition, repair commands can run for an unbounded time depending on the
      |number of contracts passed in. Be sure to not connect the participant to the
      |synchronizer until the call returns.
      |
      |Parameters:
      |- synchronizerId: The ID of the synchronizer to which to add the contract(s).
      |- protocolVersion: The protocol version used by the synchronizer.
      |- contracts: List of contracts to add.
      |- workflowIdPrefix: Sets a custom prefix for the workflow ID to easily identify
      |  all transactions generated by this command. Defaults to
      |  "import-<random_UUID>" when unspecified.
      |- contractImportMode: Choose between `Validation` (default, validates that
      |  contract IDs comply with the scheme associated to the synchronizer where the
      |  contracts are assigned), or `Accept` the contracts as they are (if you know
      |  what you are doing).
      |- representativePackageIdOverride: Defines override mappings for assigning
      |  representative package IDs to contracts upon ACS import.
      |- excludedStakeholders: When defined, any contract that has one or more of
      |  these parties as a stakeholder will not be added.
      |- forceRepairWhenTopologyTransactionAtLedgerEnd: force flag to proceed even if a topology
      |  transaction is at the ledger end. Defaults to false.
    """
  )
  def add(
      synchronizerId: SynchronizerId,
      protocolVersion: ProtocolVersion,
      contracts: Seq[RepairContract],
      workflowIdPrefix: String = "",
      contractImportMode: ContractImportMode = ContractImportMode.Validation,
      representativePackageIdOverride: RepresentativePackageIdOverride =
        RepresentativePackageIdOverride.NoOverride,
      excludedStakeholders: Set[PartyId] = Set.empty,
      forceRepairWhenTopologyTransactionAtLedgerEnd: Boolean = false,
  ): Unit = {

    val temporaryFile = File.newTemporaryFile(suffix = ".gz")
    val outputStream = temporaryFile.newGzipOutputStream()
    val resolvedWorkflowIdPrefix =
      if (workflowIdPrefix.isEmpty) s"import-${UUID.randomUUID}" else workflowIdPrefix

    ResourceUtil.withResource(outputStream) { outputStream =>
      contracts
        .traverse_ { repairContract =>
          for {
            lapiContract <- RepairContract.toLapiActiveContract(repairContract, synchronizerId)
            activeContract = ActiveContract.create(lapiContract)(protocolVersion)
            _ = activeContract.writeDelimitedTo(outputStream)
          } yield outputStream.flush()
        }
        .valueOr(err =>
          consoleEnvironment.raiseError(s"Unable to add contract data to stream: $err")
        )
    }

    check(FeatureFlag.Repair) {
      consoleEnvironment.run {
        runner.adminCommand(
          ParticipantAdminCommands.ParticipantRepairManagement.ImportAcs(
            temporaryFile.toJava,
            resolvedWorkflowIdPrefix,
            contractImportMode,
            representativePackageIdOverride,
            excludedStakeholders,
            synchronizerId,
            forceRepairWhenTopologyTransactionAtLedgerEnd,
          )
        )
      }
    }

    temporaryFile.delete(swallowIOExceptions = true)
  }

  @Help.Summary("Purge the data of a deactivated synchronizer")
  @Help.Description(
    """This command deletes synchronizer data and helps to ensure that stale data in the
       |specified, deactivated synchronizer is not acted upon anymore. The specified synchronizer
       |needs to be in the `Inactive` status for purging to occur.
       |Purging a deactivated synchronizer is typically performed automatically as part of a hard
       |synchronizer migration via ``repair.migrate_synchronizer``.
       """
  )
  def purge_deactivated_synchronizer(synchronizerAlias: SynchronizerAlias): Unit =
    check(FeatureFlag.Repair) {
      consoleEnvironment.run {
        runner.adminCommand(
          ParticipantAdminCommands.ParticipantRepairManagement.PurgeDeactivatedSynchronizer(
            synchronizerAlias
          )
        )
      }
    }

  @Help.Summary("Mark sequenced events as ignored")
  @Help.Description(
    """This is the last resort to ignore events that the participant is unable to process.
      |Ignoring events may lead to subsequent failures, e.g., if the event creating a contract
      |is ignored and that contract is subsequently used. It may also lead to ledger forks if
      |other participants still process the ignored events.
      |It is possible to mark events as ignored that the participant has not yet received.
      |
      |The command will fail, if marking events between `fromInclusive` and `toInclusive` as
      |ignored would result in a gap in sequencer counters, namely if `from <= to` and `from` is
      |greater than `maxSequencerCounter + 1`, where `maxSequencerCounter` is the greatest
      |sequencer counter of a sequenced event stored by the underlying participant.
      |
      |The command will also fail, if `force == false` and `from` is smaller than the sequencer
      |counter of the last event that has been marked as clean. (Ignoring such events would
      |normally have no effect, as they have already been processed.)
      """
  )
  def ignore_events(
      physicalSynchronizerId: PhysicalSynchronizerId,
      fromInclusive: SequencerCounter,
      toInclusive: SequencerCounter,
      force: Boolean = false,
  ): Unit =
    check(FeatureFlag.Repair) {
      consoleEnvironment.run {
        runner.adminCommand(
          ParticipantAdminCommands.ParticipantRepairManagement
            .IgnoreEvents(physicalSynchronizerId, fromInclusive, toInclusive, force)
        )
      }
    }

  @Help.Summary("Remove the ignored status from sequenced events")
  @Help.Description(
    """This command has no effect on ordinary (i.e., not ignored) events and on events that do
      |not exist.
      |
      |The command will fail, if marking events between `fromInclusive` and `toInclusive` as
      |unignored would result in a gap in sequencer counters, namely if there is one empty
      |ignored event with sequencer counter between `from` and `to` and another empty ignored
      |event with sequencer counter greater than `to`.
      |An empty ignored event is an event that has been marked as ignored and not yet received
      |by the participant.
      |
      |The command will also fail, if `force == false` and `from` is smaller than the sequencer
      |counter of the last event that has been marked as clean. (Unignoring such events would
      |normally have no effect, as they have already been processed.)
      """
  )
  def unignore_events(
      physicalSynchronizerId: PhysicalSynchronizerId,
      fromInclusive: SequencerCounter,
      toInclusive: SequencerCounter,
      force: Boolean = false,
  ): Unit = check(FeatureFlag.Repair) {
    consoleEnvironment.run {
      runner.adminCommand(
        ParticipantAdminCommands.ParticipantRepairManagement
          .UnignoreEvents(physicalSynchronizerId, fromInclusive, toInclusive, force)
      )
    }
  }

  @Help.Summary("Rollback an unassignment by re-assigning the contract to the source synchronizer")
  @Help.Description(
    """This is a last resort command to recover from an unassignment that cannot be completed on
      |the target synchronizer.
      |
      |Parameters:
      |- reassignmentId: The ID of the unassignment to roll back.
      |- source: The source synchronizer ID.
      |- target: The target synchronizer ID.
      |- forceRepairWhenTopologyTransactionAtLedgerEnd: force flag to proceed even if a topology
      |  transaction is at the ledger end. Defaults to false.
      """
  )
  def rollback_unassignment(
      reassignmentId: String,
      source: SynchronizerId,
      target: SynchronizerId,
      forceRepairWhenTopologyTransactionAtLedgerEnd: Boolean = false,
  ): Unit =
    check(FeatureFlag.Repair) {
      consoleEnvironment.run {
        runner.adminCommand(
          ParticipantAdminCommands.ParticipantRepairManagement
            .RollbackUnassignment(
              reassignmentId = reassignmentId,
              source = source,
              target = target,
              forceRepairWhenTopologyTransactionAtLedgerEnd =
                forceRepairWhenTopologyTransactionAtLedgerEnd,
            )
        )
      }
    }

  @Help.Summary("Perform a late logical synchronizer upgrade")
  @Help.Description(
    """This command allows to perform an offline logical synchronizer upgrade.
       |It should only be used if the node was offline at the time of the upgrade and the
       |synchronizer was decommissioned.
       |
       |Parameters:
       |- currentPhysicalSynchronizerId: ID of the synchronizer that should be upgraded.
       |- successorPhysicalSynchronizerId: ID of the new synchronizer.
       |- announcedUpgradeTime: Time at which the upgrade happened.
       |- successorConfig: configuration to connect to the new synchronizer.
       |- validation: The validations which need to be done to the connection.
      """
  )
  def perform_late_lsu(
      currentPhysicalSynchronizerId: PhysicalSynchronizerId,
      successorPhysicalSynchronizerId: PhysicalSynchronizerId,
      announcedUpgradeTime: CantonTimestamp,
      successorConfig: SynchronizerConnectionConfig,
      validation: SequencerConnectionValidation = SequencerConnectionValidation.All,
      forceFlags: Set[LsuForceFlag] = Set.empty,
  ): Unit =
    check(FeatureFlag.Repair) {
      consoleEnvironment.run {
        runner.adminCommand(
          ParticipantAdminCommands.ParticipantRepairManagement
            .PerformLateLsu(
              currentPsid = currentPhysicalSynchronizerId,
              successorPsid = successorPhysicalSynchronizerId,
              upgradeTime = announcedUpgradeTime,
              successorConfig = successorConfig.toInternal,
              sequencerConnectionValidation = validation.toInternal,
              forceFlags = forceFlags,
            )
        )
      }
    }

  @Help.Summary("""Delete a synchronizer configuration""")
  @Help.Description(
    """The synchronizer configuration to be deleted is uniquely specified by
      |the physicalSynchronizerId.
      |
      |WARNING: This command should not be executed under normal operational circumstances.
      |In rare occasions, it can be necessary to bring the synchronizer configuration into
      |a consistent state by deleting a configuration (for example, after a failed LSU attempt
      |with the wrong successor synchronizer id, or to clean up a synchronizer after
      |``repair.migrate_synchronizer`` and ``repair.purge_deactivated_synchronizer``).
      |
      |With ``unregister = true``, the command also removes the physical synchronizer id from
      |the participant's registered synchronizers. The participant then no longer loads the
      |stores of the synchronizer on restart, and pruning no longer considers it. Use this to
      |clean up a synchronizer after ``repair.purge_deactivated_synchronizer``. Without it,
      |pruning fails as long as the synchronizer is registered but has no config. The
      |participant must be disconnected from the synchronizer, and the command also works if
      |the config was already deleted before. Note that repair commands that take a
      |synchronizer alias can no longer find the synchronizer afterwards, until the
      |participant connects to it again.
      |
      |Parameters:
      |- physicalSynchronizerId: the physical synchronizer id of the synchronizer
      |- unregister: also remove the synchronizer from the registered synchronizers"""
  )
  def delete_synchronizer_config(
      physicalSynchronizerId: PhysicalSynchronizerId,
      unregister: Boolean = false,
  ): Unit =
    check(FeatureFlag.Repair) {
      consoleEnvironment.run(
        runner.adminCommand(
          ParticipantAdminCommands.ParticipantRepairManagement
            .DeleteSynchronizerConfig(physicalSynchronizerId, unregister)
        )
      )
    }
}
