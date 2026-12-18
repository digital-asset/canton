// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.admin.repair

import cats.Functor
import cats.data.EitherT
import cats.syntax.functor.*
import cats.syntax.functorFilter.*
import cats.syntax.traverse.*
import com.digitalasset.canton.*
import com.digitalasset.canton.crypto.SyncCryptoApiParticipantProvider
import com.digitalasset.canton.data.{
  CantonTimestamp,
  ContractReassignment,
  ContractsReassignmentBatch,
  UnassignmentData,
}
import com.digitalasset.canton.ledger.participant.state.*
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.participant.admin.repair.ChangeAssignation.{
  Changes,
  ContractIdWithCounter,
}
import com.digitalasset.canton.participant.store.*
import com.digitalasset.canton.participant.store.ActiveContractStore.ContractState
import com.digitalasset.canton.protocol.*
import com.digitalasset.canton.store.packagemeta.PackageMetadata
import com.digitalasset.canton.topology.ParticipantId
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.*
import com.digitalasset.canton.util.PekkoUtil.FutureQueue
import com.digitalasset.canton.util.ReassignmentTag.{Source, Target}
import com.digitalasset.canton.util.ShowUtil.*

import scala.concurrent.ExecutionContext

private final class ChangeAssignation(
    val repairSource: Source[RepairRequest],
    val repairTarget: Target[RepairRequest],
    participantId: ParticipantId,
    syncCrypto: SyncCryptoApiParticipantProvider,
    repairIndexer: FutureQueue[RepairUpdate],
    contractStore: ContractStore,
    contractValidator: ContractValidator,
    val loggerFactory: NamedLoggerFactory,
)(implicit executionContext: ExecutionContext)
    extends NamedLogging {

  private val sourceLsid = repairSource.map(_.synchronizer.psid.logical)
  private val sourcePersistentState = repairSource.map(_.synchronizer.persistentState)
  private val targetLsid = repairTarget.map(_.synchronizer.psid.logical)
  private val targetPersistentState = repairTarget.map(_.synchronizer.persistentState)

  import com.digitalasset.canton.util.MonadUtil

  /** Completes the processing of unassigned contract. Insert the contract in the target
    * synchronizer and publish the assignment event.
    *
    * Note: Assigning the internal contract ids to the contracts requires that all the contracts are
    * already persisted in the contract store.
    */
  def completeUnassigned(
      unassignmentData: ChangeAssignation.Data[UnassignmentData]
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Unit] = {
    val contractIdCounters = unassignmentData.payload.contractsBatch.contractIdCounters
      .map((ContractIdWithCounter.apply _).tupled)
      .toSeq

    val contractIds = contractIdCounters.map(_.contractId)

    for {
      contractStatusAtSource <- EitherT.right(
        sourcePersistentState.unwrap.activeContractStore.fetchStates(contractIds)
      )
      _ <- MonadUtil.sequentialTraverse(contractIds) { contractId =>
        EitherT.cond[FutureUnlessShutdown](
          contractStatusAtSource.get(contractId).exists(_.status.isReassignedAway),
          (),
          s"Contract $contractId is not unassigned in source synchronizer $sourceLsid. " +
            s"Current status: ${contractStatusAtSource.get(contractId).map(_.status.toString).getOrElse("NOT_FOUND")}.",
        )
      }
      unassignedContracts = Changes(Seq(unassignmentData.payload.contractsBatch))
      internalContractIdsForUnassignedContracts <- persistContracts(unassignedContracts)
      batchesWithTargetTors <- EitherT.fromEither[FutureUnlessShutdown](
        zipBatchesWithTimes(
          unassignedContracts.batches,
          unassignmentData.targetTimesOfRepair.unwrap,
          "target",
        )
      )
      _ <- targetPersistentState.unwrap.reassignmentStore
        .completeReassignment(
          unassignmentData.payload.reassignmentId,
          repairTarget.unwrap.timestamp,
        )
        .toEitherT

      _ <- persistAssignments(batchesWithTargetTors).toEitherT

      _ <- EitherT.right(
        publishAssignmentEvent(
          unassignmentData.payload.unassignmentTs,
          batchesWithTargetTors,
          internalContractIdsForUnassignedContracts,
        )
      )
    } yield ()
  }

  /** Change the synchronizer assignation for contracts from [[repairSource]] to [[repairTarget]]
    */
  def changeAssignation(
      changes: ChangeAssignation.Data[Seq[(LfContractId, Option[ReassignmentCounter])]],
      skipInactive: Boolean,
      packageMetadata: PackageMetadata,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Unit] = {

    val reassignmentCounterOverride: Map[LfContractId, ReassignmentCounter] =
      changes.payload.mapFilter { case (cid, reassignmentCounterO) =>
        reassignmentCounterO.map((cid, _))
      }.toMap

    for {
      filteredContracts <- filterContracts(
        changes.payload.map { case (cid, _) => cid },
        skipInactive = skipInactive,
      )

      counters <- EitherT.fromEither[FutureUnlessShutdown](filteredContracts.traverse {
        case (cid, reassignmentCounter) =>
          reassignmentCounter.increment.map { unassignmentCounter =>
            val assignmentCounter =
              reassignmentCounterOverride.getOrElse(cid, unassignmentCounter)
            (cid, unassignmentCounter, assignmentCounter)
          }
      })

      unassignmentCidCounterMap = counters.map { case (cid, unassignmentCounter, _) =>
        cid -> unassignmentCounter
      }.toMap

      assignmentCidWithCounter = counters.map { case (cid, _, assignmentCounter) =>
        ContractIdWithCounter(cid, assignmentCounter)
      }

      _ = logger.debug(s"Contracts changing assignation: $assignmentCidWithCounter")
      changeBatch <- buildBatches(assignmentCidWithCounter, packageMetadata)
      _ = logger.debug(
        s"Contracts that need to change assignation with persistence status: $changeBatch"
      )

      _ <- persistChanges(
        changes = changeBatch,
        unassignmentCounters = unassignmentCidCounterMap,
        sourceTimesOfRepair = changes.sourceTimesOfRepair,
        targetTimesOfRepair = changes.targetTimesOfRepair,
      )

    } yield ()
  }

  private def persistChanges(
      changes: Changes,
      unassignmentCounters: Map[LfContractId, ReassignmentCounter],
      sourceTimesOfRepair: Source[Seq[TimeOfRepair]],
      targetTimesOfRepair: Target[Seq[TimeOfRepair]],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Unit] =
    for {

      internalContractIds <- persistContracts(changes)
      batchesWithSourceTors <- EitherT.fromEither[FutureUnlessShutdown](
        zipBatchesWithTimes(
          changes.batches,
          sourceTimesOfRepair.unwrap,
          "source",
        )
      )
      batchesWithTargetTors <- EitherT.fromEither[FutureUnlessShutdown](
        zipBatchesWithTimes(
          changes.batches,
          targetTimesOfRepair.unwrap,
          "target",
        )
      )
      _ <- persistUnassignAndAssign(
        batchesWithSourceTors,
        batchesWithTargetTors,
        unassignmentCounters,
      ).toEitherT
      _ <- EitherT.right(
        publishReassignmentEvents(
          repairSource.unwrap.timestamp,
          batchesWithSourceTors,
          batchesWithTargetTors,
          internalContractIds,
          unassignmentCounters,
        )
      )
    } yield ()

  def reverseAssignation(changeData: ChangeAssignation.Data[ContractsReassignmentBatch])(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Unit] =
    for {

      reversedReassignments <- EitherT
        .fromEither[FutureUnlessShutdown](changeData.payload.contracts.forgetNE.traverse {
          reassignment =>
            reassignment.counter.increment.map { incrementedCounter =>
              ContractReassignment(
                reassignment.contract,
                Source(reassignment.targetValidationPackageId.unwrap),
                Target(reassignment.sourceValidationPackageId.unwrap),
                incrementedCounter,
              )
            }
        })

      incrementedCounters = reversedReassignments
        .map(reassignment => reassignment.contract.contractId -> reassignment.counter)
        .toMap

      changes = Changes(ContractsReassignmentBatch.partition(reversedReassignments))

      _ <- persistChanges(
        changes = changes,
        unassignmentCounters = incrementedCounters,
        sourceTimesOfRepair = changeData.sourceTimesOfRepair,
        targetTimesOfRepair = changeData.targetTimesOfRepair,
      )

    } yield ()

  /** Filter out contracts whose assignation should not be changed. Checks status on source and
    * target synchronizer.
    * @return
    *   Data is enriched with reassignment counter.
    */
  private def filterContracts(
      contracts: Iterable[LfContractId],
      skipInactive: Boolean,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Seq[(LfContractId, ReassignmentCounter)]] = for {
    contractStatusAtSource <- EitherT.right(
      sourcePersistentState.unwrap.activeContractStore.fetchStates(contracts)
    )
    _ = logger.debug(s"Contracts status at source: $contractStatusAtSource")
    sourceContractIds <- filterContractsAtSource(
      contracts,
      contractStatusAtSource,
      skipInactive,
    )
    _ = logger.debug(s"Contracts changing assignation from source: $sourceContractIds")
    contractStatusAtTarget <- EitherT.right(
      targetPersistentState.unwrap.activeContractStore
        .fetchStates(sourceContractIds.map(_._1))
    )
    _ = logger.debug(s"Contract status at target: $contractStatusAtTarget")

    filteredContractsIds <- filterContractsAtTarget(sourceContractIds, contractStatusAtTarget)
  } yield filteredContractsIds

  /** Keep only contracts which have proper state in the source ActiveContractStore. Enrich the data
    * with reassignment counter.
    */
  private def filterContractsAtSource(
      contractIds: Iterable[LfContractId],
      source: Map[LfContractId, ContractState],
      skipInactive: Boolean,
  ): EitherT[FutureUnlessShutdown, String, Seq[(LfContractId, ReassignmentCounter)]] = {
    def errorUnlessSkipInactive(
        cid: LfContractId,
        reason: String,
    ): Either[String, None.type] =
      Either.cond(
        skipInactive,
        None,
        s"Cannot change contract assignation: contract $cid $reason.",
      )

    EitherT.fromEither(
      contractIds
        .map(cid => (cid, source.get(cid).map(_.status)))
        .toSeq
        .traverse {
          case (cid, None) =>
            errorUnlessSkipInactive(cid, "does not exist in source synchronizer")
          case (cid, Some(ActiveContractStore.Archived)) =>
            errorUnlessSkipInactive(cid, "has been archived")
          case (cid, Some(ActiveContractStore.Purged)) =>
            errorUnlessSkipInactive(cid, "has been purged")
          case (cid, Some(ActiveContractStore.ReassignedAway(target, _reassignmentCounter))) =>
            errorUnlessSkipInactive(cid, s"has been reassigned to $target")
          case (cid, Some(ActiveContractStore.Active(reassignmentCounter))) =>
            Right(Some((cid, reassignmentCounter)))
        }
        .map(_.flatten)
    )
  }

  /** Keep only contracts which satisfy:
    *
    *   - At least one stakeholder is hosted on the target synchronizer
    *   - State of the contract on the target synchronizer is not active or archived
    */
  private def filterContractsAtTarget(
      sourceContracts: Seq[(LfContractId, ReassignmentCounter)],
      targetStatus: Map[LfContractId, ContractState],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Seq[(LfContractId, ReassignmentCounter)]] = {
    val filteredE =
      sourceContracts
        .traverse { case (cid, reassignmentCounter) =>
          val targetStatusOfContract = targetStatus.get(cid).map(_.status)

          targetStatusOfContract match {

            // Contract is inactive on the target synchronizer
            case None | Some(_: ActiveContractStore.ReassignedAway) |
                Some(ActiveContractStore.Purged) =>
              Right((cid, reassignmentCounter))

            case Some(targetState) =>
              Left(
                s"Active contract $cid in source synchronizer exists in target synchronizer with status $targetState. Use 'repair.add' or 'repair.purge' instead."
              )
          }
        }

    for {
      filtered <- EitherT.fromEither[FutureUnlessShutdown](filteredE)
      filteredContractIds = filtered.map(_._1)
      stakeholdersPerCid <- stakeholders(filteredContractIds.toSet)

      hostedStakeholders <- EitherT.liftF(
        repairTarget.unwrap.synchronizer.topologySnapshot
          .hostedOn(stakeholdersPerCid.view.values.flatten.toSet, participantId)
      )

      _ <- EitherT.fromEither[FutureUnlessShutdown](
        MonadUtil.sequentialTraverse_(stakeholdersPerCid) { case (cid, stakeholders) =>
          Either.cond(
            stakeholders.exists(hostedStakeholders.isDefinedAt),
            (),
            show"Not allowed to change assignation of contract $cid without at least one stakeholder of $stakeholders existing locally on the target synchronizer asOf=${repairTarget.unwrap.synchronizer.topologySnapshot.timestamp}",
          )
        }
      )
    } yield filtered
  }

  private def stakeholders(contractIds: Set[LfContractId])(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Map[LfContractId, Set[LfPartyId]]] =
    contractStore
      .lookupStakeholders(contractIds)
      .leftMap(e => s"Failed to look up stakeholder of contracts in synchronizer $sourceLsid: $e")

  private def buildBatches(
      contractIdsWithCounter: Seq[ContractIdWithCounter],
      packageMetadata: PackageMetadata,
  )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, String, Changes] = {
    val cids = contractIdsWithCounter.map(_.contractId)
    for {
      contracts <- contractStore
        .lookupManyExistingUncached(cids)
        .leftMap(contractId =>
          s"Failed to look up contract $contractId in synchronizer $sourceLsid"
        )

      contractsById = contracts.view.map(contract => contract.contractId -> contract).toMap

      contractWithCounter <- MonadUtil.sequentialTraverse(contractIdsWithCounter) {
        cidWithCounter =>
          for {
            contract <- EitherT.fromEither[FutureUnlessShutdown](
              contractsById
                .get(cidWithCounter.contractId)
                .toRight(s"Failed to look up contract ${cidWithCounter.contractId}")
            )

            packageResolution <- EitherT.fromEither[FutureUnlessShutdown](
              packageMetadata.packageNameMap
                .get(contract.inst.packageName)
                .toRight(s"Failed to look up package resolution for ${contract.inst.packageName}")
            )

            validationPackageId =
              if (packageResolution.allPackageIdsForName.contains(contract.templateId.packageId))
                contract.templateId.packageId
              else
                packageResolution.preference.packageId

            _ <- contractValidator.authenticate(contract.inst, validationPackageId)

          } yield ContractReassignment(
            contract,
            Source(validationPackageId),
            Target(validationPackageId),
            cidWithCounter.counter,
          )
      }

    } yield Changes(ContractsReassignmentBatch.partition(contractWithCounter))
  }

  /** Write contracts in [[ContractStore]]
    */
  private def persistContracts(changes: Changes)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Map[LfContractId, Long]] = {
    val contracts = changes.batches.view.flatMap(_.contracts).map(_.contract).toSeq

    EitherT.right(contractStore.storeContracts(contracts))
  }

  private def persistAssignments(
      batchesWithTargetTors: Seq[(ContractsReassignmentBatch, TimeOfRepair)]
  )(implicit
      traceContext: TraceContext
  ): CheckedT[FutureUnlessShutdown, String, ActiveContractStore.AcsWarning, Unit] =
    targetPersistentState.unwrap.activeContractStore
      .assignContracts(
        batchesWithTargetTors.flatMap { case (batch, targetTor) =>
          batch.contractIdCounters.map { case (cid, reassignmentCounter) =>
            (cid, sourceLsid, reassignmentCounter, targetTor.toToc)
          }
        }
      )
      .mapAbort(e => s"Failed to mark contracts as assigned: $e")

  private def persistUnassignAndAssign(
      batchesWithSourceTors: Seq[(ContractsReassignmentBatch, TimeOfRepair)],
      batchesWithTargetTors: Seq[(ContractsReassignmentBatch, TimeOfRepair)],
      unassignmentCounters: Map[LfContractId, ReassignmentCounter],
  )(implicit
      traceContext: TraceContext
  ): CheckedT[FutureUnlessShutdown, String, ActiveContractStore.AcsWarning, Unit] = {
    val unassignF = sourcePersistentState.unwrap.activeContractStore
      .unassignContracts(
        batchesWithSourceTors.flatMap { case (batch, sourceTor) =>
          batch.contractIds.map { cid =>
            (cid, targetLsid, unassignmentCounterOf(unassignmentCounters, cid), sourceTor.toToc)
          }
        }
      )
      .mapAbort(e => s"Failed to mark contracts as unassigned: $e")

    unassignF.flatMap(_ => persistAssignments(batchesWithTargetTors))
  }

  private def publishAssignmentEvent(
      unassignmentTs: CantonTimestamp,
      batchesWithTargetTors: Seq[(ContractsReassignmentBatch, TimeOfRepair)],
      internalContractIds: Map[LfContractId, Long],
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = {
    val updates = assignment(unassignmentTs, batchesWithTargetTors, internalContractIds)
    FutureUnlessShutdown.outcomeF(
      MonadUtil.sequentialTraverse(updates)(repairIndexer.offer(_)).map(_ => ())
    )
  }

  private def publishReassignmentEvents(
      unassignmentTs: CantonTimestamp,
      batchesWithSourceTors: Seq[(ContractsReassignmentBatch, TimeOfRepair)],
      batchesWithTargetTors: Seq[(ContractsReassignmentBatch, TimeOfRepair)],
      internalContractIds: Map[LfContractId, Long],
      unassignmentCountersMap: Map[LfContractId, ReassignmentCounter],
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Unit] = {
    val updates =
      unassignment(unassignmentTs, batchesWithSourceTors, unassignmentCountersMap) ++
        assignment(unassignmentTs, batchesWithTargetTors, internalContractIds)
    FutureUnlessShutdown.outcomeF(
      MonadUtil.sequentialTraverse(updates)(repairIndexer.offer).map(_ => ())
    )
  }

  private def unassignment(
      unassignmentTs: CantonTimestamp,
      batchesWithSourceTors: Seq[(ContractsReassignmentBatch, TimeOfRepair)],
      unassignmentCountersMap: Map[LfContractId, ReassignmentCounter],
  )(implicit
      traceContext: TraceContext
  ): Seq[RepairUpdate] =
    batchesWithSourceTors.map { case (batch, sourceTor) =>
      val reassignmentId = ReassignmentId(
        sourceLsid,
        targetLsid,
        unassignmentTs,
        // ReassignmentId has to match between the unassign and assign events. Because this ID is
        // computed by hashing contract counters, we use the assignment batch counters for both events.
        batch.contractIdCounters,
      )
      Update.RepairReassignmentAccepted(
        workflowId = None,
        updateId = randomUpdateId(syncCrypto),
        reassignmentInfo = ReassignmentInfo(
          sourceSynchronizer = sourceLsid,
          targetSynchronizer = targetLsid,
          submitter = None,
          reassignmentId = reassignmentId,
          unassignmentRecordTime = unassignmentTs,
          isReassigningParticipant = false,
        ),
        reassignment = Reassignment.Batch(batch.contracts.zipWithIndex.map { case (reassign, idx) =>
          Reassignment.Unassign(
            contractId = reassign.contract.contractId,
            templateId = reassign.templateId,
            packageName = reassign.packageName,
            stakeholders = batch.stakeholders.all,
            assignmentExclusivity = None,
            reassignmentCounter =
              unassignmentCounterOf(unassignmentCountersMap, reassign.contract.contractId).v,
            nodeId = idx,
            keyOpt = reassign.contract.contractKeyWithMaintainers,
          )
        }),
        repairCounter = sourceTor.repairCounter,
        recordTime = sourceTor.timestamp,
        synchronizerId = sourceLsid.unwrap,
        traceContext = traceContext,
      )
    }

  private def assignment(
      unassignmentTs: CantonTimestamp,
      batchesWithTargetTors: Seq[(ContractsReassignmentBatch, TimeOfRepair)],
      internalContractIds: Map[LfContractId, Long],
  )(implicit
      traceContext: TraceContext
  ): Seq[RepairUpdate] =
    batchesWithTargetTors.map { case (batch, targetTor) =>
      val reassignmentId = ReassignmentId(
        sourceLsid,
        targetLsid,
        unassignmentTs,
        batch.contractIdCounters,
      )
      Update.RepairReassignmentAccepted(
        workflowId = None,
        updateId = randomUpdateId(syncCrypto),
        reassignmentInfo = ReassignmentInfo(
          sourceSynchronizer = sourceLsid,
          targetSynchronizer = targetLsid,
          submitter = None,
          reassignmentId = reassignmentId,
          unassignmentRecordTime = unassignmentTs,
          isReassigningParticipant = false,
        ),
        reassignment = Reassignment.Batch(batch.contracts.zipWithIndex.map { case (reassign, idx) =>
          Reassignment.Assign(
            reassignmentCounter = reassign.counter.v,
            nodeId = idx,
            persistedContractInstance = PersistedContractInstance(
              internalContractId = checked {
                // the internal contract id must exist since we persisted the contracts before
                internalContractIds
                  .getOrElse(
                    reassign.contract.contractId,
                    ErrorUtil.invalidState(
                      s"The internal contract id for contract ${reassign.contract.contractId} was not found"
                    ),
                  )
              },
              inst = reassign.contract.inst,
            ),
            representativePackageId = reassign.targetValidationPackageId.unwrap,
          )
        }),
        repairCounter = targetTor.repairCounter,
        recordTime = targetTor.timestamp,
        synchronizerId = targetLsid.unwrap,
        traceContext = traceContext,
      )
    }

  /** Pairs each batch with the time-of-repair it should use for its emitted [[Update]] (and ACS
    * entries). Each batch consumes one [[TimeOfRepair]] — and therefore one
    * [[com.digitalasset.canton.RepairCounter]] — so every emitted Update has its own counter.
    */
  private def zipBatchesWithTimes(
      batches: Seq[ContractsReassignmentBatch],
      timesOfRepair: Seq[TimeOfRepair],
      side: String,
  ): Either[String, Seq[(ContractsReassignmentBatch, TimeOfRepair)]] =
    Either.cond(
      timesOfRepair.sizeIs >= batches.size,
      batches.zip(timesOfRepair),
      s"Not enough $side repair counters: have ${timesOfRepair.size}, need at least ${batches.size}",
    )

  private def unassignmentCounterOf(
      unassignmentCounters: Map[LfContractId, ReassignmentCounter],
      contractId: LfContractId,
  )(implicit traceContext: TraceContext): ReassignmentCounter = checked {
    // the counter was computed for every contract in the batches
    unassignmentCounters.getOrElse(
      contractId,
      ErrorUtil.invalidState(
        s"The unassignment reassignment counter for contract $contractId was not found"
      ),
    )
  }

}

private[repair] object ChangeAssignation {

  final case class ContractIdWithCounter(
      contractId: LfContractId,
      counter: ReassignmentCounter,
  )

  /** Carries the times-of-repair to use for each [[Update]] emitted by the change assignation flow.
    * Each batch produced downstream consumes one [[TimeOfRepair]] from the corresponding sequence,
    * so that every emitted Update gets its own [[com.digitalasset.canton.RepairCounter]].
    */
  final case class Data[Payload](
      payload: Payload,
      sourceTimesOfRepair: Source[Seq[TimeOfRepair]],
      targetTimesOfRepair: Target[Seq[TimeOfRepair]],
  ) {
    def map[T](f: Payload => T): Data[T] = this.copy(payload = f(payload))
  }

  object Data {

    implicit val dataFunctorInstance: Functor[Data] = new Functor[Data] {
      // Define the map function for Data
      override def map[A, B](fa: Data[A])(f: A => B): Data[B] =
        Data(f(fa.payload), fa.sourceTimesOfRepair, fa.targetTimesOfRepair)
    }

    def from[Payload](payload: Payload, changeAssignation: ChangeAssignation): Data[Payload] =
      ChangeAssignation
        .Data(
          payload,
          changeAssignation.repairSource.map(_.timesOfRepair),
          changeAssignation.repairTarget.map(_.timesOfRepair),
        )
  }

  /** @param batches
    *   Contracts that are reassigned, in batches
    */
  final case class Changes(
      batches: Seq[ContractsReassignmentBatch]
  )
}
