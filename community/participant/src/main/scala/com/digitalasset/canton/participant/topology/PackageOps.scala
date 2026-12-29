// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.topology

import cats.data.EitherT
import cats.syntax.bifunctor.*
import cats.syntax.either.*
import cats.syntax.foldable.*
import cats.syntax.functor.*
import cats.syntax.traverse.*
import com.daml.nameof.NameOf.functionFullName
import com.digitalasset.base.error.RpcError
import com.digitalasset.canton.concurrent.FutureSupervisor
import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.ledger.api.{
  ListVettedPackagesOpts,
  PageToken,
  ParticipantVettedPackages,
  PriorTopologySerial,
  PriorTopologySerialExists,
  PriorTopologySerialNone,
  SinglePackageTargetVetting,
  UpdateVettedPackagesForceFlags,
  VettedPackagesPage,
}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{FlagCloseable, FutureUnlessShutdown, LifeCycle}
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.participant.admin.CantonPackageServiceError.PackageRemovalErrorCode.{
  PackageInUse,
  PackagesVetted,
}
import com.digitalasset.canton.participant.admin.PackageService.DarDescription
import com.digitalasset.canton.participant.admin.PackageVettingSynchronization
import com.digitalasset.canton.participant.sync.SyncPersistentStateManager
import com.digitalasset.canton.store.packagemeta.PackageMetadata
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.client.TopologySnapshot
import com.digitalasset.canton.topology.transaction.*
import com.digitalasset.canton.topology.util.SerialUtils.EnhancedPositiveInt
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.{FailureMode, MonadUtil, SimpleExecutionQueue}
import com.digitalasset.canton.{LfPackageId, config}
import com.digitalasset.daml.lf.data.Ref.PackageId
import com.digitalasset.nonempty.NonEmpty
import com.digitalasset.nonempty.NonEmptyReturningOps.*

import scala.concurrent.ExecutionContext

trait PackageOps extends NamedLogging {
  def checkNoVettedPackageEntry(packageIds: Set[PackageId])(implicit
      tc: TraceContext,
      executionContext: ExecutionContext,
  ): EitherT[FutureUnlessShutdown, RpcError, Unit] =
    synchronizersWithVettedPackageEntry(packageIds)
      .flatMap[RpcError, Unit] { synchronizersByPackageId =>
        NonEmpty.from(synchronizersByPackageId.toSeq) match {
          case Some(synchronizersByPackageIdNE) =>
            EitherT.leftT(new PackagesVetted(synchronizersByPackageIdNE))
          case None => EitherT.rightT(())
        }
      }

  def synchronizersWithVettedPackageEntry(packageIds: Set[PackageId])(implicit
      tc: TraceContext
  ): EitherT[FutureUnlessShutdown, RpcError, Map[PackageId, NonEmpty[Set[PhysicalSynchronizerId]]]]

  def checkPackageUnused(packageId: PackageId)(implicit
      tc: TraceContext
  ): EitherT[FutureUnlessShutdown, PackageInUse, Unit]

  def vetPackages(
      packages: Seq[PackageId],
      synchronizeVetting: PackageVettingSynchronization,
      waitToBecomeEffective: Option[config.NonNegativeFiniteDuration],
      psid: PhysicalSynchronizerId,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TopologyManagerError, Unit]

  def revokeVettingForPackages(
      packages: Seq[LfPackageId],
      darDescriptor: DarDescription,
      psid: PhysicalSynchronizerId,
      forceFlags: ForceFlags,
      waitToBecomeEffective: Option[config.NonNegativeFiniteDuration],
  )(implicit
      tc: TraceContext
  ): EitherT[FutureUnlessShutdown, RpcError, Unit]

  def updateVettedPackages(
      targetStates: Seq[SinglePackageTargetVetting[PackageId]],
      psid: PhysicalSynchronizerId,
      synchronizeVetting: PackageVettingSynchronization,
      waitToBecomeEffective: Option[config.NonNegativeFiniteDuration],
      dryRunSnapshot: Option[PackageMetadata],
      expectedTopologySerial: Option[PriorTopologySerial],
      updateForceFlags: Option[UpdateVettedPackagesForceFlags] = None,
  )(implicit
      tc: TraceContext
  ): EitherT[
    FutureUnlessShutdown,
    TopologyManagerError,
    (Option[ParticipantVettedPackages], Option[ParticipantVettedPackages]),
  ]

  def getVettedPackages(
      opts: ListVettedPackagesOpts
  )(implicit
      tc: TraceContext
  ): EitherT[FutureUnlessShutdown, TopologyManagerError, VettedPackagesPage[
    ParticipantVettedPackages
  ]]
}

class PackageOpsImpl(
    val participantId: ParticipantId,
    stateManager: SyncPersistentStateManager,
    topologyLookup: TopologyLookup,
    val loggerFactory: NamedLoggerFactory,
    val timeouts: ProcessingTimeout,
    futureSupervisor: FutureSupervisor,
)(implicit val ec: ExecutionContext)
    extends PackageOps
    with FlagCloseable {
  import PackageOpsImpl.*

  private val vettingExecutionQueue = new SimpleExecutionQueue(
    "sequential-vetting-queue",
    futureSupervisor,
    timeouts,
    loggerFactory,
    logTaskTiming = false,
    failureMode = FailureMode.ContinueAfterFailure,
  )

  override protected def onClosed(): Unit =
    LifeCycle.close(vettingExecutionQueue)(logger)

  override def checkPackageUnused(packageId: PackageId)(implicit
      tc: TraceContext
  ): EitherT[FutureUnlessShutdown, PackageInUse, Unit] =
    // Restricting to latest physical state because only (active) contract stores are used.
    // Unbounded: one query per registered synchronizer, connected or not, and a participant has few.
    MonadUtil.parTraverseUnbounded_(
      stateManager.getAllLatest.toList
        // Sort to keep tests deterministic
        .sortBy { case (synchronizerId, _) => synchronizerId.toProtoPrimitive }
    ) { case (_, state) =>
      EitherT(
        state.activeContractStore
          .packageUsage(packageId, stateManager.contractStore.value)
          .map(opt =>
            opt.fold(Either.unit[PackageInUse])(contractId =>
              Left(
                new PackageInUse(
                  packageId,
                  contractId,
                  state.synchronizerIdx.synchronizerId,
                )
              )
            )
          )
      )
    }

  /** Determines vetted packages together with their synchronizers.
    *
    * @param packageIds
    *   restricts the package ids to be checked
    * @return
    *   a map containing `packageId -> {psid | packageId is vetted on synchronizer psid}`. Ignores
    *   the validity period of the package vettings. Uses the head snapshot of the corresponding
    *   synchronizer. Checks all registered synchronizers, even the disconnected ones.
    */
  override def synchronizersWithVettedPackageEntry(
      packageIds: Set[PackageId]
  )(implicit
      tc: TraceContext
  ): EitherT[FutureUnlessShutdown, RpcError, Map[PackageId, NonEmpty[
    Set[PhysicalSynchronizerId]
  ]]] = {
    // Query all synchronizers, even those that are currently disconnected
    val psids = stateManager.getAll.view.values.map(_.psid).toList
    val snapshots: List[TopologySnapshot] =
      psids
        .map(stateManager.topologyFactoryFor(_))
        .flatMap(_.map(_.createHeadTopologySnapshot()))

    EitherT.right(for {
      // Unbounded: one lookup per registered physical synchronizer, connected or not, and a
      // participant has few.
      vettedPackagesBySynchronizer <- MonadUtil.parTraverseUnbounded(snapshots)(
        _.determinePackagesWithNoVettingEntry(participantId, packageIds)
          .map(unvettedPackages => packageIds -- unvettedPackages)
      )

    } yield {
      psids
        .zip(vettedPackagesBySynchronizer)
        .flatMap { case (psid, packages) => packages.map(_ -> psid) }
        .groupMap1 { case (packageId, _) => packageId } { case (_, psid) => psid }
        .map { case (packageId, psids) => packageId -> psids.toSet }
    })
  }

  override def vetPackages(
      packages: Seq[PackageId],
      synchronizeVetting: PackageVettingSynchronization,
      waitToBecomeEffective: Option[config.NonNegativeFiniteDuration],
      psid: PhysicalSynchronizerId,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TopologyManagerError, Unit] =
    modifyVettedPackages(
      psid,
      synchronizeVetting,
      waitToBecomeEffective,
      ForceFlags.none,
      "vet packages",
    ) { existingPackages =>
      val existingAndUpdatedPackages = existingPackages.map { existingVettedPackage =>
        // if a package to vet has been previously vetted, make sure it has no time bounds
        if (packages.contains(existingVettedPackage.packageId))
          existingVettedPackage.asUnbounded
        else existingVettedPackage
      }
      // now determine the actually new packages that need to be vetted
      val actuallyNewPackages =
        VettedPackage.unbounded(packages).toSet -- existingAndUpdatedPackages
      existingAndUpdatedPackages ++ actuallyNewPackages
    }.void

  override def revokeVettingForPackages(
      packages: Seq[LfPackageId],
      darDescriptor: DarDescription,
      psid: PhysicalSynchronizerId,
      forceFlags: ForceFlags,
      waitToBecomeEffective: Option[config.NonNegativeFiniteDuration],
  )(implicit tc: TraceContext): EitherT[FutureUnlessShutdown, RpcError, Unit] = {
    val packagesToUnvet = packages.toSet
    modifyVettedPackages(
      psid = psid,
      synchronizeVetting = PackageVettingSynchronization.NoSync,
      waitToBecomeEffective = waitToBecomeEffective,
      forceFlags = forceFlags,
      operationName = "revoke vetting",
    )(_.filterNot(vp => packagesToUnvet(vp.packageId))).leftWiden[RpcError].void
  }

  override def updateVettedPackages(
      targetStates: Seq[SinglePackageTargetVetting[PackageId]],
      psid: PhysicalSynchronizerId,
      synchronizeVetting: PackageVettingSynchronization,
      waitToBecomeEffective: Option[config.NonNegativeFiniteDuration],
      dryRunSnapshot: Option[PackageMetadata],
      expectedTopologySerial: Option[PriorTopologySerial],
      updateForceFlags: Option[UpdateVettedPackagesForceFlags] = None,
  )(implicit
      tc: TraceContext
  ): EitherT[
    FutureUnlessShutdown,
    TopologyManagerError,
    (Option[ParticipantVettedPackages], Option[ParticipantVettedPackages]),
  ] = {
    val targetStatesMap: Map[PackageId, SinglePackageTargetVetting[PackageId]] =
      targetStates.map((x: SinglePackageTargetVetting[PackageId]) => x.ref -> x).toMap

    def toNextState(previousState: VettedPackage): Option[VettedPackage] =
      targetStatesMap.get(previousState.packageId) match {
        case None => Some(previousState)
        case Some(target) => target.toVettedPackage
      }

    val forceFlags = updateForceFlags.map(_.toForceFlags).getOrElse(ForceFlags.none)

    modifyVettedPackages(
      psid = psid,
      synchronizeVetting = synchronizeVetting,
      waitToBecomeEffective = waitToBecomeEffective,
      forceFlags = forceFlags,
      operationName = "update vetted packages",
      dryRunSnapshot = dryRunSnapshot,
      expectedTopologySerial = expectedTopologySerial,
    ) { currentVettedPackages =>
      val notInCurrentPackages = targetStatesMap -- currentVettedPackages.map(_.packageId)
      currentVettedPackages.flatMap(toNextState) ++ notInCurrentPackages.values.flatMap(
        _.toVettedPackage
      )
    }
  }

  override def getVettedPackages(
      opts: ListVettedPackagesOpts
  )(implicit
      tc: TraceContext
  ): EitherT[FutureUnlessShutdown, TopologyManagerError, VettedPackagesPage[
    ParticipantVettedPackages
  ]] = {
    val synchronizers =
      opts.synchronizers.map(_.forgetNE).getOrElse(stateManager.getAllLogical.keys).toSet
    val pageSynchronizers =
      opts.pageToken.sortAndFilterSynchronizers(synchronizers, opts.participants)

    pageSynchronizers
      .foldM(opts.pageSize.value -> Seq.empty[ParticipantVettedPackages]) {
        case (
              state @ (remainingPageSize, resultsSoFar),
              (synchronizerId, participantStartExclusive, participantsFilter),
            ) =>
          if (remainingPageSize <= 0)
            EitherT.pure[FutureUnlessShutdown, TopologyManagerError](state)
          else
            getVettedPackagesForSynchronizer(
              synchronizer = synchronizerId,
              participantsFilter = participantsFilter,
              pageLimit = remainingPageSize,
              participantStartExclusive = participantStartExclusive,
              // ListVettedPackages returns the state as of the approximate topology snapshot
              useApproximateTopologySnapshot = true,
            ).map { newResultsWithinPage =>
              val newRemainingPageSize = remainingPageSize - newResultsWithinPage.length
              val newResultsSoFar = resultsSoFar ++ newResultsWithinPage
              (newRemainingPageSize, newResultsSoFar)
            }
      }
      .map { case (remainingPageSize, results) =>
        // If any `remainingPageSize` left, it means we ran out of synchronizers, so we're done.
        val nextPageToken =
          if (remainingPageSize > 0) None
          else results.lastOption.map(_.toBoundedPageToken)
        VettedPackagesPage(results, nextPageToken)
      }
  }

  private def getVettedPackagesForSynchronizer(
      synchronizer: Synchronizer,
      participantsFilter: Option[NonEmpty[Set[ParticipantId]]],
      pageLimit: Int,
      participantStartExclusive: Option[ParticipantId] = None,
      useApproximateTopologySnapshot: Boolean,
  )(implicit
      tc: TraceContext
  ): EitherT[FutureUnlessShutdown, TopologyManagerError, Seq[ParticipantVettedPackages]] =
    for {
      asOf <-
        if (useApproximateTopologySnapshot)
          topologyLookup.maybeOfflineApproximateTimestamp(synchronizer)
        else
          EitherT.pure[FutureUnlessShutdown, TopologyManagerError](
            CantonTimestamp.MaxValue
          )

      topologyStore <- topologyLookup
        .topologyStore(synchronizer)
        .toEitherT[FutureUnlessShutdown]

      vettedPackages <- EitherT.right(
        synchronizeWithClosing(functionFullName)(
          topologyStore
            .findPositiveTransactions(
              asOf = asOf,
              // The approximate timestamp is actually
              // the successor of the last effective snapshot's approximate timestamp,
              // so the asOf query must be exclusive.
              asOfInclusive = false,
              isProposal = false,
              types = Seq(VettedPackages.code),
              filterUid = participantsFilter.map(_.toSeq.map(_.uid)),
              filterNamespace = None,
              pagination = Some((participantStartExclusive.map(_.uid), pageLimit)),
            )
        )
      )

      transactions = vettedPackages.collectOfMapping[VettedPackages].result

      participantVettedPackages = transactions
        .map { currentMapping =>
          ParticipantVettedPackages(
            currentMapping.mapping.packages,
            currentMapping.mapping.participantId,
            synchronizer.logical,
            currentMapping.serial,
          )
        }
        .sorted(PageToken.orderingVettedPackages)
    } yield participantVettedPackages

  private def checkCurrentSerial(
      currentSerial: Option[PositiveInt],
      expectedSerial: Option[PriorTopologySerial],
  )(implicit tc: TraceContext): Either[TopologyManagerError, Unit] =
    expectedSerial match {
      case None =>
        Either.unit // no check required
      case Some(PriorTopologySerialNone) =>
        // check there is no prior serial
        Either.cond(
          currentSerial.isEmpty,
          (),
          TopologyManagerError.SerialMismatch.Failure(
            actual = currentSerial,
            expected = None,
          ),
        )
      case Some(PriorTopologySerialExists(expectedSerial)) =>
        // check expected serial matches current serial
        Either.cond(
          currentSerial.contains(expectedSerial),
          (),
          TopologyManagerError.SerialMismatch.Failure(
            actual = currentSerial,
            expected = Some(expectedSerial),
          ),
        )
    }

  /** Modifies the existing vetted packages for the specified synchronizer and returns the
    * before-and-after participant vetting state.
    */
  private def modifyVettedPackages(
      psid: PhysicalSynchronizerId,
      synchronizeVetting: PackageVettingSynchronization,
      waitToBecomeEffective: Option[config.NonNegativeFiniteDuration],
      forceFlags: ForceFlags,
      operationName: String,
      // If defined, do not persist changes, just validate them
      dryRunSnapshot: Option[PackageMetadata] = None,
      expectedTopologySerial: Option[PriorTopologySerial] = None,
  )(
      action: Seq[VettedPackage] => Seq[VettedPackage]
  )(implicit
      tc: TraceContext
  ): EitherT[
    FutureUnlessShutdown,
    TopologyManagerError,
    (Option[ParticipantVettedPackages], Option[ParticipantVettedPackages]),
  ] =
    vettingExecutionQueue.executeEUS(
      description = operationName,
      execution = for {
        topologyManager <- topologyLookup.topologyManager(psid)

        currentState <-
          getVettedPackagesForSynchronizer(
            synchronizer = psid,
            participantsFilter = Some(NonEmpty(Set, participantId)),
            pageLimit = 1,
            useApproximateTopologySnapshot = false,
          ).map(_.headOption)

        currentVettedPackages = currentState.map(_.packages)
        currentVettedPackagesSet = currentVettedPackages.map(_.toSet)
        currentSerial = currentState.map(_.serial)

        _ <- EitherT.fromEither[FutureUnlessShutdown](
          checkCurrentSerial(currentSerial, expectedSerial = expectedTopologySerial)
        )
        newVettedPackages = action(currentVettedPackages.getOrElse(Seq.empty))
        newVettedPackagesSet = newVettedPackages.toSet

        dryRun = dryRunSnapshot.isDefined
        nextSerial <- EitherT
          .fromEither(
            currentSerial
              .traverse(_.nextSerial(errorLoggingContext))
              .map(_.getOrElse(PositiveInt.one))
          )
        nextParticipantState = ParticipantVettedPackages(
          packages = newVettedPackages,
          participantId = participantId,
          synchronizerId = psid.logical,
          serial = nextSerial,
        )
        // Do not backfill a missing package vetting with an empty one
        existingVettingStateChanged =
          currentVettedPackagesSet.fold(newVettedPackagesSet.nonEmpty)(_ != newVettedPackagesSet)
        newState <-
          if (existingVettingStateChanged && !dryRun)
            setVettedPackages(
              forceFlags = forceFlags,
              topologyManager = topologyManager,
              nextSerial = nextSerial,
              newVettedPackagesState = newVettedPackages,
              synchronizeVetting = synchronizeVetting,
              waitToBecomeEffective = waitToBecomeEffective,
            ).map(nextSerial => Some(nextParticipantState.copy(serial = nextSerial)))
          else if (dryRun)
            topologyManager
              .validatePackageVetting(
                currentlyVettedPackages =
                  currentVettedPackagesSet.getOrElse(Set.empty).map(_.packageId),
                nextPackageIds = newVettedPackagesSet.map(_.packageId),
                dryRunSnapshot = dryRunSnapshot,
                forceFlags = forceFlags,
              )
              .map { _ =>
                if (!existingVettingStateChanged) currentState
                else Some(nextParticipantState)
              }
          else
            EitherT.pure[FutureUnlessShutdown, TopologyManagerError](currentState)
      } yield currentState -> newState,
    )

  private def setVettedPackages(
      forceFlags: ForceFlags,
      topologyManager: SynchronizerTopologyManager,
      nextSerial: PositiveInt,
      newVettedPackagesState: Seq[VettedPackage],
      synchronizeVetting: PackageVettingSynchronization,
      waitToBecomeEffective: Option[config.NonNegativeFiniteDuration],
  )(implicit
      tc: TraceContext
  ): EitherT[FutureUnlessShutdown, TopologyManagerError, PositiveInt] =
    for {
      mapping <-
        VettedPackages
          .create(participantId, newVettedPackagesState)
          .toEitherT[FutureUnlessShutdown]
          .leftMap(err => TopologyManagerError.InvalidTopologyMapping.Reject(err))
      signedTx <- synchronizeWithClosing(functionFullName)(
        topologyManager
          .proposeAndAuthorize(
            op = TopologyChangeOp.Replace,
            mapping = mapping,
            serial = Some(nextSerial),
            signingKeys = Seq.empty,
            namespacesToSignFor = Seq.empty,
            protocolVersion = topologyManager.psid.protocolVersion,
            expectFullAuthorization = true,
            forceChanges = forceFlags,
            waitToBecomeEffective = waitToBecomeEffective,
          )
      )
      _ <- synchronizeVetting
        .sync(newVettedPackagesState.toSet, topologyManager.psid)
    } yield signedTx.transaction.serial
}

object PackageOpsImpl {
  implicit class TargetVettingToVettedPackage(target: SinglePackageTargetVetting[PackageId]) {
    def toVettedPackage: Option[VettedPackage] =
      target.bounds.map { case (lower, upper) => VettedPackage(target.ref, lower, upper) }
  }
}
