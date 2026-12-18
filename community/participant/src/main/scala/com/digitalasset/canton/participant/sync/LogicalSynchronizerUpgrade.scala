// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.sync

import cats.data.EitherT
import cats.syntax.bifunctor.*
import cats.syntax.either.*
import cats.syntax.eq.*
import cats.syntax.functor.*
import com.digitalasset.canton.data.{
  CantonTimestamp,
  SynchronizerPredecessor,
  SynchronizerSuccessor,
}
import com.digitalasset.canton.error.LsuError
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{CloseContext, FutureUnlessShutdown}
import com.digitalasset.canton.logging.{ErrorLoggingContext, NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.participant.LifeCycleContainer
import com.digitalasset.canton.participant.admin.data.ManualLsuRequest as AdminManualLsuRequest
import com.digitalasset.canton.participant.config.{AcsCommitmentConfig, LsuConfig}
import com.digitalasset.canton.participant.ledger.api.LedgerApiIndexer
import com.digitalasset.canton.participant.metrics.ParticipantMetrics
import com.digitalasset.canton.participant.store.SynchronizerConnectionConfigStore.{
  Active,
  LsuSource,
  LsuTarget,
  StatusTransition,
  UnknownPsid,
}
import com.digitalasset.canton.participant.store.{
  StoredSynchronizerConnectionConfig,
  SyncPersistentState,
  SynchronizerConnectionConfigStore,
}
import com.digitalasset.canton.participant.sync.CheckedLogicalSynchronizerUpgrade.UpgradabilityCheckResult
import com.digitalasset.canton.participant.sync.CheckedLogicalSynchronizerUpgrade.UpgradabilityCheckResult.ReadyToUpgrade
import com.digitalasset.canton.participant.sync.LogicalSynchronizerUpgrade.{
  FinishAutomaticLsuRequest,
  FullAutomaticLsuRequest,
  LateLsuRequest,
  LsuRequest,
  ManualLsuRequest,
  NegativeResult,
  OfflineManualLsuRequest,
  OnlineManualLsuRequest,
}
import com.digitalasset.canton.participant.synchronizer.{
  PendingLsuOperation,
  SynchronizerConnectionConfig,
}
import com.digitalasset.canton.resource.DbExceptionRetryPolicy
import com.digitalasset.canton.sequencing.{SequencerConnection, SequencerConnections}
import com.digitalasset.canton.topology.client.StoreBasedTopologySnapshot
import com.digitalasset.canton.topology.store.NoPackageDependencies
import com.digitalasset.canton.topology.transaction.{
  GrpcConnection,
  LsuAnnouncement,
  LsuSequencerConnectionSuccessor,
  TopologyMapping,
}
import com.digitalasset.canton.topology.{
  KnownPhysicalSynchronizerId,
  PhysicalSynchronizerId,
  SequencerId,
  SynchronizerId,
}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.retry.Backoff
import com.digitalasset.canton.util.{EitherTUtil, SimpleExecutionQueueWithHandle}
import com.digitalasset.canton.{SequencerAlias, SynchronizerAlias}
import com.digitalasset.nonempty.NonEmpty

import scala.concurrent.ExecutionContext
import scala.math.Ordered.orderingToOrdered
import scala.util.chaining.*

/** Performs the upgrade from one physical synchronizer to its successor. The final step is to mark
  * the successor configuration as active.
  */
sealed trait LogicalSynchronizerUpgrade[Req <: LsuRequest] extends NamedLogging {

  protected def request: Req
  protected lazy val currentPsid: PhysicalSynchronizerId = request.currentPsid
  protected lazy val successorPsid: PhysicalSynchronizerId = request.successorPsid

  protected lazy val alias: SynchronizerAlias = request.alias
  protected lazy val lsid: SynchronizerId = request.lsid

  /** Sequential execution queue on which actions must be run. This queue is shared with the
    * CantonSyncService, which uses it for synchronizer connections. Sharing it ensures that we
    * cannot connect to the synchronizer while an upgrade action is running and vice versa.
    *
    * The use of the shared execution queue implies the following:
    *   - It introduces the limitation that a single upgrade can be run at a time. This is a
    *     reasonable limitation for now considering the frequency of upgrades.
    *   - Since upgrades should be quick, not allowing reconnects to other synchronizers is
    *     reasonable as well.
    */
  def executionQueue: SimpleExecutionQueueWithHandle

  def connectedSynchronizersLookup: ConnectedSynchronizersLookup
  def synchronizerConnectionConfigStore: SynchronizerConnectionConfigStore

  implicit def closeContext: CloseContext
  implicit def executionContext: ExecutionContext
  implicit def traceContext: TraceContext

  def pendingLsuOperationsStore: PendingLsuOperation.Store

  /** Function to disconnect to a synchronizer. Needs to be synchronized using the `executionQueue`.
    */
  def disconnectSynchronizer: TraceContext => EitherT[FutureUnlessShutdown, SyncServiceError, Unit]

  def kind: String
  def lsuConfig: LsuConfig

  // Retry policy for the readiness check and upgrade
  protected lazy val retryPolicy: Backoff = Backoff.fromConfig(
    logger = logger,
    hasSynchronizeWithClosing = closeContext.context,
    config = lsuConfig.lsuRetry,
    operationName = "lsu",
  )

  /** Runs the operation using the specified retry strategy while safely propagating domain errors.
    *
    * The method's complex logic exists to satisfy two architectural constraints:
    *
    *   - Use of Either to protect the queue: We schedule many operations on a shared
    *     `executionQueue` (that is also used for synchronizer connections). If an operation results
    *     in a Failed Future (an exception), the queue switches to `failure` mode, which prevents
    *     other operations from being scheduled. Hence, we translate expected domain failures into a
    *     `Left(NegativeResult)` wrapped inside a *successful* Future.
    *
    *   - Double-wrapping of Either to shape retry behaviour: The underlying `retryPolicy` is
    *     instructed (via implicit `Success.either`) to retry any `Left` and stop on any `Right`.
    *     The operation returns errors wrapped in a `NegativeResult` object. If we pass a fatal
    *     error (`Left(NegativeResult)` where `isRetryable = false`) to the engine, it will ignore
    *     the flag and get stuck in an infinite retry loop. To bypass this, we disguise fatal errors
    *     as successes: `Left(fatal)` -> `Right(Left(fatal))`. The engine sees the outer `Right`,
    *     immediately halts the retry loop, and returns the result, which we then `.flatten` to
    *     restore the true `Left` error to the caller.
    *
    * Final behavior bubbling up to the caller, depending on the result of `operation`:
    *
    *   - Failed future: A true irrecoverable error. Bubbles up and breaks the `executionQueue`,
    *     putting it on failure mode.
    *   - Left(String): A domain error. It was either fatal, or it was retryable and exhausted all
    *     attempts.
    *   - Right(T): The operation succeeded.
    */
  protected def runWithRetries[T](
      operation: => FutureUnlessShutdown[Either[NegativeResult, T]]
  ): FutureUnlessShutdown[Either[LsuError, T]] =
    retryPolicy
      .unlessShutdown(
        operation.map {
          case Left(NegativeResult(lsuError, isRetryable)) =>
            if (isRetryable)
              Left[LsuError, Either[LsuError, T]](lsuError)
            else
              Right[LsuError, Either[LsuError, T]](Left(lsuError))

          case Right(success) =>
            Right[LsuError, Either[LsuError, T]](Right(success))
        },
        DbExceptionRetryPolicy,
      )
      .map(_.flatten)

  /** Performs the upgrade. Fails if the upgrade cannot be performed.
    *
    * Prerequisite:
    *   - Node is disconnected from the synchronizer
    *   - See prerequisites for each implementation
    */
  protected def performUpgradeInternal(): EitherT[FutureUnlessShutdown, LsuError, Unit]

  /** Atomically transitions `currentPsid` to `LsuSource` and `successorPsid` to `Active` so a
    * rejected successor activation (e.g., cancelled or superseded to `Inactive`) cannot strand
    * `currentPsid` in `LsuSource`.
    */
  protected def swapConnectionStatuses(): EitherT[FutureUnlessShutdown, LsuError, Unit] = {
    logger.info(
      s"Transitioning synchronizer connection $currentPsid to LsuSource and $successorPsid to Active"
    )
    val transitions = NonEmpty(
      Seq,
      StatusTransition(
        configuredPsid = KnownPhysicalSynchronizerId(currentPsid),
        expectedStatuses = NonEmpty(Set, Active, LsuSource),
        newStatus = LsuSource,
      ),
      StatusTransition(
        configuredPsid = KnownPhysicalSynchronizerId(successorPsid),
        expectedStatuses = NonEmpty(Set, LsuTarget, Active),
        newStatus = Active,
      ),
    )
    // Atomically deactivate currentPsid and activate successorPsid so a rejected activation
    // (e.g., cancelled or superseded to Inactive) cannot strand currentPsid in LsuSource.
    synchronizerConnectionConfigStore
      .setStatuses(alias, transitions)
      .leftMap(err =>
        LsuError.Internal.Error(
          s"Unable to transition synchronizer from $currentPsid to $successorPsid: $err"
        ): LsuError
      )
  }

  /** Run `operation` only if connectivity to `lsid` matches `shouldBeConnected`.
    */
  protected def enqueueOperation[T](
      operation: => FutureUnlessShutdown[Either[NegativeResult, T]],
      description: String,
      shouldBeConnected: Boolean,
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Either[NegativeResult, T]] =
    executionQueue.executeUS(
      _ => {
        val isConnected = connectedSynchronizersLookup.isConnected(lsid)
        val text = if (isConnected) "" else "not "

        if (isConnected === shouldBeConnected) {
          logger.info(s"Scheduling $description")
          operation
        } else {
          val msg = s"Not scheduling $description because the node is ${text}connected to $lsid"
          logger.info(msg)
          FutureUnlessShutdown.pure(
            Left(
              NegativeResult.retryable(msg)
            )
          )
        }
      },
      description,
    )

  /** Runs `f` if the upgrade was not done yet.
    */
  protected def performIfNotUpgradedYet[E](
      f: => EitherT[FutureUnlessShutdown, E, Unit],
      operation: String,
  ): EitherT[FutureUnlessShutdown, E, Unit] =
    synchronizerConnectionConfigStore.get(successorPsid) match {
      case Right(
            StoredSynchronizerConnectionConfig(_, SynchronizerConnectionConfigStore.Active, _, _)
          ) =>
        logger.info(
          s"Not running $operation as the successor is already marked as active; ensuring pending LSU operation is cleared"
        )
        EitherT.right[E](
          pendingLsuOperationsStore.delete(
            currentPsid,
            PendingLsuOperation.operationKey,
            PendingLsuOperation.operationName,
          )
        )
      case _ =>
        logger.info(s"Running $operation")
        f
    }

  /** This method ensures that the node is disconnected from the synchronizer before performing the
    * upgrade.
    */
  protected def performUpgrade(): EitherT[FutureUnlessShutdown, NegativeResult, Unit] =
    performIfNotUpgradedYet(
      for {
        _disconnect <- disconnectSynchronizer(traceContext).leftMap(err =>
          NegativeResult.retryable(err.toString)
        )

        _ <- EitherT(
          enqueueOperation(
            operation = performUpgradeInternal().leftMap { error =>
              /*
                Because preconditions are checked, a failure of the upgrade is not something that can be automatically
                recovered from (except DB exceptions).
               */
              NegativeResult.nonRetryable(
                LsuError.Internal.Error(
                  s"Unable to upgrade $currentPsid to ${request.successorPsid}. Not retrying. Cause: $error"
                )
              )
            }.value,
            description = s"$kind-lsu-upgrade",
            shouldBeConnected = false,
          )
        )
      } yield (),
      operation = s"$kind upgrade from $currentPsid to ${request.successorPsid}",
    )

  /** Attempt to register the successor synchronizer.
    *
    * If the connection already exists, stores the new sequencer connections.
    */
  protected def storesSuccessorSynchronizerConnectionConfig(
      upgradeTime: CantonTimestamp,
      successorConfig: SynchronizerConnectionConfig,
  ): EitherT[FutureUnlessShutdown, NegativeResult, Unit] = {
    val predecessor = SynchronizerPredecessor(
      currentPsid,
      upgradeTime,
      isLateUpgrade = false,
    )
    val insert = (successorConfig, SynchronizerConnectionConfigStore.LsuTarget, Some(predecessor))
    for {
      _ <- synchronizerConnectionConfigStore
        .deactivatePriorLsuTargets(successorPsid)
        .leftMap(err =>
          NegativeResult.nonRetryable(
            LsuError.Internal.Error(s"Unable to deactivate prior LSU targets: $err")
          )
        )
      _ <-
        synchronizerConnectionConfigStore
          .upsert(
            psid = successorPsid,
            insert = insert,
            overrideSequencerConnections = Some(successorConfig.sequencerConnections),
            overridePredecessor = Some(predecessor),
          )
          .leftMap(err =>
            NegativeResult.nonRetryable(
              LsuError.Internal.Error(s"Unable to store new synchronizer connection: $err")
            )
          )
    } yield ()
  }

  protected def ifAnythingToBeDone(
      f: () => EitherT[FutureUnlessShutdown, NegativeResult, UpgradabilityCheckResult]
  ): EitherT[FutureUnlessShutdown, NegativeResult, UpgradabilityCheckResult] = {
    val nothingToBeDone = synchronizerConnectionConfigStore
      .get(successorPsid)
      .exists(_.status =!= SynchronizerConnectionConfigStore.LsuTarget)
    if (nothingToBeDone) EitherT.pure(UpgradabilityCheckResult.UpgradeDone)
    else f()
  }
}

/** Contains methods that are used for both the [[AutomaticLogicalSynchronizerUpgrade]] amd
  * [[OnlineManualLogicalSynchronizerUpgrade]]. Unlike [[UncheckedLateLogicalSynchronizerUpgrade]],
  * both automatic and manual lsu perform a few checks before doing the migration.
  *
  * @tparam Req
  *   Type parameter for the request.
  */
trait CheckedLogicalSynchronizerUpgrade[Req <: LsuRequest] extends LogicalSynchronizerUpgrade[Req] {
  def ledgerApiIndexer: LifeCycleContainer[LedgerApiIndexer]

  def connectSynchronizer: TraceContext => EitherT[
    FutureUnlessShutdown,
    SyncServiceError,
    Option[PhysicalSynchronizerId],
  ]

  def pendingLsuOperationsStore: PendingLsuOperation.Store

  def metrics: ParticipantMetrics

  protected def upgradeInternal(): EitherT[FutureUnlessShutdown, LsuError, Unit] = {
    logger.info(s"Upgrade from $currentPsid to $successorPsid")

    val upgradabilityCheck =
      if (request.isOnline) onlineUpgradabilityCheck _ else offlineUpgradabilityCheck _

    // Ensure upgraded is not attempted if announcement was revoked
    performIfNotUpgradedYet(
      for {
        upgradabilityCheckResult <- EitherT(runWithRetries(upgradabilityCheck()))

        _ <- upgradabilityCheckResult match {
          case UpgradabilityCheckResult.ReadyToUpgrade =>
            logger.info(
              s"Upgrade from $currentPsid to $successorPsid is possible, starting internal upgrade"
            )

            EitherT(runWithRetries(performUpgrade().value))

          case UpgradabilityCheckResult.UpgradeDone =>
            logger.info(s"Upgrade from $currentPsid to $successorPsid already done.")
            // If successorPsid transitioned to Active concurrently after performIfNotUpgradedYet
            // entered (causing upgradabilityCheck to return UpgradeDone and skip performUpgrade),
            // clear any leftover pending LSU operation from a prior failed delete.
            // Gated on Active so a concurrently cancelled (Inactive) target is not treated as completed.
            if (
              synchronizerConnectionConfigStore
                .get(successorPsid)
                .exists(_.status === SynchronizerConnectionConfigStore.Active)
            )
              EitherT.right[LsuError](
                pendingLsuOperationsStore.delete(
                  currentPsid,
                  PendingLsuOperation.operationKey,
                  PendingLsuOperation.operationName,
                )
              )
            else EitherTUtil.unitUS
        }

        _ <- connectSynchronizer(traceContext)
          .leftMap(err => LsuError.SynchronizerConnection.Error(err.toString))
          .leftWiden[LsuError]
      } yield (),
      operation = s"$kind upgrade from $currentPsid to $successorPsid",
    )
  }

  /** Check whether the upgrade can be done.
    *   - A left indicates that the upgrade cannot be done (yet). Retryability is encoded in
    *     NegativeResult.
    *   - A right indicates that the upgrade can be attempted or was already done.
    *
    * This method wraps the call to [[canBeUpgradedTo]] to ensure proper connectivity to the
    * synchronizer.
    *
    * Checks are done when the participant is connected to the synchronizer. This method is used
    * when the upgrade process has to wait for the processing to reach a certain state (clean
    * synchronizer index, ACS commitment processor, ...).
    */
  protected def onlineUpgradabilityCheck()
      : FutureUnlessShutdown[Either[NegativeResult, UpgradabilityCheckResult]] = {
    logger.info("Attempting online upgradability check")

    connectSynchronizer(traceContext).value.flatMap {
      case Left(error) =>
        // Left will lead to a retry
        FutureUnlessShutdown.pure(
          NegativeResult
            .retryable(
              s"Failed to connect to $alias to perform upgradability check: $error"
            )
            .asLeft
        )

      case Right(None) =>
        FutureUnlessShutdown.pure(
          NegativeResult
            .retryable(
              s"Failed to connect to $alias to perform upgradability check."
            )
            .asLeft
        )

      case Right(Some(`successorPsid`)) =>
        FutureUnlessShutdown.pure(UpgradabilityCheckResult.UpgradeDone.asRight)

      case Right(Some(`currentPsid`)) =>
        enqueueOperation(
          canBeUpgradedTo().value,
          description = "lsu-online-upgradability-check",
          shouldBeConnected = true,
        )

      case Right(Some(other)) =>
        FutureUnlessShutdown.pure(
          NegativeResult
            .nonRetryable(
              LsuError.WrongPsid.Error(
                s"Node is connected to $other which is incompatible with upgrade from $currentPsid to $successorPsid"
              )
            )
            .asLeft
        )

    }
  }

  /** Check whether the upgrade can be done.
    *   - A left indicates that the upgrade cannot be done (yet). Retryability is encoded in
    *     NegativeResult.
    *   - A right indicates that the upgrade can be attempted or was already done.
    *
    * This method wraps the call to [[canBeUpgradedTo]] to ensure proper connectivity to the
    * synchronizer.
    *
    * Checks are done when the participant is not connected to the synchronizer. This is used in the
    * offline manual LSU where the latest clean synchronizer is picked as upgrade time.
    */
  protected def offlineUpgradabilityCheck()
      : FutureUnlessShutdown[Either[NegativeResult, UpgradabilityCheckResult]] = {
    logger.info("Attempting offline upgradability check")

    disconnectSynchronizer(traceContext).value.flatMap {
      case Left(error) =>
        // Left will lead to a retry
        FutureUnlessShutdown.pure(
          NegativeResult
            .retryable(
              s"Failed to disconnect from $alias to perform upgradability check: $error"
            )
            .asLeft
        )

      case Right(_) =>
        enqueueOperation(
          canBeUpgradedTo().value,
          description = "lsu-offline-upgradability-check",
          shouldBeConnected = false,
        )
    }
  }

  protected def canBeUpgradedTo()
      : EitherT[FutureUnlessShutdown, NegativeResult, UpgradabilityCheckResult]

  /** Check whether the value of the clean synchronizer index is compatible with LSU.
    */
  protected def checkCleanSynchronizerIndex(
      upgradeTime: CantonTimestamp
  ): Either[NegativeResult, Unit] =
    for {
      synchronizerIndex <- Either.fromOption(
        ledgerApiIndexer.asEval.value.ledgerApiStore.cleanSynchronizerIndex(lsid),
        NegativeResult.retryable(s"Unable to get synchronizer index for $lsid"),
      )
      _ <-
        if (synchronizerIndex.recordTime < upgradeTime)
          NegativeResult
            .retryable(
              s"Synchronizer index is not yet at upgrade time: should be at $upgradeTime time but found ${synchronizerIndex.recordTime}"
            )
            .asLeft
        else if (synchronizerIndex.recordTime > upgradeTime)
          NegativeResult
            .nonRetryable(
              LsuError.Internal.Error(
                s"Synchronizer index is past upgrade time: should not be higher than $upgradeTime time but found ${synchronizerIndex.recordTime}"
              )
            )
            .asLeft
        else ().asRight
    } yield ()

  /** Check whether the current psid and the successor psid are compatible.
    */
  protected def checkPsids(): EitherT[FutureUnlessShutdown, NegativeResult, Unit] = for {
    _ <- EitherTUtil.condUnitET[FutureUnlessShutdown](
      currentPsid.logical === request.lsid,
      NegativeResult.nonRetryable(
        LsuError.WrongPsid.Error(
          s"Current psid ($currentPsid) and request lsid (${request.lsid}) are incompatible "
        )
      ),
    )

    _ <- EitherTUtil.condUnitET[FutureUnlessShutdown](
      // we only require that the successor psid is larger, so that in a disaster recovery scenario
      // users can roll forward to a synchronizer that is different from the synchronizer in the
      // LsuAnnouncement topology mapping, if there even is one in the topology store.
      currentPsid < request.successorPsid,
      NegativeResult.nonRetryable(
        LsuError.WrongPsid.Error(
          s"Current psid ($currentPsid) is not smaller than successor psid (${request.successorPsid})"
        )
      ),
    )
  } yield ()

  /** Performs the upgrade. Fails if the upgrade cannot be performed.
    *
    * Prerequisites:
    *   - Time on the current synchronizer has reached the upgrade time.
    *   - `canBeUpgradedTo` returns Right(`ReadyToUpgrade`)
    *   - Node is disconnected from the synchronizer
    */
  override protected def performUpgradeInternal(): EitherT[FutureUnlessShutdown, LsuError, Unit] =
    for {
      _ <- swapConnectionStatuses()

      // Now that the successor is active, handshake and topology copy are no longer needed
      // (any issues will be surfaced when connecting to the successor).
      // Kept after `setStatuses` so a rejected handover leaves the pending operation intact.
      _ <- EitherT.right[LsuError](
        pendingLsuOperationsStore.delete(
          currentPsid,
          PendingLsuOperation.operationKey,
          PendingLsuOperation.operationName,
        )
      )

      _ = metrics.setLsuStatus(
        ParticipantMetrics.LsuStatus.LsuDone,
        request.successorPsid.opaque,
      )
    } yield logger.info(s"${kind.capitalize} upgrade was successful")
}

protected object CheckedLogicalSynchronizerUpgrade {
  // Positive result
  sealed trait UpgradabilityCheckResult extends Product with Serializable
  object UpgradabilityCheckResult {
    final case object ReadyToUpgrade extends UpgradabilityCheckResult
    final case object UpgradeDone extends UpgradabilityCheckResult
  }
}

/** This class implements automatic LSU. It should be called for participants that are not upgrading
  * too late (after the old synchronizer has been decommissioned).
  *
  * @param connectSynchronizer
  *   Function to connect to a synchronizer. Needs to be synchronized using the `executionQueue`.
  */
class AutomaticLogicalSynchronizerUpgrade(
    override val synchronizerConnectionConfigStore: SynchronizerConnectionConfigStore,
    override val ledgerApiIndexer: LifeCycleContainer[LedgerApiIndexer],
    syncPersistentStateManager: SyncPersistentStateManager,
    override val executionQueue: SimpleExecutionQueueWithHandle,
    override val connectedSynchronizersLookup: ConnectedSynchronizersLookup,
    override val connectSynchronizer: TraceContext => EitherT[
      FutureUnlessShutdown,
      SyncServiceError,
      Option[PhysicalSynchronizerId],
    ],
    override val disconnectSynchronizer: TraceContext => EitherT[
      FutureUnlessShutdown,
      SyncServiceError,
      Unit,
    ],
    override val metrics: ParticipantMetrics,
    override val pendingLsuOperationsStore: PendingLsuOperation.Store,
    override val lsuConfig: LsuConfig,
    override val loggerFactory: NamedLoggerFactory,
    disableLegacyAcsCommitmentProcessor: AcsCommitmentConfig.DisableOldAcsCommitmentProcessor,
)(override val request: FullAutomaticLsuRequest)(implicit
    override val executionContext: ExecutionContext,
    override val traceContext: TraceContext,
    override val closeContext: CloseContext,
) extends CheckedLogicalSynchronizerUpgrade[FullAutomaticLsuRequest] {

  private def synchronizerSuccessor: SynchronizerSuccessor = request.successor
  private def upgradeTime: CantonTimestamp = request.successor.upgradeTime

  override def kind: String = "automatic"

  /** Attempt to perform the upgrade from `currentPsid` to `synchronizerSuccessor`.
    *
    * Prerequisites:
    *   - Time on `currentPsid` has reached `synchronizerSuccessor.upgradeTime`
    *   - Successor synchronizer is registered
    *
    * Strategy:
    *   - All failing operations that have a chance to succeed are retried.
    *
    * Note:
    *   - The upgrade involves operations that are retried, so the method can take some time to
    *     complete.
    */
  def upgrade(): EitherT[FutureUnlessShutdown, LsuError, Unit] = {
    logger.info(s"Upgrade from $currentPsid to $successorPsid")

    // Ensure upgrade is not attempted if announcement was revoked
    def ensureUpgradeOngoing(): EitherT[FutureUnlessShutdown, LsuError, Unit] = for {
      topologyStore <- EitherT.fromOption[FutureUnlessShutdown](
        syncPersistentStateManager.get(currentPsid).map(_.topologyStore),
        LsuError.Internal.Error("Unable to find topology store"),
      )

      announcements <- EitherT
        .liftF(
          topologyStore.findPositiveTransactions(
            asOf = upgradeTime,
            asOfInclusive = false,
            isProposal = false,
            types = Seq(TopologyMapping.Code.LsuAnnouncement),
            filterUid = None,
            filterNamespace = None,
          )
        )
        .map(_.collectOfMapping[LsuAnnouncement])
        .map(_.result.map(_.transaction.mapping))

      _ <- announcements match {
        case Seq() =>
          EitherT.leftT[FutureUnlessShutdown, Unit](
            LsuError.Internal.Error("No synchronizer upgrade ongoing"): LsuError
          )
        case Seq(head) =>
          EitherT.cond[FutureUnlessShutdown](
            head.successor === synchronizerSuccessor,
            (),
            LsuError.Internal.Error(
              s"Expected synchronizer successor to be $synchronizerSuccessor but found ${head.successor} in topology state"
            ): LsuError,
          )
        case _more =>
          EitherT.liftF[FutureUnlessShutdown, LsuError, Unit](
            FutureUnlessShutdown.failed(
              new IllegalStateException("Found several SynchronizerUpgradeAnnouncement")
            )
          )
      }
    } yield ()

    performIfNotUpgradedYet(
      for {
        _ <- ensureUpgradeOngoing()
        _ <- super.upgradeInternal()
      } yield (),
      operation = s"automatic upgrade from $currentPsid to $successorPsid",
    )
  }

  /** Check whether the upgrade can be done. A left indicates that the upgrade cannot be done. A
    * right indicates that the upgrade can be attempted or was already done.
    */
  override protected def canBeUpgradedTo()
      : EitherT[FutureUnlessShutdown, NegativeResult, UpgradabilityCheckResult] = {
    val upgradeTime = request.upgradeTime

    def runningCommitmentWatermarkCheck(
        currentSyncPersistentState: SyncPersistentState
    ): EitherT[FutureUnlessShutdown, NegativeResult, Unit] =
      if (
        !AcsCommitmentConfig.DisableOldAcsCommitmentProcessor.isOldProcessorEnabled(
          disableLegacyAcsCommitmentProcessor,
          currentPsid.protocolVersion,
        )
      ) EitherTUtil.unitUS
      else {
        val fut = currentSyncPersistentState.acsCommitmentStore.runningCommitments.watermark.map {
          watermark =>
            val runningCommitmentWatermark = watermark.timestamp
            Either.cond(
              runningCommitmentWatermark === upgradeTime,
              (),
              if (runningCommitmentWatermark < upgradeTime)
                NegativeResult.retryable(
                  s"Running commitment watermark ($runningCommitmentWatermark) did not reach the upgrade time ($upgradeTime) yet"
                )
              else
                NegativeResult.nonRetryable(
                  LsuError.Internal.Error(
                    s"Running commitment watermark ($runningCommitmentWatermark) is already past the upgrade time ($upgradeTime). Upgrade is impossible."
                  )
                ),
            )
        }
        EitherT(fut)
      }

    ifAnythingToBeDone { () =>
      for {
        _ <- checkPsids()

        _ <- EitherT.fromEither[FutureUnlessShutdown](checkCleanSynchronizerIndex(upgradeTime))

        currentSyncPersistentState <- EitherT.fromEither[FutureUnlessShutdown](
          syncPersistentStateManager
            .get(currentPsid)
            .toRight(
              NegativeResult.nonRetryable(
                LsuError.Internal.Error(s"Unable to find persistent state for $currentPsid")
              )
            )
        )

        _ <- runningCommitmentWatermarkCheck(currentSyncPersistentState)

        topologySnapshot = new StoreBasedTopologySnapshot(
          psid = currentSyncPersistentState.psid, // guaranteed to be same as currentPsid
          timestamp = request.upgradeTime,
          store = currentSyncPersistentState.topologyStore,
          packageDependencyResolver = NoPackageDependencies,
          loggerFactory = loggerFactory,
        )

        successors <- EitherT.liftF(
          topologySnapshot.sequencerConnectionSuccessors(request.successorPsid.opaque)
        )

        successorSynchronizerConnectionConfig <- LogicalSynchronizerUpgrade
          .prepareNewSynchronizerConnectionConfig(
            psid = currentPsid,
            successorPsid = successorPsid,
            sequencerSuccessors = successors.fmap(_.mapping),
            configStore = synchronizerConnectionConfigStore,
            warnOnIncomplete = true,
          )

        _ <- storesSuccessorSynchronizerConnectionConfig(
          upgradeTime,
          successorSynchronizerConnectionConfig,
        )
      } yield UpgradabilityCheckResult.ReadyToUpgrade
    }
  }
}

class FinishAutomaticLogicalSynchronizerUpgrade(
    override val synchronizerConnectionConfigStore: SynchronizerConnectionConfigStore,
    override val ledgerApiIndexer: LifeCycleContainer[LedgerApiIndexer],
    override val executionQueue: SimpleExecutionQueueWithHandle,
    override val connectedSynchronizersLookup: ConnectedSynchronizersLookup,
    override val connectSynchronizer: TraceContext => EitherT[
      FutureUnlessShutdown,
      SyncServiceError,
      Option[PhysicalSynchronizerId],
    ],
    override val disconnectSynchronizer: TraceContext => EitherT[
      FutureUnlessShutdown,
      SyncServiceError,
      Unit,
    ],
    override val metrics: ParticipantMetrics,
    override val pendingLsuOperationsStore: PendingLsuOperation.Store,
    override val lsuConfig: LsuConfig,
    override val loggerFactory: NamedLoggerFactory,
)(override val request: FinishAutomaticLsuRequest)(implicit
    override val executionContext: ExecutionContext,
    override val traceContext: TraceContext,
    override val closeContext: CloseContext,
) extends CheckedLogicalSynchronizerUpgrade[FinishAutomaticLsuRequest] {

  override def kind: String = "finish-upgrade"

  /** Finish the upgrade. Fails if the upgrade cannot be performed.
    *
    * Is called to finish an upgrade after a crash.
    *
    * Prerequisite:
    *   - Current/old connection was marked as LsuSource by this class. In particular, it means:
    *     - Time on the current synchronizer has reached the upgrade time.
    *     - `canBeUpgradedTo` returns Right(`ReadyToUpgrade`)
    *     - Node is disconnected from the synchronizer
    */
  def finishUpgradeWithoutChecks(): EitherT[FutureUnlessShutdown, String, Unit] =
    for {
      _disconnect <- EitherT(
        runWithRetries(
          disconnectSynchronizer(traceContext)
            .leftMap(err => NegativeResult.retryable(err.toString))
            .value
        )
      ).leftMap(_.cause)

      _ <- enqueueOperation(
        operation = performUpgradeInternal().leftMap { error =>
          /*
          Because preconditions are checked, a failure of the upgrade is not something that can be automatically
          recovered from (except DB exceptions).
           */
          NegativeResult.nonRetryable(
            LsuError.Internal.Error(
              s"Unable to finish upgrade of $currentPsid to $successorPsid. Not retrying. Cause: $error"
            )
          )
        }.value,
        description = s"finish-lsu-upgrade",
        shouldBeConnected = false,
      ).pipe(EitherT(_)).leftMap(_.error.cause)
    } yield ()

  override protected def canBeUpgradedTo()
      : EitherT[FutureUnlessShutdown, NegativeResult, UpgradabilityCheckResult] =
    EitherT.pure(ReadyToUpgrade)
}

sealed trait ManualLogicalSynchronizerUpgrade[Req <: ManualLsuRequest]
    extends CheckedLogicalSynchronizerUpgrade[Req] {

  def prepareNewSynchronizerConnectionConfig()
      : EitherT[FutureUnlessShutdown, NegativeResult, SynchronizerConnectionConfig] =
    request.successorConnectionConfiguration match {
      case LogicalSynchronizerUpgrade.SequencerSuccessors(sequencerSuccessors) =>
        val successors: Map[SequencerId, LsuSequencerConnectionSuccessor] =
          sequencerSuccessors.map { case (sequencerId, connection) =>
            sequencerId -> LsuSequencerConnectionSuccessor(
              sequencerId,
              successorPsid = request.successorPsid.opaque,
              connection,
            )
          }

        LogicalSynchronizerUpgrade.prepareNewSynchronizerConnectionConfig(
          psid = currentPsid,
          successorPsid = successorPsid,
          sequencerSuccessors = successors,
          configStore = synchronizerConnectionConfigStore,
          warnOnIncomplete = true,
        )

      case LogicalSynchronizerUpgrade.NewConfig(config) =>
        val predecessorDisableAuthorizedStoreDispatching = synchronizerConnectionConfigStore
          .get(currentPsid)
          .exists(_.config.disableAuthorizedStoreDispatching)
        EitherT.pure(
          config.copy(
            psid = Some(successorPsid),
            disableAuthorizedStoreDispatching =
              config.disableAuthorizedStoreDispatching || predecessorDisableAuthorizedStoreDispatching,
          )
        )
    }

}

object ManualLogicalSynchronizerUpgrade {
  def upgrade(
      synchronizerConnectionConfigStore: SynchronizerConnectionConfigStore,
      ledgerApiIndexer: LifeCycleContainer[LedgerApiIndexer],
      executionQueue: SimpleExecutionQueueWithHandle,
      connectedSynchronizersLookup: ConnectedSynchronizersLookup,
      connectSynchronizer: TraceContext => EitherT[FutureUnlessShutdown, SyncServiceError, Option[
        PhysicalSynchronizerId
      ]],
      disconnectSynchronizer: TraceContext => EitherT[FutureUnlessShutdown, SyncServiceError, Unit],
      metrics: ParticipantMetrics,
      pendingLsuOperationsStore: PendingLsuOperation.Store,
      lsuConfig: LsuConfig,
      loggerFactory: NamedLoggerFactory,
  )(
      alias: SynchronizerAlias,
      request: AdminManualLsuRequest,
  )(implicit
      executionContext: ExecutionContext,
      traceContext: TraceContext,
      closeContext: CloseContext,
      elc: ErrorLoggingContext,
  ): EitherT[FutureUnlessShutdown, LsuError, Unit] =
    request.upgradeTime match {
      case Some(_) =>
        for {
          request <- EitherT.fromEither[FutureUnlessShutdown](
            OnlineManualLsuRequest.create(request, alias)
          )
          _ <- new OnlineManualLogicalSynchronizerUpgrade(
            synchronizerConnectionConfigStore,
            ledgerApiIndexer,
            executionQueue,
            connectedSynchronizersLookup,
            connectSynchronizer,
            disconnectSynchronizer,
            metrics,
            pendingLsuOperationsStore,
            lsuConfig,
            loggerFactory.append("lsu", request.successorPsid.suffix),
          )(request).upgrade()
        } yield ()

      case None =>
        for {
          request <- EitherT.fromEither[FutureUnlessShutdown](
            OfflineManualLsuRequest.create(request, alias)
          )
          _ <- new OfflineManualLogicalSynchronizerUpgrade(
            synchronizerConnectionConfigStore,
            ledgerApiIndexer,
            executionQueue,
            connectedSynchronizersLookup,
            connectSynchronizer,
            disconnectSynchronizer,
            metrics,
            pendingLsuOperationsStore,
            lsuConfig,
            loggerFactory.append("lsu", request.successorPsid.suffix),
          )(request).upgrade()
        } yield ()
    }
}

/** Perform a manual logical synchronizer upgrade. This endpoint should ONLY be used when the
  * current synchronizer was declared irrevocably broken.
  *
  * The upgrade process will wait until the clean synchronizer index reaches update time and fail if
  * it is beyond. The waiting requires the node to be connected to the synchronizer (thus the
  * 'online' prefix).
  */
class OnlineManualLogicalSynchronizerUpgrade(
    override val synchronizerConnectionConfigStore: SynchronizerConnectionConfigStore,
    override val ledgerApiIndexer: LifeCycleContainer[LedgerApiIndexer],
    override val executionQueue: SimpleExecutionQueueWithHandle,
    override val connectedSynchronizersLookup: ConnectedSynchronizersLookup,
    override val connectSynchronizer: TraceContext => EitherT[
      FutureUnlessShutdown,
      SyncServiceError,
      Option[PhysicalSynchronizerId],
    ],
    override val disconnectSynchronizer: TraceContext => EitherT[
      FutureUnlessShutdown,
      SyncServiceError,
      Unit,
    ],
    override val metrics: ParticipantMetrics,
    override val pendingLsuOperationsStore: PendingLsuOperation.Store,
    override val lsuConfig: LsuConfig,
    override val loggerFactory: NamedLoggerFactory,
)(
    override val request: OnlineManualLsuRequest
)(implicit
    override val executionContext: ExecutionContext,
    override val traceContext: TraceContext,
    override val closeContext: CloseContext,
) extends ManualLogicalSynchronizerUpgrade[OnlineManualLsuRequest] {
  override def kind: String = "manual-online"

  def upgrade()(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, LsuError, Unit] = {
    logger.info(
      s"Manual upgrade from $currentPsid to ${request.successorPsid} with upgrade time ${request.upgradeTime}"
    )

    performIfNotUpgradedYet(
      super.upgradeInternal(),
      operation = s"manual upgrade from $currentPsid to $successorPsid",
    )
  }

  override protected def canBeUpgradedTo()
      : EitherT[FutureUnlessShutdown, NegativeResult, UpgradabilityCheckResult] =
    ifAnythingToBeDone { () =>
      for {
        _ <- checkPsids()

        _ <- EitherT.fromEither[FutureUnlessShutdown](
          checkCleanSynchronizerIndex(request.upgradeTime)
        )

        successorSynchronizerConnectionConfig <- prepareNewSynchronizerConnectionConfig()

        _ <- storesSuccessorSynchronizerConnectionConfig(
          request.upgradeTime,
          successorSynchronizerConnectionConfig,
        )
      } yield UpgradabilityCheckResult.ReadyToUpgrade
    }
}

/** Perform a manual logical synchronizer upgrade. This endpoint should ONLY be used when the
  * current synchronizer was declared irrevocably broken.
  *
  * The process will not perform any check related to the clean synchronizer index. The clean
  * synchronizer index will be used as upgrade time. To avoid race conditions between the read of
  * the clean synchronizer index and the updates in the stores (in [[performUpgradeInternal]]), the
  * node will disconnect from the synchronizer (thus the `offline` prefix).
  */
class OfflineManualLogicalSynchronizerUpgrade(
    override val synchronizerConnectionConfigStore: SynchronizerConnectionConfigStore,
    override val ledgerApiIndexer: LifeCycleContainer[LedgerApiIndexer],
    override val executionQueue: SimpleExecutionQueueWithHandle,
    override val connectedSynchronizersLookup: ConnectedSynchronizersLookup,
    override val connectSynchronizer: TraceContext => EitherT[
      FutureUnlessShutdown,
      SyncServiceError,
      Option[PhysicalSynchronizerId],
    ],
    override val disconnectSynchronizer: TraceContext => EitherT[
      FutureUnlessShutdown,
      SyncServiceError,
      Unit,
    ],
    override val metrics: ParticipantMetrics,
    override val pendingLsuOperationsStore: PendingLsuOperation.Store,
    override val lsuConfig: LsuConfig,
    override val loggerFactory: NamedLoggerFactory,
)(
    override val request: OfflineManualLsuRequest
)(implicit
    override val executionContext: ExecutionContext,
    override val traceContext: TraceContext,
    override val closeContext: CloseContext,
) extends ManualLogicalSynchronizerUpgrade[OfflineManualLsuRequest] {
  override def kind: String = "manual-offline"

  def upgrade(): EitherT[FutureUnlessShutdown, LsuError, Unit] = {
    logger.info(s"Manual upgrade from $currentPsid to $successorPsid")

    performIfNotUpgradedYet(
      super.upgradeInternal(),
      operation = s"manual upgrade from $currentPsid to $successorPsid",
    )
  }

  // This method MUST be called when the node is disconnected from the synchronizer
  override protected def canBeUpgradedTo()
      : EitherT[FutureUnlessShutdown, NegativeResult, UpgradabilityCheckResult] =
    ifAnythingToBeDone { () =>
      for {
        _ <- checkPsids()

        successorSynchronizerConnectionConfig <- prepareNewSynchronizerConnectionConfig()

        // Ensure the node will not connect to the current synchronizer...
        _ <- synchronizerConnectionConfigStore
          .setStatus(
            request.alias,
            KnownPhysicalSynchronizerId(currentPsid),
            expectedStatuses = NonEmpty(
              Set,
              SynchronizerConnectionConfigStore.Active,
              SynchronizerConnectionConfigStore.LsuSource,
            ),
            newStatus = SynchronizerConnectionConfigStore.LsuSource,
          )
          .leftMap(err =>
            NegativeResult.nonRetryable(
              LsuError.MalformedRequest
                .Error(s"Unable to mark current synchronizer $currentPsid as inactive: $err")
            )
          )

        // ... so that the clean synchronizer index will not progress anymore
        upgradeTime <- EitherT.fromEither[FutureUnlessShutdown](
          ledgerApiIndexer.asEval.value.ledgerApiStore
            .cleanSynchronizerIndex(request.lsid)
            .map(_.recordTime)
            .toRight(
              NegativeResult.retryable(s"Unable to get synchronizer index for ${request.lsid}")
            )
        )

        _ <- storesSuccessorSynchronizerConnectionConfig(
          upgradeTime,
          successorSynchronizerConnectionConfig,
        )
      } yield UpgradabilityCheckResult.ReadyToUpgrade
    }
}

/** This class implements late manual LSU. It should be called for participants that are upgrading
  * manually:
  *   - because automatic LSU failed, or
  *   - because the node is upgrading after the old synchronizer has been decommissioned.
  *
  * The use cases imply that the class should be used only when:
  *   - Upgrade time has been reached.
  *   - The node has processed everything it could process on the old synchronizer.
  */
class UncheckedLateLogicalSynchronizerUpgrade(
    override val synchronizerConnectionConfigStore: SynchronizerConnectionConfigStore,
    override val executionQueue: SimpleExecutionQueueWithHandle,
    override val connectedSynchronizersLookup: ConnectedSynchronizersLookup,
    override val disconnectSynchronizer: TraceContext => EitherT[
      FutureUnlessShutdown,
      SyncServiceError,
      Unit,
    ],
    metrics: ParticipantMetrics,
    override val pendingLsuOperationsStore: PendingLsuOperation.Store,
    override val lsuConfig: LsuConfig,
    override val loggerFactory: NamedLoggerFactory,
)(override val request: LateLsuRequest)(implicit
    override val executionContext: ExecutionContext,
    override val traceContext: TraceContext,
    override val closeContext: CloseContext,
) extends LogicalSynchronizerUpgrade[LateLsuRequest] {

  override def kind: String = "late"

  def upgrade(): EitherT[FutureUnlessShutdown, LsuError, Unit] =
    EitherT(runWithRetries(performUpgrade().value))

  override protected def performUpgradeInternal(): EitherT[FutureUnlessShutdown, LsuError, Unit] = {
    val successorAlias = request.successorConfig.synchronizerAlias

    val handover: EitherT[FutureUnlessShutdown, LsuError, Unit] =
      synchronizerConnectionConfigStore.get(successorPsid) match {
        case Right(_) =>
          swapConnectionStatuses()

        case Left(_: UnknownPsid) =>
          logger.info(s"Marking synchronizer connection $currentPsid as inactive")
          for {
            // Allow LsuSource alongside Active for retries or recovery after a failed automatic LSU.
            _ <- synchronizerConnectionConfigStore
              .setStatus(
                successorAlias,
                KnownPhysicalSynchronizerId(currentPsid),
                expectedStatuses = NonEmpty(
                  Set,
                  SynchronizerConnectionConfigStore.Active,
                  SynchronizerConnectionConfigStore.LsuSource,
                ),
                newStatus = SynchronizerConnectionConfigStore.LsuSource,
              )
              .leftMap(err => LsuError.Internal.Error(err.message): LsuError)

            _ = logger.info(s"Storing synchronizer connection config for $successorPsid")
            predecessorDisableAuthorizedStoreDispatching = synchronizerConnectionConfigStore
              .get(currentPsid)
              .exists(_.config.disableAuthorizedStoreDispatching)
            _ <- synchronizerConnectionConfigStore
              .put(
                request.successorConfig.copy(disableAuthorizedStoreDispatching =
                  request.successorConfig.disableAuthorizedStoreDispatching ||
                    predecessorDisableAuthorizedStoreDispatching
                ),
                SynchronizerConnectionConfigStore.Active,
                KnownPhysicalSynchronizerId(successorPsid),
                Some(
                  SynchronizerPredecessor(
                    currentPsid,
                    request.upgradeTime,
                    isLateUpgrade = true,
                  )
                ),
              )
              .leftMap(err =>
                LsuError.Internal
                  .Error(s"Unable to store connection config for $successorPsid: $err"): LsuError
              )
          } yield ()
      }

    for {
      _ <- handover

      /*
       * Now that the successor is active, handshake and topology copy are no longer needed
       * (any issues will be surfaced when connecting to the successor).
       * Kept after `handover` so a failed upgrade leaves the pending operation intact.
       */
      _ <- EitherT.right[LsuError](
        pendingLsuOperationsStore.delete(
          currentPsid,
          PendingLsuOperation.operationKey,
          PendingLsuOperation.operationName,
        )
      )

      _ = metrics.setLsuStatus(
        ParticipantMetrics.LsuStatus.LsuDone,
        request.successorPsid.opaque,
      )
    } yield logger.info("Late upgrade was successful")
  }
}

object LogicalSynchronizerUpgrade {

  /** Indicate that an operations or a check (e.g., whether upgrade can be done) has negative
    * result.
    * @param details
    *   Context about the failure.
    * @param isRetryable
    *   - True when the operation can be retried (e.g., if the upgrade is not ready *yet*)
    *   - False when the operation should not be retried (e.g., invariant of a store violated)
    */
  final case class NegativeResult private (error: LsuError, isRetryable: Boolean)

  object NegativeResult {

    /** Indicates an error that will be retried */
    def retryable(msg: String)(implicit elc: ErrorLoggingContext): NegativeResult =
      NegativeResult(LsuError.Transient.Error(msg), isRetryable = true)

    def nonRetryable(error: LsuError): NegativeResult = NegativeResult(error, isRetryable = false)
  }

  sealed trait LsuRequest {
    def currentPsid: PhysicalSynchronizerId
    def successorPsid: PhysicalSynchronizerId

    def alias: SynchronizerAlias
    def lsid: SynchronizerId = successorPsid.logical

    def isOnline: Boolean
  }

  sealed trait AutomaticLsu extends LsuRequest

  final case class FullAutomaticLsuRequest(
      alias: SynchronizerAlias,
      currentPsid: PhysicalSynchronizerId,
      successor: SynchronizerSuccessor,
      override val successorPsid: PhysicalSynchronizerId,
  ) extends AutomaticLsu {
    def upgradeTime: CantonTimestamp = successor.upgradeTime

    override def isOnline: Boolean = true
  }

  // Finish the LSU without checks (e.g., after a crash)
  final case class FinishAutomaticLsuRequest(
      alias: SynchronizerAlias,
      currentPsid: PhysicalSynchronizerId,
      successorPsid: PhysicalSynchronizerId,
  ) extends AutomaticLsu {
    override def isOnline: Boolean = true
  }

  sealed trait SuccessorConnectionConfiguration extends Product with Serializable {
    def compatibilityCheck(alias: SynchronizerAlias)(implicit
        elc: ErrorLoggingContext
    ): Either[LsuError, Unit]
  }

  final case class SequencerSuccessors(sequencerSuccessors: Map[SequencerId, GrpcConnection])
      extends SuccessorConnectionConfiguration {
    override def compatibilityCheck(alias: SynchronizerAlias)(implicit
        elc: ErrorLoggingContext
    ): Either[LsuError, Unit] = Right(())
  }
  final case class NewConfig(config: SynchronizerConnectionConfig)
      extends SuccessorConnectionConfiguration {
    override def compatibilityCheck(alias: SynchronizerAlias)(implicit
        elc: ErrorLoggingContext
    ): Either[LsuError, Unit] =
      Either.cond(
        config.synchronizerAlias === alias,
        (),
        LsuError.MalformedRequest.Error(
          s"synchronizer alias $alias is not compatible with the alias in the configuration (${config.synchronizerAlias})"
        ),
      )
  }

  sealed trait ManualLsuRequest extends LsuRequest {
    def successorConnectionConfiguration: SuccessorConnectionConfiguration
  }

  final case class OnlineManualLsuRequest private (
      alias: SynchronizerAlias,
      currentPsid: PhysicalSynchronizerId,
      successorPsid: PhysicalSynchronizerId,
      upgradeTime: CantonTimestamp,
      successorConnectionConfiguration: SuccessorConnectionConfiguration,
  ) extends ManualLsuRequest {
    override def isOnline: Boolean = true
  }

  object OnlineManualLsuRequest {
    def create(
        request: AdminManualLsuRequest,
        alias: SynchronizerAlias,
    )(implicit elc: ErrorLoggingContext): Either[LsuError, OnlineManualLsuRequest] =
      for {
        upgradeTime <- request.upgradeTime.toRight(
          LsuError.MalformedRequest.Error("Upgrade time should be defined for online LSU")
        )
        _ <- request.successorConnectionConfiguration.compatibilityCheck(alias)
      } yield OnlineManualLsuRequest(
        alias = alias,
        currentPsid = request.currentPsid,
        successorPsid = request.successorPsid,
        upgradeTime = upgradeTime,
        successorConnectionConfiguration = request.successorConnectionConfiguration,
      )
  }

  final case class OfflineManualLsuRequest private (
      alias: SynchronizerAlias,
      currentPsid: PhysicalSynchronizerId,
      successorPsid: PhysicalSynchronizerId,
      successorConnectionConfiguration: SuccessorConnectionConfiguration,
  ) extends ManualLsuRequest {
    override def isOnline: Boolean = false
  }

  object OfflineManualLsuRequest {
    def create(
        request: AdminManualLsuRequest,
        alias: SynchronizerAlias,
    )(implicit elc: ErrorLoggingContext): Either[LsuError, OfflineManualLsuRequest] =
      for {
        _ <- request.upgradeTime
          .map(ts =>
            LsuError.MalformedRequest
              .Error(s"Upgrade time should not be defined for offline LSU but found $ts")
          )
          .toLeft(())
        _ <- request.successorConnectionConfiguration.compatibilityCheck(alias)
      } yield OfflineManualLsuRequest(
        alias = alias,
        currentPsid = request.currentPsid,
        successorPsid = request.successorPsid,
        successorConnectionConfiguration = request.successorConnectionConfiguration,
      )
  }

  final case class LateLsuRequest(
      successorConfig: SynchronizerConnectionConfig,
      currentPsid: PhysicalSynchronizerId,
      successor: SynchronizerSuccessor,
      override val successorPsid: PhysicalSynchronizerId,
  ) extends LsuRequest {
    def alias: SynchronizerAlias = successorConfig.synchronizerAlias

    override def isOnline: Boolean = false

    def upgradeTime: CantonTimestamp = successor.upgradeTime
  }

  /** Prepare the new synchronizer connection config.
    * @param sequencerSuccessors
    *   List of known connections for the successor sequencers
    * @param warnOnIncomplete
    *   If true, will WARN if not all sequencers have a known successor.
    */
  def prepareNewSynchronizerConnectionConfig(
      psid: PhysicalSynchronizerId,
      successorPsid: PhysicalSynchronizerId,
      sequencerSuccessors: Map[SequencerId, LsuSequencerConnectionSuccessor],
      configStore: SynchronizerConnectionConfigStore,
      warnOnIncomplete: Boolean,
  )(implicit
      ec: ExecutionContext,
      elc: ErrorLoggingContext,
  ): EitherT[FutureUnlessShutdown, NegativeResult, SynchronizerConnectionConfig] =
    for {
      currentConfig <- EitherT.fromEither[FutureUnlessShutdown](
        configStore
          .get(psid)
          .leftMap(err =>
            NegativeResult.nonRetryable(
              LsuError.Internal
                .Error(s"Synchronizer connection configuration store error: ${err.message}")
            )
          )
      )
      currentSequencerConnections = currentConfig.config.sequencerConnections

      _ = elc.info(
        s"Trying to register successor config. Known sequencers are ${currentSequencerConnections.aliasToConnection.keySet} with threshold ${currentSequencerConnections.sequencerTrustThreshold}"
      )

      (withoutId, withoutSuccessor, newConnections) = currentSequencerConnections.aliasToConnection
        .foldLeft(
          // initial values
          (
            List.empty[SequencerAlias],
            List.empty[SequencerId],
            List.empty[SequencerConnection],
          )
        ) {
          // iterate over (accumulator, (key, value)) from the map currentSequencerConnections.aliasToConnection
          case ((withoutId, withoutSuccessor, successorConnections), (alias, currentConnection)) =>
            // look at the sequencerId in this connection assigned to this alias
            currentConnection.sequencerId match {

              case Some(sequencerId) =>
                sequencerSuccessors.get(sequencerId) match {
                  case Some(successor) =>
                    val newConnection = successor.toGrpcSequencerConnection(alias)

                    // new accumulator for the next item in foldLeft: new connection to the successor is added to the connections list
                    (withoutId, withoutSuccessor, newConnection +: successorConnections)

                  // if the sequencerId is not assigned any successor, add it to the list of "orphaned" sequencerIds for this alias
                  case None => (withoutId, sequencerId +: withoutSuccessor, successorConnections)
                }
              // case where the current connection for this alias has no sequencerId assigned: add the alias to the list of "orphaned" aliases
              case None => (alias +: withoutId, withoutSuccessor, successorConnections)
            }
        }

      _ = elc.info(
        s"Sequencers without known id: $withoutId. Sequencers without known successor: $withoutSuccessor. Successors known for: ${newConnections
            .map(_.sequencerAlias)}"
      )

      newConnectionsNE <- EitherT.fromOption[FutureUnlessShutdown](
        NonEmpty.from(newConnections),
        // if there are no new connections with known successors, i.e. list newConnections is empty, return an error
        NegativeResult.nonRetryable(
          LsuError.MalformedRequest.Error("No sequencer successor was found")
        ),
      )

      newSequencerConnections <-
        if (newConnectionsNE.sizeIs >= currentSequencerConnections.sequencerTrustThreshold.unwrap) {
          EitherT.fromEither[FutureUnlessShutdown](
            currentSequencerConnections
              .modifyConnections(newConnectionsNE)
              .leftMap(err =>
                NegativeResult.nonRetryable(
                  LsuError.MalformedRequest
                    .Error(s"Unable to build new sequencer connections: $err")
                )
              )
          )
        } else {
          EitherT.leftT[FutureUnlessShutdown, SequencerConnections](
            NegativeResult.nonRetryable(
              LsuError.MalformedRequest.Error(
                s"Not enough successors sequencers (${newConnections.size}) to meet the sequencer threshold (${currentSequencerConnections.sequencerTrustThreshold})"
              )
            )
          )
        }

      lostConnections = currentSequencerConnections.aliasToConnection.keySet.diff(
        newSequencerConnections.aliasToConnection.keySet
      )

      _ = if (lostConnections.nonEmpty && warnOnIncomplete) {
        elc.warn(
          s"Missing successor information for the following sequencers: $lostConnections. They will be removed from the pool of sequencers."
        )
      }
    } yield currentConfig.config.copy(
      sequencerConnections = newSequencerConnections,
      psid = Some(successorPsid),
    )
}
