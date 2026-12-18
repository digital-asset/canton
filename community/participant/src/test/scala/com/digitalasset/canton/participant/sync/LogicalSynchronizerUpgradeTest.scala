// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.sync

import cats.data.EitherT
import com.digitalasset.canton.concurrent.FutureSupervisor
import com.digitalasset.canton.config.CantonRequireTypes.NonEmptyString
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, Port}
import com.digitalasset.canton.config.SynchronizerTimeTrackerConfig
import com.digitalasset.canton.data.{CantonTimestamp, SynchronizerSuccessor}
import com.digitalasset.canton.error.LsuError
import com.digitalasset.canton.lifecycle.{CloseContext, FlagCloseable, FutureUnlessShutdown}
import com.digitalasset.canton.networking.Endpoint
import com.digitalasset.canton.participant.LifeCycleContainer
import com.digitalasset.canton.participant.config.LsuConfig
import com.digitalasset.canton.participant.ledger.api.LedgerApiIndexer
import com.digitalasset.canton.participant.metrics.ParticipantTestMetrics
import com.digitalasset.canton.participant.store.SynchronizerConnectionConfigStore.{
  Active,
  Inactive,
  LsuSource,
  LsuTarget,
  Status,
}
import com.digitalasset.canton.participant.store.memory.InMemorySynchronizerConnectionConfigStore
import com.digitalasset.canton.participant.sync.CheckedLogicalSynchronizerUpgrade.UpgradabilityCheckResult
import com.digitalasset.canton.participant.sync.CheckedLogicalSynchronizerUpgrade.UpgradabilityCheckResult.ReadyToUpgrade
import com.digitalasset.canton.participant.sync.LogicalSynchronizerUpgrade.{
  FinishAutomaticLsuRequest,
  LateLsuRequest,
  NegativeResult,
}
import com.digitalasset.canton.participant.synchronizer.{
  PendingLsuOperation,
  SynchronizerAliasResolution,
  SynchronizerConnectionConfig,
}
import com.digitalasset.canton.sequencing.{GrpcSequencerConnection, SequencerConnections}
import com.digitalasset.canton.time.NonNegativeFiniteDuration
import com.digitalasset.canton.topology.{
  DefaultTestIdentities,
  KnownPhysicalSynchronizerId,
  PhysicalSynchronizerId,
  SynchronizerId,
}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.{EitherTUtil, FailureMode, SimpleExecutionQueueWithHandle}
import com.digitalasset.canton.{
  BaseTest,
  FailOnShutdown,
  HasExecutionContext,
  SequencerAlias,
  SynchronizerAlias,
}
import com.digitalasset.nonempty.NonEmpty
import org.scalatest.wordspec.AsyncWordSpec

import java.util.concurrent.atomic.AtomicBoolean

final class LogicalSynchronizerUpgradeTest
    extends AsyncWordSpec
    with BaseTest
    with HasExecutionContext
    with FailOnShutdown {

  private val daAlias = SynchronizerAlias.tryCreate("da")
  private val currentPsid = PhysicalSynchronizerId(
    logical = SynchronizerId(DefaultTestIdentities.uid),
    protocolVersion = testedProtocolVersion,
    serial = NonNegativeInt.one,
  )
  private val successorPsid = currentPsid.incrementSerial.value

  private val connection = GrpcSequencerConnection(
    NonEmpty(Set, Endpoint("host1", Port.tryCreate(500))),
    transportSecurity = false,
    None,
    SequencerAlias.tryCreate("sequencer1"),
    sequencerId = None,
  )

  private def mkConfig(psid: PhysicalSynchronizerId): SynchronizerConnectionConfig =
    SynchronizerConnectionConfig(
      daAlias,
      SequencerConnections.single(connection),
      manualConnect = false,
      Some(psid),
      42,
      Some(NonNegativeFiniteDuration.tryOfSeconds(1)),
      Some(NonNegativeFiniteDuration.tryOfSeconds(5)),
      SynchronizerTimeTrackerConfig(),
    )

  private def mkFixture(isConnected: Boolean = false): (
      InMemorySynchronizerConnectionConfigStore,
      PendingLsuOperation.Store,
      ConnectedSynchronizersLookup,
      SimpleExecutionQueueWithHandle,
      FlagCloseable,
  ) = {
    val store = new InMemorySynchronizerConnectionConfigStore(
      mock[SynchronizerAliasResolution],
      loggerFactory,
    )
    val pendingOpsStore = mock[PendingLsuOperation.Store]
    when(
      pendingOpsStore.delete(
        any[PhysicalSynchronizerId],
        any[String],
        any[NonEmptyString],
      )(any[TraceContext])
    ).thenReturn(FutureUnlessShutdown.unit)

    val connectedLookup = mock[ConnectedSynchronizersLookup]
    when(connectedLookup.isConnected(any[SynchronizerId])).thenReturn(isConnected)

    val queue = new SimpleExecutionQueueWithHandle(
      name = "lsu-test-queue",
      futureSupervisor = FutureSupervisor.Noop,
      timeouts = timeouts,
      loggerFactory = loggerFactory,
      logTaskTiming = false,
      failureMode = FailureMode.ContinueAfterFailure,
    )
    val flagCloseable = FlagCloseable(logger, timeouts)
    (store, pendingOpsStore, connectedLookup, queue, flagCloseable)
  }

  private final class TestCheckedUpgrade(
      store: InMemorySynchronizerConnectionConfigStore,
      pendingOpsStore: PendingLsuOperation.Store,
      connectedLookup: ConnectedSynchronizersLookup,
      queue: SimpleExecutionQueueWithHandle,
      connectSynchronizer: TraceContext => EitherT[
        FutureUnlessShutdown,
        SyncServiceError,
        Option[PhysicalSynchronizerId],
      ],
  )(implicit closeContext: CloseContext)
      extends FinishAutomaticLogicalSynchronizerUpgrade(
        synchronizerConnectionConfigStore = store,
        ledgerApiIndexer = mock[LifeCycleContainer[LedgerApiIndexer]],
        executionQueue = queue,
        connectedSynchronizersLookup = connectedLookup,
        connectSynchronizer = connectSynchronizer,
        disconnectSynchronizer = _ => EitherTUtil.unitUS,
        metrics = ParticipantTestMetrics,
        pendingLsuOperationsStore = pendingOpsStore,
        lsuConfig = LsuConfig(),
        loggerFactory = loggerFactory,
      )(FinishAutomaticLsuRequest(daAlias, currentPsid, successorPsid)) {
    override protected def canBeUpgradedTo()
        : EitherT[FutureUnlessShutdown, NegativeResult, UpgradabilityCheckResult] =
      ifAnythingToBeDone(() => EitherT.pure(ReadyToUpgrade))

    def runUpgradeInternal(): EitherT[FutureUnlessShutdown, LsuError, Unit] =
      upgradeInternal()
  }

  private def mkCheckedUpgrade(
      store: InMemorySynchronizerConnectionConfigStore,
      pendingOpsStore: PendingLsuOperation.Store,
      connectedLookup: ConnectedSynchronizersLookup,
      queue: SimpleExecutionQueueWithHandle,
      connectSynchronizer: TraceContext => EitherT[
        FutureUnlessShutdown,
        SyncServiceError,
        Option[PhysicalSynchronizerId],
      ],
  )(implicit closeContext: CloseContext): TestCheckedUpgrade =
    new TestCheckedUpgrade(store, pendingOpsStore, connectedLookup, queue, connectSynchronizer)

  "CheckedLogicalSynchronizerUpgrade" should {
    "leave currentPsid Active and preserve pending LSU op when successor is Inactive" in {
      val (store, pendingOpsStore, connectedLookup, queue, flagCloseable) = mkFixture()
      implicit val closeContext: CloseContext = CloseContext(flagCloseable)

      val upgrade = new FinishAutomaticLogicalSynchronizerUpgrade(
        synchronizerConnectionConfigStore = store,
        ledgerApiIndexer = mock[LifeCycleContainer[LedgerApiIndexer]],
        executionQueue = queue,
        connectedSynchronizersLookup = connectedLookup,
        connectSynchronizer = _ => EitherT.pure(None),
        disconnectSynchronizer = _ => EitherTUtil.unitUS,
        metrics = ParticipantTestMetrics,
        pendingLsuOperationsStore = pendingOpsStore,
        lsuConfig = LsuConfig(),
        loggerFactory = loggerFactory,
      )(FinishAutomaticLsuRequest(daAlias, currentPsid, successorPsid))

      for {
        _ <- store
          .put(mkConfig(currentPsid), Active, KnownPhysicalSynchronizerId(currentPsid), None)
          .valueOrFail("put currentPsid Active")
        // Simulate cancelled/superseded successor
        _ <- store
          .put(mkConfig(successorPsid), Inactive, KnownPhysicalSynchronizerId(successorPsid), None)
          .valueOrFail("put successorPsid Inactive")

        result <- upgrade.finishUpgradeWithoutChecks().value
      } yield {
        queue.close()
        flagCloseable.close()

        result.left.value should include("Unable to transition synchronizer")
        store.get(currentPsid).value.status shouldBe Active
        store.get(successorPsid).value.status shouldBe Inactive
        verify(pendingOpsStore, never).delete(
          any[PhysicalSynchronizerId],
          any[String],
          any[NonEmptyString],
        )(any[TraceContext])
        succeed
      }
    }

    "atomically transition statuses and delete pending LSU op on success" in {
      val (store, pendingOpsStore, connectedLookup, queue, flagCloseable) = mkFixture()
      implicit val closeContext: CloseContext = CloseContext(flagCloseable)

      val upgrade = new FinishAutomaticLogicalSynchronizerUpgrade(
        synchronizerConnectionConfigStore = store,
        ledgerApiIndexer = mock[LifeCycleContainer[LedgerApiIndexer]],
        executionQueue = queue,
        connectedSynchronizersLookup = connectedLookup,
        connectSynchronizer = _ => EitherT.pure(None),
        disconnectSynchronizer = _ => EitherTUtil.unitUS,
        metrics = ParticipantTestMetrics,
        pendingLsuOperationsStore = pendingOpsStore,
        lsuConfig = LsuConfig(),
        loggerFactory = loggerFactory,
      )(FinishAutomaticLsuRequest(daAlias, currentPsid, successorPsid))

      for {
        _ <- store
          .put(mkConfig(currentPsid), Active, KnownPhysicalSynchronizerId(currentPsid), None)
          .valueOrFail("put currentPsid Active")
        _ <- store
          .put(mkConfig(successorPsid), LsuTarget, KnownPhysicalSynchronizerId(successorPsid), None)
          .valueOrFail("put successorPsid LsuTarget")

        _ <- upgrade.finishUpgradeWithoutChecks().valueOrFail("finish upgrade")
      } yield {
        queue.close()
        flagCloseable.close()

        store.get(currentPsid).value.status shouldBe LsuSource
        store.get(successorPsid).value.status shouldBe Active
        verify(pendingOpsStore, times(1)).delete(
          eqTo(currentPsid),
          eqTo(PendingLsuOperation.operationKey),
          eqTo(PendingLsuOperation.operationName),
        )(any[TraceContext])
        succeed
      }
    }
  }

  "UncheckedLateLogicalSynchronizerUpgrade" should {
    "leave currentPsid Active and preserve pending LSU op when pre-existing successor is Inactive" in {
      val (store, pendingOpsStore, connectedLookup, queue, flagCloseable) = mkFixture()
      implicit val closeContext: CloseContext = CloseContext(flagCloseable)

      val upgrade = new UncheckedLateLogicalSynchronizerUpgrade(
        synchronizerConnectionConfigStore = store,
        executionQueue = queue,
        connectedSynchronizersLookup = connectedLookup,
        disconnectSynchronizer = _ => EitherTUtil.unitUS,
        metrics = ParticipantTestMetrics,
        pendingLsuOperationsStore = pendingOpsStore,
        lsuConfig = LsuConfig(),
        loggerFactory = loggerFactory,
      )(
        LateLsuRequest(
          successorConfig = mkConfig(successorPsid),
          currentPsid = currentPsid,
          successor = SynchronizerSuccessor(successorPsid.opaque, CantonTimestamp.Epoch),
          successorPsid = successorPsid,
        )
      )

      for {
        _ <- store
          .put(mkConfig(currentPsid), Active, KnownPhysicalSynchronizerId(currentPsid), None)
          .valueOrFail("put currentPsid Active")
        _ <- store
          .put(mkConfig(successorPsid), Inactive, KnownPhysicalSynchronizerId(successorPsid), None)
          .valueOrFail("put successorPsid Inactive")

        result <- upgrade.upgrade().value
      } yield {
        queue.close()
        flagCloseable.close()

        result.left.value.cause should include("Unable to transition synchronizer")
        store.get(currentPsid).value.status shouldBe Active
        store.get(successorPsid).value.status shouldBe Inactive
        verify(pendingOpsStore, never).delete(
          any[PhysicalSynchronizerId],
          any[String],
          any[NonEmptyString],
        )(any[TraceContext])
        succeed
      }
    }
  }

  "LogicalSynchronizerUpgrade.performIfNotUpgradedYet" should {
    "skip upgrade and delete stale pending LSU operation when successor is already Active" in {
      val (store, pendingOpsStore, connectedLookup, queue, flagCloseable) = mkFixture()
      implicit val closeContext: CloseContext = CloseContext(flagCloseable)
      val disconnectCalled = new AtomicBoolean(false)

      val upgrade = new UncheckedLateLogicalSynchronizerUpgrade(
        synchronizerConnectionConfigStore = store,
        executionQueue = queue,
        connectedSynchronizersLookup = connectedLookup,
        disconnectSynchronizer = _ => {
          disconnectCalled.set(true)
          EitherTUtil.unitUS
        },
        metrics = ParticipantTestMetrics,
        pendingLsuOperationsStore = pendingOpsStore,
        lsuConfig = LsuConfig(),
        loggerFactory = loggerFactory,
      )(
        LateLsuRequest(
          successorConfig = mkConfig(successorPsid),
          currentPsid = currentPsid,
          successor = SynchronizerSuccessor(successorPsid.opaque, CantonTimestamp.Epoch),
          successorPsid = successorPsid,
        )
      )

      for {
        _ <- store
          .put(mkConfig(currentPsid), LsuSource, KnownPhysicalSynchronizerId(currentPsid), None)
          .valueOrFail("put currentPsid LsuSource")
        _ <- store
          .put(mkConfig(successorPsid), Active, KnownPhysicalSynchronizerId(successorPsid), None)
          .valueOrFail("put successorPsid Active")
        _ <- upgrade.upgrade().valueOrFail("retry late upgrade when successor is already Active")
      } yield {
        queue.close()
        flagCloseable.close()
        disconnectCalled.get() shouldBe false
        store.get(currentPsid).value.status shouldBe LsuSource
        store.get(successorPsid).value.status shouldBe Active
        verify(pendingOpsStore, times(1)).delete(
          eqTo(currentPsid),
          eqTo(PendingLsuOperation.operationKey),
          eqTo(PendingLsuOperation.operationName),
        )(any[TraceContext])
        succeed
      }
    }
  }

  "CheckedLogicalSynchronizerUpgrade.upgradeInternal" should {
    "delete stale pending LSU operation when successor becomes Active during upgradability check" in {
      val (store, pendingOpsStore, connectedLookup, queue, flagCloseable) = mkFixture()
      implicit val closeContext: CloseContext = CloseContext(flagCloseable)

      val upgrade = mkCheckedUpgrade(
        store,
        pendingOpsStore,
        connectedLookup,
        queue,
        connectSynchronizer = _ =>
          EitherT.right[SyncServiceError](
            if (store.get(successorPsid).map(_.status).contains(LsuTarget)) {
              for {
                _ <- store
                  .setStatus(
                    daAlias,
                    KnownPhysicalSynchronizerId(currentPsid),
                    expectedStatuses = NonEmpty(Set, Active: Status),
                    newStatus = LsuSource,
                  )
                  .valueOrFail("mark currentPsid LsuSource")
                _ <- store
                  .setStatus(
                    daAlias,
                    KnownPhysicalSynchronizerId(successorPsid),
                    expectedStatuses = NonEmpty(Set, LsuTarget: Status),
                    newStatus = Active,
                  )
                  .valueOrFail("mark successorPsid Active")
              } yield Some(successorPsid)
            } else FutureUnlessShutdown.pure(Some(successorPsid))
          ),
      )

      for {
        _ <- store
          .put(mkConfig(currentPsid), Active, KnownPhysicalSynchronizerId(currentPsid), None)
          .valueOrFail("put currentPsid Active")
        _ <- store
          .put(mkConfig(successorPsid), LsuTarget, KnownPhysicalSynchronizerId(successorPsid), None)
          .valueOrFail("put successorPsid LsuTarget")
        _ <- upgrade.runUpgradeInternal().valueOrFail("upgradeInternal with concurrent activation")
      } yield {
        queue.close()
        flagCloseable.close()
        verify(pendingOpsStore, times(1)).delete(
          eqTo(currentPsid),
          eqTo(PendingLsuOperation.operationKey),
          eqTo(PendingLsuOperation.operationName),
        )(any[TraceContext])
        succeed
      }
    }

    "not delete pending LSU operation when successor becomes Inactive during upgradability check" in {
      val (store, pendingOpsStore, connectedLookup, queue, flagCloseable) =
        mkFixture(isConnected = true)
      implicit val closeContext: CloseContext = CloseContext(flagCloseable)

      val upgrade = mkCheckedUpgrade(
        store,
        pendingOpsStore,
        connectedLookup,
        queue,
        connectSynchronizer = _ =>
          EitherT.right[SyncServiceError](
            if (store.get(successorPsid).map(_.status).contains(LsuTarget)) {
              store
                .setStatus(
                  daAlias,
                  KnownPhysicalSynchronizerId(successorPsid),
                  expectedStatuses = NonEmpty(Set, LsuTarget: Status),
                  newStatus = Inactive,
                )
                .valueOrFail("mark successorPsid Inactive")
                .map(_ => Some(currentPsid))
            } else FutureUnlessShutdown.pure(Some(currentPsid))
          ),
      )

      for {
        _ <- store
          .put(mkConfig(currentPsid), Active, KnownPhysicalSynchronizerId(currentPsid), None)
          .valueOrFail("put currentPsid Active")
        _ <- store
          .put(mkConfig(successorPsid), LsuTarget, KnownPhysicalSynchronizerId(successorPsid), None)
          .valueOrFail("put successorPsid LsuTarget")
        _ <- upgrade
          .runUpgradeInternal()
          .valueOrFail("upgradeInternal with concurrent cancellation")
      } yield {
        queue.close()
        flagCloseable.close()
        verify(pendingOpsStore, never).delete(
          any[PhysicalSynchronizerId],
          any[String],
          any[NonEmptyString],
        )(any[TraceContext])
        succeed
      }
    }
  }
}
