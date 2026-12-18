// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.sync

import cats.Eval
import cats.data.OptionT
import com.digitalasset.canton.concurrent.FutureSupervisor
import com.digitalasset.canton.config.CantonRequireTypes.NonEmptyString
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, Port}
import com.digitalasset.canton.config.{SynchronizerTimeTrackerConfig, TestingConfigInternal}
import com.digitalasset.canton.crypto.SyncCryptoApiParticipantProvider
import com.digitalasset.canton.data.SynchronizerPredecessor
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.networking.Endpoint
import com.digitalasset.canton.participant.admin.{PackageService, ResourceManagementService}
import com.digitalasset.canton.participant.config.LsuHandshake
import com.digitalasset.canton.participant.ledger.api.LedgerApiIndexer
import com.digitalasset.canton.participant.metrics.ParticipantTestMetrics
import com.digitalasset.canton.participant.protocol.validation.ExternalCallValidator
import com.digitalasset.canton.participant.store.SynchronizerConnectionConfigStore.{
  Active,
  LsuSource,
  LsuTarget,
  Status,
}
import com.digitalasset.canton.participant.store.memory.InMemorySynchronizerConnectionConfigStore
import com.digitalasset.canton.participant.store.{
  ParticipantNodeEphemeralState,
  ParticipantNodePersistentState,
  StoredSynchronizerConnectionConfig,
}
import com.digitalasset.canton.participant.synchronizer.{
  PendingLsuOperation,
  PendingOnboardingTransactions,
  SynchronizerAliasManager,
  SynchronizerAliasResolution,
  SynchronizerConnectionConfig,
  SynchronizerRegistry,
  SynchronizerRegistryError,
}
import com.digitalasset.canton.participant.topology.ParticipantTopologyDispatcher
import com.digitalasset.canton.participant.{LifeCycleContainer, ParticipantNodeParameters}
import com.digitalasset.canton.platform.apiserver.execution.CommandProgressTracker
import com.digitalasset.canton.protocol.StaticSynchronizerParameters
import com.digitalasset.canton.sequencing.{GrpcSequencerConnection, SequencerConnections}
import com.digitalasset.canton.store.PendingOperation
import com.digitalasset.canton.time.{Clock, NonNegativeFiniteDuration}
import com.digitalasset.canton.topology.{
  DefaultTestIdentities,
  KnownPhysicalSynchronizerId,
  ParticipantId,
  PhysicalSynchronizerId,
  SynchronizerId,
}
import com.digitalasset.canton.tracing.{NoReportingTracerProvider, TraceContext}
import com.digitalasset.canton.{
  BaseTest,
  FailOnShutdown,
  HasExecutionContext,
  SequencerAlias,
  SynchronizerAlias,
}
import com.digitalasset.daml.lf.engine.Engine
import com.digitalasset.nonempty.NonEmpty
import org.apache.pekko.stream.Materializer
import org.scalatest.wordspec.AsyncWordSpec

final class SynchronizerConnectionsManagerTest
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

  /** Creates a `SynchronizerConnectionsManager` backed by an in-memory connection config store and
    * mocked external dependencies (`SynchronizerRegistry`, `SyncPersistentStateManager`, and
    * `PendingLsuOperation.Store`) to verify LSU recovery behavior in isolation.
    */
  private def mkManager(): (
      SynchronizerConnectionsManager,
      InMemorySynchronizerConnectionConfigStore,
      SynchronizerRegistry,
      SyncPersistentStateManager,
      PendingLsuOperation.Store,
  ) = {
    val store = new InMemorySynchronizerConnectionConfigStore(
      mock[SynchronizerAliasResolution],
      loggerFactory,
    )
    val synchronizerRegistry = mock[SynchronizerRegistry]
    val syncPersistentStateManager = mock[SyncPersistentStateManager]
    val pendingLsuOperationsStore = mock[PendingLsuOperation.Store]
    when(
      pendingLsuOperationsStore.delete(
        any[PhysicalSynchronizerId],
        any[String],
        any[NonEmptyString],
      )(any[TraceContext])
    ).thenReturn(FutureUnlessShutdown.unit)

    val manager = new SynchronizerConnectionsManager(
      participantId = ParticipantId("SynchronizerConnectionsManagerTest"),
      synchronizerRegistry = synchronizerRegistry,
      synchronizerConnectionConfigStore = store,
      aliasManager = mock[SynchronizerAliasManager],
      participantNodePersistentState = Eval.now(mock[ParticipantNodePersistentState]),
      participantNodeEphemeralState = mock[ParticipantNodeEphemeralState],
      syncPersistentStateManager = syncPersistentStateManager,
      packageService = mock[PackageService],
      identityPusher = mock[ParticipantTopologyDispatcher],
      syncCrypto = mock[SyncCryptoApiParticipantProvider],
      engine = mock[Engine],
      commandProgressTracker = mock[CommandProgressTracker],
      syncEphemeralStateFactory = mock[SyncEphemeralStateFactory],
      trafficEnforcementBackendO = None,
      clock = mock[Clock],
      resourceManagementService = mock[ResourceManagementService],
      parameters = ParticipantNodeParameters.forTestingOnly(testedProtocolVersion),
      connectedSynchronizerFactory = mock[ConnectedSynchronizer.Factory[ConnectedSynchronizer]],
      pendingLsuOperationsStore = pendingLsuOperationsStore,
      pendingOnboardingTransactionsStore = mock[PendingOnboardingTransactions.Store],
      metrics = ParticipantTestMetrics,
      isActive = () => true,
      declarativeChangeTrigger = () => (),
      futureSupervisor = FutureSupervisor.Noop,
      loggerFactory = loggerFactory,
      testingConfig = TestingConfigInternal(),
      ledgerApiIndexer = mock[LifeCycleContainer[LedgerApiIndexer]],
      connectedSynchronizersLookupContainer = new ConnectedSynchronizersLookupContainer(),
      externalCallValidator = mock[ExternalCallValidator],
      partyReplicationTriggersO = None,
    )(executorService, mock[Materializer], NoReportingTracerProvider.tracer)

    (manager, store, synchronizerRegistry, syncPersistentStateManager, pendingLsuOperationsStore)
  }

  /** Builds a pending LSU operation scoped to `currentPsid` targeting `successorPsid`. */
  private def mkPendingOp(): PendingOperation[PendingLsuOperation, PhysicalSynchronizerId] =
    PendingOperation(
      name = PendingLsuOperation.operationName,
      key = PendingLsuOperation.operationKey,
      operation = PendingLsuOperation(successorPsid)(
        PendingLsuOperation.protocolVersionRepresentativeFor(testedProtocolVersion)
      ),
      synchronizer = currentPsid,
    )

  "SynchronizerConnectionsManager.resumePendingLsuOperation" should {
    // If the node crashed or failed to delete the pending operation right after activating
    // `successorPsid` (or after a subsequent upgrade moved it to `LsuSource`), startup recovery
    // must delete the stale record immediately without re-running handshake or topology copy.
    Seq[Status](Active, LsuSource).foreach { status =>
      s"delete stale pending LSU operation without handshake when successor is already $status" in {
        val (manager, store, registry, stateManager, pendingOpsStore) = mkManager()
        val pendingOp = mkPendingOp()

        for {
          _ <- store
            .put(mkConfig(successorPsid), status, KnownPhysicalSynchronizerId(successorPsid), None)
            .valueOrFail(s"put successorPsid as $status")
          _ <- manager.resumePendingLsuOperation(pendingOp).valueOrFail("resumePendingLsuOperation")
        } yield {
          manager.close()
          verify(pendingOpsStore, times(1)).delete(
            eqTo(pendingOp.synchronizer),
            eqTo(pendingOp.key),
            eqTo(pendingOp.name),
          )(any[TraceContext])
          verify(registry, never).pureHandshake(
            any[StoredSynchronizerConnectionConfig],
            any[Option[LsuHandshake]],
          )(any[TraceContext])
          verify(stateManager, never).lookupOrCreatePersistentState(
            any[PhysicalSynchronizerId],
            any[StaticSynchronizerParameters],
            any[Option[SynchronizerPredecessor]],
          )(any[TraceContext])
          succeed
        }
      }
    }

    // Normal recovery path: when the successor is still staged as `LsuTarget`, startup recovery
    // must proceed with the successor handshake rather than discarding the pending operation.
    "proceed with handshake when successor is still LsuTarget" in {
      val (manager, store, registry, _, pendingOpsStore) = mkManager()
      val pendingOp = mkPendingOp()

      // Return a handshake failure and report the pending op absent on the retry check so
      // `performLsuHandshakeWithRetries` exits cleanly after one attempt without entering
      // topology copy or logging a non-retryable warning.
      when(
        registry.pureHandshake(
          any[StoredSynchronizerConnectionConfig],
          any[Option[LsuHandshake]],
        )(any[TraceContext])
      ).thenReturn(FutureUnlessShutdown.pure(Left(mock[SynchronizerRegistryError])))
      when(
        pendingOpsStore.get(
          eqTo(pendingOp.synchronizer),
          eqTo(pendingOp.key),
          eqTo(pendingOp.name),
        )(any[TraceContext])
      ).thenReturn(
        OptionT.none[
          FutureUnlessShutdown,
          PendingOperation[PendingLsuOperation, PhysicalSynchronizerId],
        ]
      )

      for {
        _ <- store
          .put(mkConfig(successorPsid), LsuTarget, KnownPhysicalSynchronizerId(successorPsid), None)
          .valueOrFail("put successorPsid as LsuTarget")
        _ <- manager.resumePendingLsuOperation(pendingOp).valueOrFail("resumePendingLsuOperation")
      } yield {
        manager.close()
        verify(registry, times(1)).pureHandshake(
          any[StoredSynchronizerConnectionConfig],
          any[Option[LsuHandshake]],
        )(any[TraceContext])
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
