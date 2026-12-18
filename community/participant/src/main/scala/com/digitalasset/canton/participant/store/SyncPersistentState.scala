// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.store

import cats.Eval
import com.digitalasset.canton.concurrent.FutureSupervisor
import com.digitalasset.canton.crypto.{CryptoPureApi, SynchronizerCrypto}
import com.digitalasset.canton.data.SynchronizerPredecessor
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{FutureUnlessShutdown, LifeCycle, PromiseUnlessShutdown}
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.participant.ParticipantNodeParameters
import com.digitalasset.canton.participant.ledger.api.LedgerApiStore
import com.digitalasset.canton.participant.protocol.party.FreezingToOnboardingOperation.PendingFreezingToOnboardingStore
import com.digitalasset.canton.participant.protocol.party.OnboardingClearanceOperation.PendingOnboardingClearanceStore
import com.digitalasset.canton.participant.store.db.{
  DbLogicalSyncPersistentState,
  DbPhysicalSyncPersistentState,
}
import com.digitalasset.canton.participant.store.memory.{
  InMemoryLogicalSyncPersistentState,
  InMemoryPhysicalSyncPersistentState,
}
import com.digitalasset.canton.participant.topology.OfflineTopologyLookup
import com.digitalasset.canton.protocol.StaticSynchronizerParameters
import com.digitalasset.canton.resource.{DbStorage, MemoryStorage, Storage}
import com.digitalasset.canton.store.*
import com.digitalasset.canton.topology.store.TopologyStore
import com.digitalasset.canton.topology.store.TopologyStoreId.SynchronizerStore
import com.digitalasset.canton.topology.{ParticipantId, PhysicalSynchronizerId, SynchronizerId}
import com.digitalasset.canton.tracing.TraceContext

import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.ExecutionContext

/** The participant-relevant state and components of a synchronizer that is independent of the
  * connectivity to the synchronizer.
  */
class SyncPersistentState(
    val logical: LogicalSyncPersistentState,
    val physical: PhysicalSyncPersistentState,
    override protected val loggerFactory: NamedLoggerFactory,
) extends LogicalSyncPersistentState
    with PhysicalSyncPersistentState
    with NamedLogging
    with AutoCloseable {

  override def synchronizerIdx: IndexedSynchronizer = logical.synchronizerIdx
  override def enableAdditionalConsistencyChecks: Boolean =
    logical.enableAdditionalConsistencyChecks
  override def activeContractStore: ActiveContractStore = logical.activeContractStore
  override def acsInspection: AcsInspection = logical.acsInspection
  override def acsCommitmentStore: AcsCommitmentStore = logical.acsCommitmentStore
  override def acsDigestStore: AcsDigestStore = logical.acsDigestStore
  override def acsCommitmentPeriodStore: AcsCommitmentPeriodStore = logical.acsCommitmentPeriodStore
  override def acsCommitmentSenderWatermarkStore: AcsCommitmentSenderWatermarkStore =
    logical.acsCommitmentSenderWatermarkStore
  override def reassignmentStore: ReassignmentStore = logical.reassignmentStore
  override def pendingOnboardingClearanceStore: PendingOnboardingClearanceStore =
    logical.pendingOnboardingClearanceStore
  override def pendingFreezingToOnboardingStore: PendingFreezingToOnboardingStore =
    logical.pendingFreezingToOnboardingStore
  override def partyReplicationIndexingStoreIfOnPREnabled: Option[PartyReplicationIndexingStore] =
    logical.partyReplicationIndexingStoreIfOnPREnabled

  override def pureCryptoApi: CryptoPureApi = physical.pureCryptoApi

  override def physicalSynchronizerIdx: IndexedPhysicalSynchronizer =
    physical.physicalSynchronizerIdx
  override def staticSynchronizerParameters: StaticSynchronizerParameters =
    physical.staticSynchronizerParameters
  override def sequencedEventStore: SequencedEventStore = physical.sequencedEventStore
  override def sendTrackerStore: SendTrackerStore = physical.sendTrackerStore
  override def requestJournalStore: RequestJournalStore = physical.requestJournalStore
  override def connectivityStatusStore: SynchronizerConnectivityStatusStore =
    physical.connectivityStatusStore
  override def submissionTrackerStore: SubmissionTrackerStore = physical.submissionTrackerStore
  override def isMemory: Boolean = physical.isMemory
  override def topologyStore: TopologyStore[SynchronizerStore] = physical.topologyStore

  protected def doInitialize()(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] =
    physical.initialize()

  override def close(): Unit =
    LifeCycle.close(
      logical,
      physical,
    )(logger)
}

/** Stores that are logical, meaning they can span across multiple physical synchronizers, and
  * therefore are not tied to a specific protocol version.
  */
trait LogicalSyncPersistentState extends NamedLogging with AutoCloseable {

  def synchronizerIdx: IndexedSynchronizer
  lazy val lsid: SynchronizerId = synchronizerIdx.synchronizerId

  def enableAdditionalConsistencyChecks: Boolean

  def activeContractStore: ActiveContractStore
  def acsInspection: AcsInspection
  def acsCommitmentStore: AcsCommitmentStore
  def acsDigestStore: AcsDigestStore
  def acsCommitmentPeriodStore: AcsCommitmentPeriodStore
  def acsCommitmentSenderWatermarkStore: AcsCommitmentSenderWatermarkStore
  def reassignmentStore: ReassignmentStore
  def pendingOnboardingClearanceStore: PendingOnboardingClearanceStore
  def pendingFreezingToOnboardingStore: PendingFreezingToOnboardingStore

  def partyReplicationIndexingStoreIfOnPREnabled: Option[PartyReplicationIndexingStore]
}

/** Stores that tied to a specific physical synchronizer. */
trait PhysicalSyncPersistentState extends NamedLogging with AutoCloseable {

  /** The crypto operations used on the synchronizer */
  def pureCryptoApi: CryptoPureApi
  def physicalSynchronizerIdx: IndexedPhysicalSynchronizer
  def staticSynchronizerParameters: StaticSynchronizerParameters

  def sequencedEventStore: SequencedEventStore
  def sendTrackerStore: SendTrackerStore
  def requestJournalStore: RequestJournalStore

  def connectivityStatusStore: SynchronizerConnectivityStatusStore
  def submissionTrackerStore: SubmissionTrackerStore
  def isMemory: Boolean

  def purgeableStores: Seq[ChunkPurgeable] = Seq(topologyStore, submissionTrackerStore)

  def topologyStore: TopologyStore[SynchronizerStore]

  // Promise to ensure that the store gets initialized at most once.
  private val initializedPromise: AtomicReference[Option[PromiseUnlessShutdown[Unit]]] =
    new AtomicReference(None)

  @SuppressWarnings(Array("org.wartremover.warts.Equals"))
  final def initialize()(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = {
    val p = PromiseUnlessShutdown.unsupervised[Unit]()
    val setPromise = initializedPromise.updateAndGet(_.orElse(Some(p)))
    setPromise match {
      case Some(set) if set ne p =>
        // if the promise, that was just set, isn't the one we attempted to set, then some other call to initialized
        // was executed first and this call has to rely on the other call's outcome
        set.futureUS
      case _ =>
        p.completeWithUS(doInitialize()).futureUS
    }
  }

  protected def doInitialize()(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit]

  lazy val psid: PhysicalSynchronizerId = physicalSynchronizerIdx.psid
}

object LogicalSyncPersistentState {
  def create(
      storage: Storage,
      synchronizerIdx: IndexedSynchronizer,
      parameters: ParticipantNodeParameters,
      indexedStringStore: IndexedStringStore,
      acsCounterParticipantConfigStore: AcsCounterParticipantConfigStore,
      ledgerApiStore: Eval[LedgerApiStore],
      contractStore: Eval[ContractStore],
      participantId: ParticipantId,
      offlineTopologyLookup: OfflineTopologyLookup,
      loggerFactory: NamedLoggerFactory,
      futureSupervisor: FutureSupervisor,
  )(implicit ec: ExecutionContext): LogicalSyncPersistentState =
    storage match {
      case _: MemoryStorage =>
        new InMemoryLogicalSyncPersistentState(
          synchronizerIdx,
          parameters,
          indexedStringStore,
          contractStore.value,
          acsCounterParticipantConfigStore,
          ledgerApiStore,
          participantId,
          offlineTopologyLookup,
          loggerFactory,
          futureSupervisor,
        )
      case db: DbStorage =>
        new DbLogicalSyncPersistentState(
          synchronizerIdx,
          db,
          parameters,
          indexedStringStore,
          acsCounterParticipantConfigStore,
          contractStore.value,
          ledgerApiStore,
          participantId,
          offlineTopologyLookup,
          loggerFactory,
          futureSupervisor,
        )
    }

}

object PhysicalSyncPersistentState {
  def create(
      storage: Storage,
      physicalSynchronizerIdx: IndexedPhysicalSynchronizer,
      indexedTopologyStoreId: IndexedTopologyStoreId,
      staticSynchronizerParameters: StaticSynchronizerParameters,
      crypto: SynchronizerCrypto,
      parameters: ParticipantNodeParameters,
      predecessor: Option[SynchronizerPredecessor],
      loggerFactory: NamedLoggerFactory,
      futureSupervisor: FutureSupervisor,
  )(implicit
      traceContext: TraceContext,
      ec: ExecutionContext,
  ): FutureUnlessShutdown[PhysicalSyncPersistentState] =
    storage match {
      case _: MemoryStorage =>
        val state = new InMemoryPhysicalSyncPersistentState(
          crypto,
          physicalSynchronizerIdx,
          staticSynchronizerParameters,
          predecessor,
          loggerFactory,
          parameters.processingTimeouts,
          futureSupervisor,
        )
        FutureUnlessShutdown.pure(state)
      case db: DbStorage =>
        val state = new DbPhysicalSyncPersistentState(
          physicalSynchronizerIdx,
          indexedTopologyStoreId,
          staticSynchronizerParameters,
          db,
          crypto,
          parameters,
          predecessor,
          loggerFactory,
          futureSupervisor,
        )

        state.initialize().map(_ => state)
    }

}
