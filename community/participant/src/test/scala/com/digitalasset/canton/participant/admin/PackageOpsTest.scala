// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.admin

import cats.Eval
import cats.data.EitherT
import com.digitalasset.canton.concurrent.FutureSupervisor
import com.digitalasset.canton.config.CantonRequireTypes.String255
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.config.{NonNegativeFiniteDuration, ProcessingTimeout, TopologyConfig}
import com.digitalasset.canton.crypto.{TestSignatures, *}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.ledger.api.{
  InitialPageToken,
  ListVettedPackagesOpts,
  PageToken,
  ParticipantVettedPackages,
  VettedPackagesPage,
}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{FutureUnlessShutdown, UnlessShutdown}
import com.digitalasset.canton.participant.admin.PackageService.{DarDescription, DarMainPackageId}
import com.digitalasset.canton.participant.store.{
  ActiveContractStore,
  ContractStore,
  LogicalSyncPersistentState,
  PhysicalSyncPersistentState,
  SyncPersistentState,
}
import com.digitalasset.canton.participant.sync.SyncPersistentStateManager
import com.digitalasset.canton.participant.topology.{
  PackageOps,
  PackageOpsImpl,
  TopologyComponentFactory,
  TopologyLookup,
}
import com.digitalasset.canton.store.{IndexedPhysicalSynchronizer, IndexedSynchronizer}
import com.digitalasset.canton.time.Clock
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.admin.grpc.PsidLookupAt
import com.digitalasset.canton.topology.client.{SynchronizerTopologyClient, TopologySnapshot}
import com.digitalasset.canton.topology.processing.{EffectiveTime, SequencedTime}
import com.digitalasset.canton.topology.store.StoredTopologyTransactions.PositiveStoredTopologyTransactions
import com.digitalasset.canton.topology.store.TopologyStoreId.SynchronizerStore
import com.digitalasset.canton.topology.store.memory.InMemoryTopologyStore
import com.digitalasset.canton.topology.store.{
  StoredTopologyTransaction,
  StoredTopologyTransactions,
  TopologyStore,
  ValidatedTopologyTransaction,
}
import com.digitalasset.canton.topology.transaction.*
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.canton.{BaseTest, LfPackageId}
import com.digitalasset.daml.lf.transaction.test.TransactionBuilder
import com.digitalasset.nonempty.NonEmpty
import org.mockito.ArgumentMatchersSugar
import org.scalatest.wordspec.AsyncWordSpec

import scala.concurrent.ExecutionContext

trait PackageOpsTestBase extends AsyncWordSpec with BaseTest with ArgumentMatchersSugar {
  protected type T <: CommonTestSetup
  protected def buildSetup(includeSync2InStateManager: Boolean): T
  protected def sutName: String

  protected final def withTestSetup[R](test: T => R): R = test(buildSetup(false))
  protected final def withTestSetupSync2[R](test: T => R): R = test(buildSetup(true))

  s"$sutName.hasPackageVettingEntry" should {
    "return true" when {
      "one synchronizer topology snapshot has the package vetted" in withTestSetup { env =>
        import env.*
        unvettedPackagesForSnapshots(Set.empty)
        packageOps
          .synchronizersWithVettedPackageEntry(Set(pkgId1))
          .failOnShutdown
          .map(_ shouldBe Map(pkgId1 -> Set(synchronizerId1)))
      }
    }

    "return false" when {
      "one synchronizer topology snapshot has the package unvetted" in withTestSetup { env =>
        import env.*
        unvettedPackagesForSnapshots(Set(pkgId1))
        packageOps
          .synchronizersWithVettedPackageEntry(Set(pkgId1))
          .failOnShutdown
          .map(_ shouldBe empty)
      }
    }
  }

  s"$sutName.checkPackageUnused" should {
    "return a Right" when {
      "all synchronizer states report no active contracts for package id" in withTestSetup { env =>
        import env.*

        packageOps.checkPackageUnused(pkgId1).map(_ shouldBe ())
      }.failOnShutdown
    }

    "return a Left with the used package" when {
      "a synchronizer state reports an active contract with the package id" in withTestSetup {
        env =>
          import env.*
          val contractId = TransactionBuilder.newCid
          when(activeContractStore.packageUsage(eqTo(pkgId1), eqTo(contractStore))(anyTraceContext))
            .thenReturn(FutureUnlessShutdown.pure(Some(contractId)))
          val indexedSynchronizer = IndexedSynchronizer.tryCreate(synchronizerId1, 1)
          when(syncPersistentState.synchronizerIdx).thenReturn(indexedSynchronizer)

          packageOps.checkPackageUnused(pkgId1).leftOrFail("active contract with package id").map {
            err =>
              err.pkg shouldBe pkgId1
              err.contract shouldBe contractId
              err.synchronizerId shouldBe synchronizerId1.logical
          }
      }.failOnShutdown
    }
  }

  protected trait CommonTestSetup {
    def packageOps: PackageOps
    def includeSync2InStateManager: Boolean

    val stateManager = mock[SyncPersistentStateManager]
    val participantId1 = ParticipantId(UniqueIdentifier.tryCreate("participant", "one"))
    val participantId2 = ParticipantId(UniqueIdentifier.tryCreate("participant", "two"))
    val participantId3 = ParticipantId(UniqueIdentifier.tryCreate("participant", "three"))

    private val anotherSynchronizerTopologySnapshot = mock[TopologySnapshot]

    val pkgId1 = LfPackageId.assertFromString("pkgId1")
    val pkgId2 = LfPackageId.assertFromString("pkgId2")
    val pkgId3 = LfPackageId.assertFromString("pkgId3")

    // Synchronizer names are intentially chosen such that sorting by identifier
    // then namespace is different from sorting by the string "identifier::namespace".
    val synchronizerId1 = SynchronizerId(
      UniqueIdentifier.tryCreate("synchronizerA", "one")
    ).toPhysical
    val synchronizerId2 = SynchronizerId(
      UniqueIdentifier.tryCreate("synchronizer1", "two")
    ).toPhysical
    val synchronizerId3 = SynchronizerId(
      UniqueIdentifier.tryCreate("synchronizer", "three")
    ).toPhysical

    val syncPersistentStateDummy = mock[SyncPersistentState]
    val logicalSyncPersistentStateDummy = mock[LogicalSyncPersistentState]

    val physicalSyncPersistentState = mock[PhysicalSyncPersistentState]
    val logicalSyncPersistentState = mock[LogicalSyncPersistentState]
    val syncPersistentState: SyncPersistentState =
      new SyncPersistentState(
        logicalSyncPersistentState,
        physicalSyncPersistentState,
        loggerFactory,
      )
    when(physicalSyncPersistentState.physicalSynchronizerIdx).thenReturn(
      IndexedPhysicalSynchronizer.tryCreate(synchronizerId1, index = 1)
    )

    val persistentStatesList: Map[PhysicalSynchronizerId, SyncPersistentState] =
      if (includeSync2InStateManager)
        Map(
          synchronizerId1 -> syncPersistentState,
          synchronizerId2 -> syncPersistentStateDummy,
          synchronizerId3 -> syncPersistentStateDummy,
        )
      else
        Map(synchronizerId1 -> syncPersistentState)

    when(stateManager.getAll).thenReturn(persistentStatesList)
    when(stateManager.get(synchronizerId1)).thenReturn(Some(syncPersistentState))
    when(stateManager.getAllLogical).thenReturn(
      if (includeSync2InStateManager)
        Map(
          synchronizerId1.logical -> logicalSyncPersistentState,
          synchronizerId2.logical -> logicalSyncPersistentStateDummy,
          synchronizerId3.logical -> logicalSyncPersistentStateDummy,
        )
      else
        Map(synchronizerId1.logical -> logicalSyncPersistentState)
    )
    when(stateManager.getAllLatest).thenReturn(
      if (includeSync2InStateManager)
        Map(
          synchronizerId1.logical -> syncPersistentState,
          synchronizerId2.logical -> syncPersistentStateDummy,
          synchronizerId3.logical -> syncPersistentStateDummy,
        )
      else
        Map(synchronizerId1.logical -> syncPersistentState)
    )

    private val topologyComponentFactory = mock[TopologyComponentFactory]
    when(topologyComponentFactory.createHeadTopologySnapshot()(any[ExecutionContext]))
      .thenReturn(anotherSynchronizerTopologySnapshot)

    val contractStore = mock[ContractStore]

    when(stateManager.topologyFactoryFor(synchronizerId1))
      .thenReturn(Some(topologyComponentFactory))
    when(stateManager.topologyFactoryFor(synchronizerId2)).thenReturn(None)
    when(stateManager.contractStore).thenReturn(Eval.now(contractStore))

    val activeContractStore = mock[ActiveContractStore]

    when(logicalSyncPersistentState.activeContractStore).thenReturn(activeContractStore)
    when(activeContractStore.packageUsage(eqTo(pkgId1), eqTo(contractStore))(anyTraceContext))
      .thenReturn(FutureUnlessShutdown.pure(None))

    val mainPackageId = DarMainPackageId.tryCreate("darhash")

    def unvettedPackagesForSnapshots(
        unvettedForSynchronizerSnapshot: Set[LfPackageId]
    ): Unit =
      when(
        anotherSynchronizerTopologySnapshot.determinePackagesWithNoVettingEntry(
          participantId1,
          Set(pkgId1),
        )
      ).thenReturn(FutureUnlessShutdown.pure(unvettedForSynchronizerSnapshot))
  }
}

class PackageOpsTest extends PackageOpsTestBase {
  protected type T = TestSetup
  protected def buildSetup(includeSync2InStateManager: Boolean): T = new TestSetup(
    includeSync2InStateManager
  )
  protected def sutName: String = classOf[PackageOpsImpl].getSimpleName

  s"$sutName.vetPackages" should {
    "add a new vetted package" when {
      "no vetting entry exists yet" in withTestSetup { env =>
        import env.*

        arrangeNoCurrentlyVetted()
        expectNewVettingState(List(pkgId1), PositiveInt.one)
        packageOps
          .vetPackages(
            Seq(pkgId1),
            PackageVettingSynchronization.NoSync,
            None,
            synchronizerId1,
          )
          .value
          .unwrap
          .map(inside(_) { case UnlessShutdown.Outcome(Right(_)) => succeed })
      }

      "it was not vetted" in withTestSetup { env =>
        import env.*

        arrangeCurrentlyVetted(List(pkgId1))
        expectNewVettingState(List(pkgId1, pkgId2))
        packageOps
          .vetPackages(
            Seq(pkgId1, pkgId2),
            PackageVettingSynchronization.NoSync,
            None,
            synchronizerId1,
          )
          .value
          .unwrap
          .map(inside(_) { case UnlessShutdown.Outcome(Right(_)) => succeed })
      }
    }

    "not authorize a topology change" when {
      "the vetted package set is unchanged" in withTestSetup { env =>
        import env.*

        // Not ordered to prove that we check set-equality not ordered
        arrangeCurrentlyVetted(List(pkgId2, pkgId1))
        packageOps
          .vetPackages(
            Seq(pkgId1, pkgId2),
            PackageVettingSynchronization.NoSync,
            None,
            synchronizerId1,
          )
          .value
          .unwrap
          .map(inside(_) { case UnlessShutdown.Outcome(Right(_)) =>
            verify(topologyManagerSync1, never).proposeAndAuthorize(
              any[TopologyChangeOp],
              any[TopologyMapping],
              any[Option[PositiveInt]],
              any[Seq[Fingerprint]],
              any[Seq[Namespace]],
              any[ProtocolVersion],
              anyBoolean,
              any[ForceFlags],
              any[Option[NonNegativeFiniteDuration]],
            )(anyTraceContext)

            succeed
          })
      }
    }
  }

  s"$sutName.revokeVettingForPackages" should {
    "revoke vetting for packages" when {
      "they were vetted" in withTestSetup { env =>
        import env.*

        arrangeCurrentlyVetted(List(pkgId1, pkgId2, pkgId3))
        expectNewVettingState(List(pkgId3))
        val str = String255.tryCreate("DAR descriptor")
        packageOps
          .revokeVettingForPackages(
            List(pkgId1, pkgId2),
            DarDescription(mainPackageId, str, str, str),
            synchronizerId1,
            ForceFlags.none,
            None,
          )
          .value
          .unwrap
          .map(inside(_) { case UnlessShutdown.Outcome(Right(_)) => succeed })
      }
    }

    "not authorize a topology change" when {
      "the resulting set is empty and no vetting entry exists" in withTestSetup { env =>
        import env.*

        arrangeNoCurrentlyVetted()
        val str = String255.tryCreate("DAR descriptor")
        packageOps
          .revokeVettingForPackages(
            List(pkgId1),
            DarDescription(mainPackageId, str, str, str),
            synchronizerId1,
            ForceFlags.none,
            None,
          )
          .value
          .unwrap
          .map(inside(_) { case UnlessShutdown.Outcome(Right(_)) =>
            verify(topologyManagerSync1, never).proposeAndAuthorize(
              any[TopologyChangeOp],
              any[TopologyMapping],
              any[Option[PositiveInt]],
              any[Seq[Fingerprint]],
              any[Seq[Namespace]],
              any[ProtocolVersion],
              anyBoolean,
              any[ForceFlags],
              any[Option[NonNegativeFiniteDuration]],
            )(anyTraceContext)

            succeed
          })
      }

      "the vetted package set is unchanged" in withTestSetup { env =>
        import env.*

        // Not ordered to prove that we check set-equality not ordered
        arrangeCurrentlyVetted(List(pkgId2, pkgId1))
        val str = String255.tryCreate("DAR descriptor")
        packageOps
          .revokeVettingForPackages(
            List(pkgId3),
            DarDescription(mainPackageId, str, str, str),
            synchronizerId1,
            ForceFlags.none,
            None,
          )
          .value
          .unwrap
          .map(inside(_) { case UnlessShutdown.Outcome(Right(_)) =>
            verify(topologyManagerSync1, never).proposeAndAuthorize(
              any[TopologyChangeOp],
              any[TopologyMapping],
              any[Option[PositiveInt]],
              any[Seq[Fingerprint]],
              any[Seq[Namespace]],
              any[ProtocolVersion],
              anyBoolean,
              any[ForceFlags],
              any[Option[NonNegativeFiniteDuration]],
            )(anyTraceContext)

            succeed
          })
      }
    }
  }

  s"$sutName.getVettedPackages" should {
    "page through all synchronizers in scan order" in withTestSetupSync2 { env =>
      import env.*

      populateVettedPackagesStores()
      for {
        page1 <- query(InitialPageToken, pageSize = 2)
        page2 <- query(page1.nextPageToken.value, pageSize = 2)
        page3 <- query(page2.nextPageToken.value, pageSize = 2)
      } yield {
        page1 shouldBe VettedPackagesPage(Seq(row1, row2), Some(row2.toBoundedPageToken))
        page2 shouldBe VettedPackagesPage(Seq(row3, row4), Some(row4.toBoundedPageToken))
        page3 shouldBe VettedPackagesPage(Seq(row5), None)
      }
    }

    "still return a token when the last row exactly fills the page" in withTestSetupSync2 { env =>
      import env.*

      populateVettedPackagesStores()
      for {
        lastPage <- query(row4.toBoundedPageToken, pageSize = 1)
        emptyPage <- query(lastPage.nextPageToken.value, pageSize = 1)
      } yield {
        lastPage shouldBe VettedPackagesPage(Seq(row5), Some(row5.toBoundedPageToken))
        emptyPage shouldBe VettedPackagesPage(Seq.empty, None)
      }
    }
  }

  protected class TestSetup(override val includeSync2InStateManager: Boolean)
      extends CommonTestSetup {
    val topologyManagerSync1 = mock[SynchronizerTopologyManager]
    val topologyManagerSync2 = mock[SynchronizerTopologyManager]
    val topologyManagerSync3 = mock[SynchronizerTopologyManager]

    val syncPersistentState1 = mock[SyncPersistentState]
    val syncPersistentState2 = mock[SyncPersistentState]
    val syncPersistentState3 = mock[SyncPersistentState]

    val topologyTestSetup: Map[
      PhysicalSynchronizerId,
      (
          SynchronizerTopologyManager,
          SyncPersistentState,
          SynchronizerTopologyClient,
          CantonTimestamp,
      ),
    ] = Map(
      synchronizerId1 -> (topologyManagerSync1, syncPersistentState1, mock[
        SynchronizerTopologyClient
      ], CantonTimestamp
        .assertFromLong(1337L)),
      synchronizerId2 -> (topologyManagerSync2, syncPersistentState2, mock[
        SynchronizerTopologyClient
      ], CantonTimestamp
        .assertFromLong(1338L)),
      synchronizerId3 -> (topologyManagerSync3, syncPersistentState3, mock[
        SynchronizerTopologyClient
      ], CantonTimestamp
        .assertFromLong(1339L)),
    )

    object TestPsidLookup extends PsidLookupAt {
      override def activePsidFor(lsid: SynchronizerId): Option[PhysicalSynchronizerId] =
        topologyTestSetup.keySet.find(_.logical == lsid)
      override def activePsidAt(
          synchronizerId: SynchronizerId,
          timestamp: CantonTimestamp,
      ): Either[String, PhysicalSynchronizerId] = Left("Not implemented for the test")
    }

    val packageOps = new PackageOpsImpl(
      participantId = participantId1,
      stateManager = stateManager,
      topologyLookup = new TopologyLookup(
        mock[Clock],
        TopologyConfig(),
        timeouts,
        futureSupervisor: FutureSupervisor,
        cleanSynchronizerRecordTime = _ => None,
        topologyManagerO = topologyTestSetup.get(_).map(_._1),
        psidLookup = TestPsidLookup,
        topologyClientO = topologyTestSetup.view.mapValues(_._3).get,
        syncPersistentStateO = topologyTestSetup.get(_).map(_._2),
        loggerFactory = loggerFactory,
      ),
      loggerFactory = loggerFactory,
      timeouts = ProcessingTimeout(),
      futureSupervisor = futureSupervisor,
    )

    private def wireSynchronizers(
        storeFor: PhysicalSynchronizerId => TopologyStore[SynchronizerStore]
    ): Unit =
      topologyTestSetup.foreach {
        case (psId, (topologyManager, persistentState, topologyClient, approxTime)) =>
          when(persistentState.psid).thenReturn(psId)
          when(topologyManager.psid).thenReturn(psId)
          when(topologyClient.approximateTimestamp).thenReturn(approxTime)
          val store = storeFor(psId)
          when(persistentState.topologyStore).thenReturn(store)
      }

    def arrangeCurrentlyVetted(currentlyVettedPackages: List[LfPackageId]): Unit =
      arrangeVettingTransactions(
        packagesVettedStoredTx(currentlyVettedPackages, Seq(participantId1))
      )

    def arrangeNoCurrentlyVetted(): Unit =
      arrangeVettingTransactions(
        StoredTopologyTransactions[TopologyChangeOp.Replace, TopologyMapping](Seq.empty)
      )

    private def arrangeVettingTransactions(
        transactions: PositiveStoredTopologyTransactions
    ): Unit =
      wireSynchronizers { _ =>
        val topologyStore = mock[TopologyStore[SynchronizerStore]]
        when(
          topologyStore.findPositiveTransactions(
            eqTo(CantonTimestamp.MaxValue),
            eqTo(false),
            eqTo(false),
            eqTo(Seq(VettedPackages.code)),
            eqTo(Some(NonEmpty(Seq, participantId1.uid))),
            eqTo(None),
            any[Option[(Option[UniqueIdentifier], Int)]],
          )(anyTraceContext)
        ).thenReturn(FutureUnlessShutdown.pure(transactions))
        topologyStore
      }

    def populateVettedPackagesStores(): Unit =
      wireSynchronizers { psId =>
        val topologyStore = new InMemoryTopologyStore[SynchronizerStore](
          SynchronizerStore(psId),
          predecessor = None,
          testedProtocolVersion,
          loggerFactory,
          timeouts,
        )
        def addAt(ts: CantonTimestamp, rows: Seq[ParticipantVettedPackages]) =
          topologyStore
            .update(
              SequencedTime(ts),
              EffectiveTime(ts),
              removals = Map.empty,
              rows.filter(_.synchronizerId == psId.logical).map { row =>
                ValidatedTopologyTransaction(
                  signedTopologyTransaction(List(pkgId1), row.participantId)
                )
              },
            )
            .futureValueUS
        addAt(CantonTimestamp.MinValue, allRows)
        addAt(futureTs, Seq(futureRow))
        topologyStore
      }

    val txSerial = PositiveInt.tryCreate(1)

    private def row(synchronizerId: PhysicalSynchronizerId, participantId: ParticipantId) =
      ParticipantVettedPackages(
        // All rows vet pkgId1, because PackageOps never looks at packages.
        VettedPackage.unbounded(List(pkgId1)),
        participantId,
        synchronizerId.logical,
        txSerial,
      )

    // Scan order (identifier, then namespace): synchronizer < synchronizer1 < synchronizerA,
    // one < three < two.
    val row1 = row(synchronizerId3, participantId1)
    val row2 = row(synchronizerId3, participantId3)
    val row3 = row(synchronizerId3, participantId2)
    val row4 = row(synchronizerId2, participantId1)
    val row5 = row(synchronizerId1, participantId3)
    val allRows = Seq(row1, row2, row3, row4, row5)

    // This should never show up in a page.
    val futureTs = CantonTimestamp.assertFromLong(2000L)
    val futureRow = row(synchronizerId2, participantId2)

    def query(pageToken: PageToken, pageSize: Int) =
      packageOps
        .getVettedPackages(
          ListVettedPackagesOpts(None, None, pageToken, PositiveInt.tryCreate(pageSize))
        )
        .valueOrFailShutdown("getVettedPackages")

    def expectNewVettingState(
        newVettedPackagesState: List[LfPackageId],
        expectedSerial: PositiveInt = txSerial.tryAdd(1),
    ) =
      when(
        topologyManagerSync1.proposeAndAuthorize(
          eqTo(TopologyChangeOp.Replace),
          eqTo(
            VettedPackages.tryCreate(
              participantId1,
              VettedPackage.unbounded(newVettedPackagesState),
            )
          ),
          eqTo(Some(expectedSerial)),
          eqTo(Seq.empty),
          eqTo(Seq.empty),
          eqTo(testedProtocolVersion),
          eqTo(true),
          eqTo(ForceFlags.none),
          any[Option[NonNegativeFiniteDuration]],
        )(anyTraceContext)
      ).thenReturn(
        EitherT.rightT(signedTopologyTransaction(List(pkgId2)))
      )

    def packagesVettedStoredTx(
        vettedPackages: List[LfPackageId],
        participantIds: Seq[ParticipantId],
    ) =
      StoredTopologyTransactions(
        participantIds.map(participantId =>
          StoredTopologyTransaction(
            sequenced = SequencedTime(CantonTimestamp.MaxValue),
            validFrom = EffectiveTime(CantonTimestamp.MinValue),
            validUntil = None,
            transaction = signedTopologyTransaction(vettedPackages, participantId),
            rejectionReason = None,
          )
        )
      )

    private def signedTopologyTransaction(
        vettedPackages: List[LfPackageId],
        participantId: ParticipantId = participantId1,
    ) =
      SignedTopologyTransaction.withSignatures(
        transaction = TopologyTransaction.tryCreate(
          op = TopologyChangeOp.Replace,
          serial = txSerial,
          mapping =
            VettedPackages.tryCreate(participantId, VettedPackage.unbounded(vettedPackages)),
          protocolVersion = testedProtocolVersion,
        ),
        signatures = TestSignatures.noSignatures,
        isProposal = false,
        testedProtocolVersion,
      )
  }
}
