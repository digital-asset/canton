// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.topology.store

import cats.syntax.option.*
import com.digitalasset.canton.config.CantonRequireTypes.String300
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveInt}
import com.digitalasset.canton.config.{BatchAggregatorConfig, TestBatchingConfig, TopologyConfig}
import com.digitalasset.canton.crypto.topology.TopologyStateHash
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{CloseContext, FutureUnlessShutdown}
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.processing.{
  EffectiveTime,
  InitialTopologySnapshotValidator,
  SequencedTime,
}
import com.digitalasset.canton.topology.store.StoredTopologyTransactions.{
  GenericStoredTopologyTransactions,
  PositiveStoredTopologyTransactions,
}
import com.digitalasset.canton.topology.store.TopologyStore.{EffectiveStateChange, StateKeyFetch}
import com.digitalasset.canton.topology.transaction.*
import com.digitalasset.canton.topology.transaction.ParticipantPermission.Submission
import com.digitalasset.canton.topology.transaction.SignedTopologyTransaction.GenericSignedTopologyTransaction
import com.digitalasset.canton.topology.transaction.TopologyMapping.Code
import com.digitalasset.canton.util.MonadUtil
import com.digitalasset.canton.{FailOnShutdown, HasActorSystem, HasExecutionContext}
import com.digitalasset.nonempty.NonEmpty
import org.apache.pekko.stream.scaladsl.Sink
import org.scalatest.Assertion
import org.scalatest.wordspec.AsyncWordSpec

trait TopologyStoreTest
    extends AsyncWordSpec
    with TopologyStoreTestBase
    with FailOnShutdown
    with HasActorSystem
    with HasExecutionContext {

  implicit def closeContext: CloseContext

  private[store] val testData =
    new TopologyStoreTestData(testedProtocolVersion, loggerFactory)
  import testData.*

  private[store] lazy val largeTestSnapshot = {
    val synchronizerSetup = Seq(
      0 -> nsd_p1,
      0 -> nsd_p2,
      0 -> dnd_p1p2,
      0 -> dop_synchronizer1,
      0 -> otk_p1,
      0 -> dtc_p1_synchronizer1,
    )

    val partyAllocations = (1 to 43) map { i =>
      i -> makeSignedTx(
        PartyToParticipant.tryCreate(
          PartyId.tryCreate(s"party$i", p1Namespace),
          threshold = PositiveInt.one,
          participants = Seq(HostingParticipant(p1Id, Submission)),
        )
      )(p1Key)
    }

    val transactions = (synchronizerSetup ++ partyAllocations).map { case (timeOffset, tx) =>
      val ts = CantonTimestamp.Epoch.plusSeconds(timeOffset.toLong)
      // the actual transaction and the consistency is not important for this test
      StoredTopologyTransaction(
        SequencedTime(ts),
        EffectiveTime(ts),
        None,
        tx,
        None,
      )
    }
    StoredTopologyTransactions(transactions)
  }

  // TODO(#14066): Test coverage is rudimentary - enough to convince ourselves that queries basically seem to work.
  //  Increase coverage.
  def topologyStore(
      mk: (PhysicalSynchronizerId, String) => TopologyStore[TopologyStoreId.SynchronizerStore]
  ): Unit = {

    def toParticipantIds(
        vps: StoredTopologyTransactions[TopologyChangeOp, VettedPackages]
    ): Seq[ParticipantId] =
      vps.result.map(_.mapping.participantId)

    def findLatestPagedVettingChanges(
        store: TopologyStore[TopologyStoreId.SynchronizerStore],
        participantsFilter: Option[NonEmpty[Set[ParticipantId]]],
        participantStartExclusive: Option[ParticipantId],
        pageLimit: Int,
    ): FutureUnlessShutdown[
      StoredTopologyTransactions[TopologyChangeOp.Replace, VettedPackages]
    ] =
      store
        .findPositiveTransactions(
          asOf = CantonTimestamp.MaxValue,
          asOfInclusive = true,
          isProposal = false,
          types = Seq(VettedPackages.code),
          filterUid = participantsFilter.map(_.toSeq.map(_.uid)),
          filterNamespace = None,
          pagination = Some((participantStartExclusive.map(_.uid), pageLimit)),
        )
        .map(_.collectOfMapping[VettedPackages])

    "topology store" should {

      "clear all data without affecting other stores" in {
        val store1 = mk(synchronizer1_p1p2_physicalSynchronizerId, "case1a")
        val store2 = mk(da_p1p2_physicalSynchronizerId, "case1b")

        for {
          _ <- update(store1, ts1, add = Seq(nsd_p1))
          _ <- store1.updateDispatchingWatermark(ts1)

          _ <- update(store2, ts1, add = Seq(nsd_p2))
          _ <- store2.updateDispatchingWatermark(ts1)

          _ <- store1.deleteAllData()

          watermarkStore1 <- store1.currentDispatchingWatermark
          maxTimestampStore1 <- store1.maxTimestamp(
            SequencedTime.MaxValue,
            includeRejected = true,
          )

          watermarkStore2 <- store2.currentDispatchingWatermark
          maxTimestampStore2 <- store2.maxTimestamp(
            SequencedTime.MaxValue,
            includeRejected = true,
          )

        } yield {
          maxTimestampStore1 shouldBe empty
          watermarkStore1 shouldBe empty

          maxTimestampStore2 shouldBe Some((SequencedTime(ts1), EffectiveTime(ts1)))
          watermarkStore2 shouldBe Some(ts1)
        }
      }

      "clear partial data without affecting other stores" in {
        val store1 = mk(synchronizer1_p1p2_physicalSynchronizerId, "store1")
        val store2 = mk(da_p1p2_physicalSynchronizerId, "store2")

        update(store1, ts1, add = Seq(nsd_p1, nsd_p2, nsd_p3)).futureValueUS
        update(store2, ts1, add = Seq(nsd_p1, nsd_p2, nsd_p3)).futureValueUS

        import PositiveInt.two

        // store1 can be incrementally cleared
        store1.dumpStoreContent().futureValueUS.result.size shouldBe 3
        store1.deleteDataChunk(two).futureValueUS shouldBe true
        store1.dumpStoreContent().futureValueUS.result.size shouldBe 1
        store1.deleteDataChunk(two).futureValueUS shouldBe true
        store1.dumpStoreContent().futureValueUS.result.size shouldBe 0
        store1.deleteDataChunk(two).futureValueUS shouldBe false

        // store2 is unaffected
        store2.dumpStoreContent().futureValueUS.result.size shouldBe 3
      }

      "properly evolve party participant hosting" in {
        val store = mk(synchronizer1_p1p2_physicalSynchronizerId, "case2")
        def ptpFred(
            participants: HostingParticipant*
        ) =
          makeSignedTx(
            PartyToParticipant.tryCreate(
              partyId = `fred::p2Namepsace`,
              threshold = PositiveInt.one,
              participants = participants,
            )
          )(p1Key)
        val ptp1 = ptpFred(
          HostingParticipant(p1Id, ParticipantPermission.Submission)
        )
        val ptp2 = ptpFred(
          HostingParticipant(p1Id, ParticipantPermission.Submission),
          HostingParticipant(p2Id, ParticipantPermission.Confirmation, onboarding = true),
        )
        val ptp3 = ptpFred(
          HostingParticipant(p1Id, ParticipantPermission.Submission),
          HostingParticipant(p2Id, ParticipantPermission.Confirmation, onboarding = false),
        )
        for {
          _ <- update(store, ts1, add = Seq(ptp1))
          _ <- update(
            store,
            ts2,
            add = Seq(ptp2),
            removals = Map(ptp1.mapping.uniqueKey -> (None, Set(ptp1.transaction.hash))),
          )
          _ <- update(
            store,
            ts3,
            add = Seq(ptp3),
            removals = Map(ptp2.mapping.uniqueKey -> (None, Set(ptp2.transaction.hash))),
          )
          snapshot1 <- inspect(store, TimeQuery.Snapshot(ts1.immediateSuccessor))
          snapshot2 <- inspect(store, TimeQuery.Snapshot(ts2.immediateSuccessor))
          snapshot3 <- inspect(store, TimeQuery.Snapshot(ts3.immediateSuccessor))
        } yield {
          expectTransactions(snapshot1, Seq(ptp1))
          expectTransactions(snapshot2, Seq(ptp2))
          expectTransactions(snapshot3, Seq(ptp3))
        }
      }

      "properly store duplicate records" when {
        "all are sent in one batch" in {
          val store = mk(synchronizer1_p1p2_physicalSynchronizerId, "case3")
          for {
            _ <- store.update(
              SequencedTime(ts1),
              EffectiveTime(ts1),
              removals = Map(),
              additions = Seq(
                ValidatedTopologyTransaction(dop_synchronizer1_proposal, expireImmediately = true),
                ValidatedTopologyTransaction(
                  dop_synchronizer1.copy(signatures =
                    NonEmpty.from(dop_synchronizer1.signatures.drop(1)).value
                  ),
                  expireImmediately = true,
                ),
                ValidatedTopologyTransaction(
                  dop_synchronizer1
                ),
              ),
            )
            snapshot1 <- inspect(store, TimeQuery.Snapshot(ts1.immediateSuccessor))
          } yield {
            snapshot1.result.loneElement.transaction shouldBe dop_synchronizer1
            succeed
          }
        }

        "txs are sent one by one" in {
          val store = mk(synchronizer1_p1p2_physicalSynchronizerId, "case3")
          val txs = Seq(
            (ts1, ValidatedTopologyTransaction(dop_synchronizer1_proposal)),
            (
              ts2,
              ValidatedTopologyTransaction(
                dop_synchronizer1.copy(
                  signatures = NonEmpty.from(dop_synchronizer1.signatures.drop(1)).value,
                  isProposal = true,
                )
              ),
            ),
            (
              ts3,
              ValidatedTopologyTransaction(
                dop_synchronizer1
              ),
            ),
          )
          for {
            _ <- MonadUtil.sequentialTraverse_(txs) { case (ts, tx) =>
              store.update(
                SequencedTime(ts),
                EffectiveTime(ts),
                removals = Map(
                  dop_synchronizer1.mapping.uniqueKey -> (Some(dop_synchronizer1.serial), Set.empty)
                ),
                additions = Seq(tx),
              )
            }
            snapshot1 <- inspect(store, TimeQuery.Snapshot(ts1.immediateSuccessor))
            snapshot1p <- inspect(
              store,
              TimeQuery.Snapshot(ts1.immediateSuccessor),
              proposals = true,
            )
            snapshot3 <- inspect(store, TimeQuery.Snapshot(ts3.immediateSuccessor))
          } yield {
            snapshot1.result shouldBe empty
            snapshot1p.result should have length (1)
            snapshot3.result.loneElement.transaction shouldBe dop_synchronizer1
            succeed
          }
        }

      }

      "deal with authorized transactions" when {
        "handle simple operations" in {
          val store = mk(synchronizer1_p1p2_physicalSynchronizerId, "case4")

          for {
            _ <- update(store, ts1, add = Seq(nsd_p1, dop_synchronizer1_proposal))
            _ <- update(store, ts2, add = Seq(otk_p1))
            _ <- update(store, ts5, add = Seq(dtc_p2_synchronizer1))
            // in the following updates to the store, we add the same onboarding transaction twice
            // for each type of node (participant, mediator, sequencer), to test that
            // findFirstTrustCertificateForParticipant (and respectively for mediator and sequencer)
            // really finds the onboarding transaction with the lowest serial and lowest effective time.
            _ <- update(
              store,
              ts6,
              add = Seq(mds_med1_synchronizer1, dtc_p2_synchronizer1),
              removals = Map(
                dtc_p2_synchronizer1.mapping.uniqueKey -> (dtc_p2_synchronizer1.serial.some, Set.empty)
              ),
            )
            _ <- update(
              store,
              ts7,
              add = Seq(mds_med1_synchronizer1, sds_seq1_synchronizer1),
              removals = Map(
                mds_med1_synchronizer1.mapping.uniqueKey -> (mds_med1_synchronizer1.serial.some, Set.empty)
              ),
            )
            _ <- update(
              store,
              ts8,
              add = Seq(sds_seq1_synchronizer1),
              removals = Map(
                sds_seq1_synchronizer1.mapping.uniqueKey -> (sds_seq1_synchronizer1.serial.some, Set.empty)
              ),
            )

            maxTs <- store.maxTimestamp(SequencedTime.MaxValue, includeRejected = true)
            retrievedTx <- store.findStored(CantonTimestamp.MaxValue, nsd_p1)
            txProtocolVersion <- store.findStoredForVersion(
              CantonTimestamp.MaxValue,
              nsd_p1.transaction,
            )

            proposalTransactions <- inspect(
              store,
              TimeQuery.Range(ts1.some, ts4.some),
              proposals = true,
            )
            proposalTransactionsFiltered <- inspect(
              store,
              TimeQuery.Range(ts1.some, ts4.some),
              proposals = true,
              types = Seq(
                SynchronizerParametersState.code,
                PartyToParticipant.code,
              ), // to test the types filter
            )
            proposalTransactionsFiltered2 <- inspect(
              store,
              TimeQuery.Range(ts1.some, ts4.some),
              proposals = true,
              types = Seq(PartyToParticipant.code),
            )

            positiveProposals <- findPositiveTransactions(store, ts6, isProposal = true)

            txByMappingHash <- store.findTransactionsForMapping(
              EffectiveTime(ts2.immediateSuccessor), // increase since exclusive
              NonEmpty(Set, otk_p1.mapping.uniqueKey),
            )

            _ <- store.updateDispatchingWatermark(ts1)
            tsWatermark <- store.currentDispatchingWatermark

            _ <- update(
              store,
              ts4,
              removals = Map(nsd_p1.mapping.uniqueKey -> (nsd_p1.serial.some, Set.empty)),
            )
            removedByMappingHash <- store.findStored(CantonTimestamp.MaxValue, nsd_p1)
            _ <- update(
              store,
              ts4,
              removals = Map(otk_p1.mapping.uniqueKey -> (None, Set(otk_p1.hash))),
            )
            removedByTxHash <- store.findStored(CantonTimestamp.MaxValue, otk_p1)

            mdsTx <- store.findFirstMediatorStateForMediator(
              mds_med1_synchronizer1.mapping.active.headOption.getOrElse(fail())
            )

            dtsTx <- store.findFirstTrustCertificateForParticipant(
              dtc_p2_synchronizer1.mapping.participantId
            )
            sdsTx <- store.findFirstSequencerStateForSequencer(
              sds_seq1_synchronizer1.mapping.active.headOption.getOrElse(fail())
            )
          } yield {
            assert(maxTs.contains((SequencedTime(ts8), EffectiveTime(ts8))))
            retrievedTx.map(_.transaction) shouldBe Some(nsd_p1)
            txProtocolVersion.map(_.transaction) shouldBe Some(nsd_p1)

            expectTransactions(
              proposalTransactions,
              Seq(
                dop_synchronizer1_proposal
              ), // only proposal transaction, TimeQuery.Range is inclusive on both sides
            )
            expectTransactions(
              proposalTransactionsFiltered,
              Seq(
                dop_synchronizer1_proposal
              ),
            )
            expectTransactions(
              proposalTransactionsFiltered2,
              Nil, // no proposal transaction of type PartyToParticipant in the range
            )
            expectTransactions(positiveProposals, Seq(dop_synchronizer1_proposal))

            txByMappingHash shouldBe Seq(otk_p1)

            tsWatermark shouldBe Some(ts1)

            removedByMappingHash.flatMap(_.validUntil) shouldBe Some(EffectiveTime(ts4))
            removedByTxHash.flatMap(_.validUntil) shouldBe Some(EffectiveTime(ts4))

            dtsTx.value.transaction shouldBe dtc_p2_synchronizer1
            dtsTx.value.validFrom.value shouldBe ts5

            mdsTx.value.transaction shouldBe mds_med1_synchronizer1
            mdsTx.value.validFrom.value shouldBe ts6

            sdsTx.value.transaction shouldBe sds_seq1_synchronizer1
            sdsTx.value.validFrom.value shouldBe ts7
          }
        }
        "able to filter with inspect" in {
          val store = mk(synchronizer1_p1p2_physicalSynchronizerId, "case5")

          for {
            _ <- update(store, ts2, add = Seq(otk_p1))
            _ <- update(store, ts5, add = Seq(dtc_p2_synchronizer1))
            _ <- update(store, ts6, add = Seq(mds_med1_synchronizer1))

            proposalTransactions <- inspect(
              store,
              TimeQuery.HeadState,
            )
            proposalTransactionsFiltered <- inspect(
              store,
              TimeQuery.HeadState,
              types = Seq(
                SynchronizerTrustCertificate.code,
                OwnerToKeyMapping.code,
              ), // to test the types filter
            )
            proposalTransactionsFiltered2 <- inspect(
              store,
              TimeQuery.HeadState,
              types = Seq(PartyToParticipant.code),
            )
          } yield {
            expectTransactions(
              proposalTransactions,
              Seq(
                otk_p1,
                dtc_p2_synchronizer1,
                mds_med1_synchronizer1,
              ),
            )
            expectTransactions(
              proposalTransactionsFiltered,
              Seq(
                otk_p1,
                dtc_p2_synchronizer1,
              ),
            )
            expectTransactions(
              proposalTransactionsFiltered2,
              Nil, // no proposal transaction of type PartyToParticipant in the range
            )
          }
        }

        "able to inspect" in {
          val store = mk(synchronizer1_p1p2_physicalSynchronizerId, "case6")
          for {
            _ <- new InitialTopologySnapshotValidator(
              pureCrypto = testData.factory.syncCryptoClient.crypto.pureCrypto,
              store = store,
              TestBatchingConfig().copy(
                topologyCacheAggregator = BatchAggregatorConfig.defaultsForTesting
              ),
              TopologyConfig.forTesting.copy(validateInitialTopologySnapshot = true),
              Some(defaultStaticSynchronizerParameters),
              timeouts,
              futureSupervisor = futureSupervisor,
              loggerFactory = loggerFactory.appendUnnamedKey("TestName", "case6"),
            ).validateAndApplyInitialTopologySnapshot(bootstrapTransactions)
              .valueOrFail("topology bootstrap")
            headStateTransactions <- inspect(store, TimeQuery.HeadState)
            rangeBetweenTs2AndTs3Transactions <- inspect(
              store,
              TimeQuery.Range(ts2.some, ts3.some),
            )
            snapshotAtTs3Transactions <- inspect(
              store,
              TimeQuery.Snapshot(ts3),
            )
            decentralizedNamespaceTransactions <- inspect(
              store,
              TimeQuery.Range(ts1.some, ts4.some),
              types = Seq(DecentralizedNamespaceDefinition.code),
            )
            removalTransactions <- inspect(
              store,
              timeQuery = TimeQuery.Range(ts1.some, ts4.some),
              op = TopologyChangeOp.Remove.some,
            )
            idP1Transactions <- inspect(
              store,
              timeQuery = TimeQuery.Range(ts1.some, ts4.some),
              idFilter = Some(p1Id.identifier.unwrap),
            )
            idNamespaceTransactions <- inspect(
              store,
              timeQuery = TimeQuery.Range(ts1.some, ts4.some),
              namespaceFilter = Some(dns_p1seq.filterString),
            )
            allParties <- inspectKnownParties(store, ts6)
            onlyFred <- inspectKnownParties(
              store,
              ts6,
              filterParty = `fred::p2Namepsace`.filterString,
            )
            fredFullySpecified <- inspectKnownParties(
              store,
              ts6,
              filterParty = `fred::p2Namepsace`.uid.toProtoPrimitive,
              filterParticipant = p1Id.uid.toProtoPrimitive,
            )
            onlyParticipant2ViaParticipantFilter <- inspectKnownParties(
              store,
              ts6,
              filterParticipant = "participant2",
            )
            onlyParticipant2ViaPartyFilter <- inspectKnownParties(
              store,
              ts6,
              filterParty = "participant2",
            )
            onlyParticipant3 <- inspectKnownParties(store, ts6, filterParticipant = "participant3")
            neitherParty <- inspectKnownParties(store, ts6, "fred::canton", "participant3")
          } yield {
            expectTransactions(
              headStateTransactions,
              Seq(
                nsd_p1,
                nsd_p2,
                nsd_p3,
                dnd_p1p2,
                dop_synchronizer1,
                otk_p1,
                p1_permission_daSynchronizer_removal,
                nsd_seq,
                dtc_p1_synchronizer1,
                dnd_p1seq,
                otk_p2,
                ptp_fred_p1,
                dtc_p2_synchronizer1_update,
              ),
            )
            expectTransactions(
              rangeBetweenTs2AndTs3Transactions,
              Seq(
                dop_synchronizer1,
                otk_p1,
                p1_permission_daSynchronizer,
                p1_permission_daSynchronizer_removal,
                nsd_seq,
                dtc_p1_synchronizer1,
              ),
            )
            expectTransactions(
              snapshotAtTs3Transactions,
              Seq(
                nsd_p1,
                nsd_p2,
                nsd_p3,
                dnd_p1p2,
                dop_synchronizer1,
                otk_p1,
              ), // tx2 include as until is inclusive, tx3 missing as from exclusive
            )
            expectTransactions(decentralizedNamespaceTransactions, Seq(dnd_p1p2, dnd_p1seq))
            expectTransactions(removalTransactions, Seq(p1_permission_daSynchronizer_removal))
            expectTransactions(
              idP1Transactions,
              Seq(
                otk_p1,
                p1_permission_daSynchronizer,
                p1_permission_daSynchronizer_removal,
                dtc_p1_synchronizer1,
              ),
            )
            expectTransactions(idNamespaceTransactions, Seq(dnd_p1seq))

            allParties shouldBe Set(
              dtc_p1_synchronizer1.mapping.participantId.adminParty,
              ptp_fred_p1.mapping.partyId,
              dtc_p2_synchronizer1.mapping.participantId.adminParty,
              // p3 cannot appear here as OTKP3 is only a proposal
            )
            onlyFred shouldBe Set(ptp_fred_p1.mapping.partyId)
            fredFullySpecified shouldBe Set(ptp_fred_p1.mapping.partyId)
            onlyParticipant2ViaParticipantFilter shouldBe Set(
              dtc_p2_synchronizer1.mapping.participantId.adminParty
            )
            onlyParticipant2ViaPartyFilter shouldBe Set(
              dtc_p2_synchronizer1.mapping.participantId.adminParty
            )
            onlyParticipant3 shouldBe Set() // p3 cannot appear as OTK3 is only a proposal
            neitherParty shouldBe Set.empty
          }
        }

        "handle rejected transactions" in {
          val store = mk(synchronizer1_p1p2_physicalSynchronizerId, "case7")

          val bootstrapTransactions = StoredTopologyTransactions(
            Seq[
              (
                  CantonTimestamp,
                  (GenericSignedTopologyTransaction, Option[CantonTimestamp], Option[String300]),
              )
            ](
              ts1 -> (nsd_p1, None, None),
              ts1 -> (otk_p1, None, None),
              ts2 -> (nsd_seq_invalid, Some(ts2), Some(
                String300.tryCreate(s"No delegation found for keys ${p1Key.fingerprint}")
              )),
            ).map { case (from, (tx, until, rejectionReason)) =>
              StoredTopologyTransaction(
                SequencedTime(from),
                EffectiveTime(from),
                until.map(EffectiveTime(_)),
                tx,
                rejectionReason,
              )
            }
          )

          for {
            _ <- new InitialTopologySnapshotValidator(
              factory.syncCryptoClient.crypto.pureCrypto,
              store,
              TestBatchingConfig().copy(
                topologyCacheAggregator = BatchAggregatorConfig.defaultsForTesting
              ),
              TopologyConfig.forTesting.copy(validateInitialTopologySnapshot = true),
              Some(defaultStaticSynchronizerParameters),
              timeouts,
              futureSupervisor = futureSupervisor,
              loggerFactory,
            ).validateAndApplyInitialTopologySnapshot(bootstrapTransactions)
              .valueOrFail("topology bootstrap")

            headStateTransactions <- inspect(store, TimeQuery.HeadState)
          } yield {
            expectTransactions(
              headStateTransactions,
              Seq(nsd_p1, otk_p1), // tx3_NSD was rejected
            )
          }
        }

        "able to findEssentialStateAtSequencedTime" in {
          val store = mk(synchronizer1_p1p2_physicalSynchronizerId, "case8")
          for {
            _ <- update(store, ts2, add = Seq(otk_p1))
            _ <- update(store, ts5, add = Seq(dtc_p2_synchronizer1))
            _ <- update(store, ts6, add = Seq(mds_med1_synchronizer1))

            transactionsAtTs6 <- FutureUnlessShutdown.outcomeF(
              store
                .findEssentialStateAtSequencedTime(
                  asOfInclusive = SequencedTime(ts6),
                  includeRejected = true,
                )
                .runWith(Sink.seq)
            )
          } yield {
            expectTransactions(
              StoredTopologyTransactions(transactionsAtTs6),
              Seq(
                otk_p1,
                dtc_p2_synchronizer1,
                mds_med1_synchronizer1,
              ),
            )
          }
        }

        "able to correctly hash" in {
          val store = mk(synchronizer1_p1p2_physicalSynchronizerId, "case8.1")

          for {
            _ <- update(
              store,
              SignedTopologyTransaction.InitialTopologySequencingTime,
              add = Seq(otk_p1, dtc_p2_synchronizer1),
            )
            // replaces the dtc, so that the first dtc gets a validUntil
            _ <- update(store, ts1, add = Seq(mds_med1_synchronizer1))
            _ <- update(store, ts2, add = Seq(dtc_p2_synchronizer1_update))
            hashes <- MonadUtil.sequentialTraverse(
              Seq(SignedTopologyTransaction.InitialTopologySequencingTime, ts1, ts2)
            ) { ts =>
              for {
                legacyHash <- store.findEssentialStateHashAtSequencedTime(SequencedTime(ts))
                extendedHash <- store.findEssentialStateHashAtSequencedTimeV2(SequencedTime(ts))
                snapshot <- FutureUnlessShutdown.outcomeF(
                  store
                    .findEssentialStateAtSequencedTime(SequencedTime(ts), includeRejected = true)
                    .runWith(Sink.seq)
                )
              } yield (legacyHash, extendedHash, snapshot)
            }
          } yield {
            val expectedState = Seq(
              Seq(otk_p1, dtc_p2_synchronizer1),
              Seq(mds_med1_synchronizer1),
              Seq(dtc_p2_synchronizer1_update),
            ).inits.map(_.flatten).filter(_.nonEmpty).toSeq.reverse

            hashes.zip(expectedState).foreach {
              case ((legacy, extended, snapshot), expectedSnapshot) =>
                snapshot.map(_.transaction) should contain theSameElementsInOrderAs expectedSnapshot
                // the extended hash is what a client computes over the downloaded snapshot
                extended shouldBe snapshot
                  .foldLeft(TopologyStateHash.build())(_.addTransaction(_, testedProtocolVersion))
                  .finish()
                legacy shouldBe snapshot
                  .map(_.hash)
                  .foldLeft(TopologyStateHash.build())(_.addHash(_))
                  .finish()
                extended should not be legacy
            }
            // each timestamp should produce a different hash
            hashes.map(_._1).distinct should have size 3L
            hashes.map(_._2).distinct should have size 3L
          }
        }

        "able to find latest vetted packages changes in order" in {
          val store = mk(da_vp123_physicalSynchronizerId, "case9a")

          def isNotSortedNaively(
              vps: StoredTopologyTransactions[TopologyChangeOp, VettedPackages]
          ): Assertion = {
            val ids = toParticipantIds(vps)
            ids.sortBy(_.uid.toProtoPrimitive) should not equal ids
          }

          def isSorted(
              vps: StoredTopologyTransactions[TopologyChangeOp, VettedPackages]
          ): Assertion = {
            val keys = toParticipantIds(vps).map(id =>
              id.uid.identifier.toProtoPrimitive
                -> id.uid.namespace.toProtoPrimitive
            )
            keys.sorted should equal(keys)
          }

          for {
            _ <- update(
              store,
              ts1,
              add = Seq(vp_vp3_synchronizer1, vp_vp2_synchronizer1, vp_vp1_synchronizer1),
            )

            vettedPackagesAll <- findLatestPagedVettingChanges(
              store = store,
              participantsFilter = None,
              participantStartExclusive = None,
              pageLimit = 1000,
            )

            vettedPackagesOnly2 <- findLatestPagedVettingChanges(
              store = store,
              participantsFilter = None,
              participantStartExclusive = None,
              pageLimit = 2,
            )

            vettedPackagesBounded <- findLatestPagedVettingChanges(
              store = store,
              participantsFilter = None,
              participantStartExclusive = Some(vp1Id),
              pageLimit = 1000,
            )

            vettedPackagesUserSpecified <- findLatestPagedVettingChanges(
              store = store,
              participantsFilter = Some(NonEmpty(Set, vp1Id, vp2Id)),
              participantStartExclusive = None,
              pageLimit = 1000,
            )

            vettedPackagesUserSpecifiedBounded <- findLatestPagedVettingChanges(
              store = store,
              participantsFilter = Some(NonEmpty(Set, vp1Id, vp2Id)),
              participantStartExclusive = Some(vp1Id),
              pageLimit = 1000,
            )
          } yield {
            vettedPackagesAll.result should have length 3
            isSorted(vettedPackagesAll)
            isNotSortedNaively(vettedPackagesAll)

            vettedPackagesOnly2.result should have length 2
            isSorted(vettedPackagesOnly2)
            toParticipantIds(vettedPackagesOnly2) should equal(Seq(vp1Id, vp2Id))

            vettedPackagesBounded.result should have length 2
            isSorted(vettedPackagesBounded)
            toParticipantIds(vettedPackagesBounded) should equal(Seq(vp2Id, vp3Id))

            vettedPackagesUserSpecified.result should have length 2
            isSorted(vettedPackagesUserSpecified)
            toParticipantIds(vettedPackagesUserSpecified) should equal(Seq(vp1Id, vp2Id))

            vettedPackagesUserSpecifiedBounded.result should have length 1
            toParticipantIds(vettedPackagesUserSpecifiedBounded) should equal(Seq(vp2Id))
          }

        }

        "not lose participants when paging with a filter longer than one query batch" in {
          val store = mk(da_vp123_physicalSynchronizerId, "case9b")

          // Chunks follow the filter's input order, so with `maxItemsInBatch = 2`,
          // the chunks are: [vp1Id, vp2Id], [vp3Id]
          val filter = NonEmpty(Set, vp1Id, vp2Id, vp3Id)

          def nextPage(after: Option[ParticipantId]) =
            findLatestPagedVettingChanges(
              store = store,
              participantsFilter = Some(filter),
              participantStartExclusive = after,
              pageLimit = 1,
            )

          for {
            _ <- update(
              store,
              ts1,
              add = Seq(vp_vp3_synchronizer1, vp_vp2_synchronizer1, vp_vp1_synchronizer1),
            )

            // Each chunk query gets the page limit and fills it, so without merging the results
            // and cutting back, page1 is [vp1Id, vp3Id] and resuming after vp3Id we'd lose vp2Id.
            page1 <- nextPage(None)
            page2 <- nextPage(toParticipantIds(page1).lastOption)
            page3 <- nextPage(toParticipantIds(page2).lastOption)
            page4 <- nextPage(toParticipantIds(page3).lastOption)
          } yield {
            toParticipantIds(page1) should equal(Seq(vp1Id))
            toParticipantIds(page2) should equal(Seq(vp2Id))
            toParticipantIds(page3) should equal(Seq(vp3Id))
            toParticipantIds(page4) shouldBe empty
          }
        }

        "able to find positive transactions" in {
          val store = mk(synchronizer1_p1p2_physicalSynchronizerId, "case9")

          for {
            _ <- new InitialTopologySnapshotValidator(
              factory.syncCryptoClient.crypto.pureCrypto,
              store,
              TestBatchingConfig().copy(
                topologyCacheAggregator = BatchAggregatorConfig.defaultsForTesting
              ),
              TopologyConfig.forTesting.copy(validateInitialTopologySnapshot = true),
              Some(defaultStaticSynchronizerParameters),
              timeouts,
              futureSupervisor = futureSupervisor,
              loggerFactory,
            ).validateAndApplyInitialTopologySnapshot(bootstrapTransactions)
              .valueOrFail("topology bootstrap")

            positiveTransactions <- findPositiveTransactions(store, ts6)
            positiveTransactionsExclusive <- findPositiveTransactions(
              store,
              ts5,
            )
            positiveTransactionsInclusive <- findPositiveTransactions(
              store,
              ts5,
              asOfInclusive = true,
            )
            selectiveMappingTransactions <- findPositiveTransactions(
              store,
              ts6,
              types = Seq(
                DecentralizedNamespaceDefinition.code,
                OwnerToKeyMapping.code,
                PartyToParticipant.code,
              ),
            )
            uidFilterTransactions <- findPositiveTransactions(
              store,
              ts6,
              filterUid = Some(
                NonEmpty(
                  Seq,
                  ptp_fred_p1.mapping.partyId.uid,
                  dtc_p2_synchronizer1.mapping.participantId.uid,
                )
              ),
            )
            namespaceFilterTransactions <- findPositiveTransactions(
              store,
              ts6,
              filterNamespace = Some(
                NonEmpty(Seq, dns_p1seq, p2Namespace)
              ),
            )

            uidAndNamespaceFilterTransactions <- findPositiveTransactions(
              store,
              ts6,
              filterNamespace = Some(
                NonEmpty(Seq, p1Namespace)
              ),
              filterUid = Some(
                // p1's uid filter should be subsumed by p1's namespace query
                NonEmpty(Seq, p1Id.uid, p2Id.uid)
              ),
            )

            essentialStateTransactions <- FutureUnlessShutdown.outcomeF(
              store
                .findEssentialStateAtSequencedTime(
                  SequencedTime(ts6),
                  includeRejected = false,
                )
                .runWith(Sink.seq)
            )

            essentialStateTransactionsWithRejections <- FutureUnlessShutdown.outcomeF(
              store
                .findEssentialStateAtSequencedTime(
                  SequencedTime(ts6),
                  includeRejected = true,
                )
                .runWith(Sink.seq)
            )

            upcomingTransactions <- store.findUpcomingEffectiveChanges(asOfInclusive = ts4)

            dispatchingTransactionsAfter <- store.findDispatchingTransactionsAfter(
              timestampExclusive = ts1,
              limit = None,
            )

            onboardingTransactionUnlessShutdown <- store
              .findParticipantOnboardingTransactions(
                p2Id,
                synchronizer1_p1p2_synchronizerId,
              )
          } yield {
            expectTransactions(
              positiveTransactions,
              Seq(
                nsd_p1,
                nsd_p2,
                nsd_p3,
                dnd_p1p2,
                dop_synchronizer1,
                otk_p1,
                nsd_seq,
                dtc_p1_synchronizer1,
                dnd_p1seq,
                otk_p2,
                ptp_fred_p1,
                dtc_p2_synchronizer1,
              ),
            )
            expectTransactions(
              positiveTransactionsExclusive,
              Seq(
                nsd_p1,
                nsd_p2,
                nsd_p3,
                dnd_p1p2,
                dop_synchronizer1,
                otk_p1,
                nsd_seq,
                dtc_p1_synchronizer1,
                dnd_p1seq,
                otk_p2,
              ),
            )
            expectTransactions(
              positiveTransactionsInclusive,
              positiveTransactions.result.map(_.transaction),
            )
            expectTransactions(
              selectiveMappingTransactions,
              Seq(dnd_p1p2, otk_p1, dnd_p1seq, otk_p2, ptp_fred_p1),
            )
            expectTransactions(
              uidFilterTransactions,
              Seq(otk_p2, ptp_fred_p1, dtc_p2_synchronizer1),
            )
            expectTransactions(
              namespaceFilterTransactions,
              Seq(nsd_p2, dnd_p1seq, otk_p2, ptp_fred_p1, dtc_p2_synchronizer1),
            )
            expectTransactions(
              uidAndNamespaceFilterTransactions,
              Seq(nsd_p1, otk_p1, dtc_p1_synchronizer1, otk_p2, dtc_p2_synchronizer1),
            )

            // Essential state currently encompasses all transactions at the specified time
            expectTransactions(
              StoredTopologyTransactions(essentialStateTransactions),
              bootstrapTransactions.result
                .filter(tx => tx.validFrom.value <= ts6 && tx.rejectionReason.isEmpty)
                .map(_.transaction),
            )

            // Essential state with rejection currently encompasses all transactions at the specified time
            expectTransactions(
              StoredTopologyTransactions(essentialStateTransactionsWithRejections),
              bootstrapTransactions.result.map(_.transaction),
            )

            upcomingTransactions shouldBe bootstrapTransactions.result.collect {
              case tx if tx.validFrom.value >= ts4 =>
                TopologyStore.Change.Other(tx.sequenced, tx.validFrom)
            }.distinct

            expectTransactions(
              dispatchingTransactionsAfter,
              Seq(
                dop_synchronizer1,
                otk_p1,
                p1_permission_daSynchronizer,
                p1_permission_daSynchronizer_removal,
                nsd_seq,
                dtc_p1_synchronizer1,
                dnd_p1seq,
                otk_p3_proposal,
                otk_p2,
                ptp_fred_p1,
                dtc_p2_synchronizer1,
                dtc_p2_synchronizer1_update,
              ),
            )

            onboardingTransactionUnlessShutdown shouldBe Seq(
              nsd_p2,
              otk_p2,
              dtc_p2_synchronizer1,
              dtc_p2_synchronizer1_update,
            )

          }
        }

        "correctly store rejected and accepted topology transactions with the same unique key within a batch" in {
          val store = mk(synchronizer1_p1p2_physicalSynchronizerId, "case10")

          // * create two transactions with the same unique key but different content.
          // * use the signatures of the transaction to accept for the transaction to reject.
          // * put the rejected transaction before accepted one in the batch to be stored.
          // => if the DB unique key is not specific enough (ie doesn't cover the content), then
          //    the accepted transaction will not be stored correctly.

          val good_otk = makeSignedTx(
            OwnerToKeyMapping.tryCreate(p1Id, NonEmpty(Seq, factory.SigningKeys.key1))
          )(p1Key, factory.SigningKeys.key1)

          val bad_otkTx = makeSignedTx(
            OwnerToKeyMapping.tryCreate(p1Id, NonEmpty(Seq, factory.EncryptionKeys.key2))
          )(p1Key, factory.SigningKeys.key2)
          val bad_otk = bad_otkTx
            .copy(signatures =
              good_otk.signatures.map(sig =>
                SingleTransactionSignature(bad_otkTx.hash, sig.signature)
              )
            )

          for {
            _ <- store.update(
              SequencedTime(ts1),
              EffectiveTime(ts1),
              removals = Map.empty,
              additions = Seq(
                ValidatedTopologyTransaction(
                  bad_otk,
                  Some(
                    TopologyTransactionRejection.RequiredMapping.InvalidTopologyMapping(
                      "bad signature"
                    )
                  ),
                ),
                ValidatedTopologyTransaction(good_otk),
              ),
            )
            txsAtTs2 <- findPositiveTransactions(
              store,
              asOf = ts2,
              types = Seq(Code.OwnerToKeyMapping),
            )
          } yield txsAtTs2.result.loneElement.transaction shouldBe good_otk
        }

        "return the right transactions on state key requests" in {
          val store = mk(synchronizer1_p1p2_physicalSynchronizerId, "case10")

          def validate(s: GenericStoredTopologyTransactions)(
              expected: Set[
                (GenericSignedTopologyTransaction, CantonTimestamp, Option[CantonTimestamp])
              ]
          ): Assertion = {
            val have = s.result
              .map(r => (r.mapping, r.validFrom.value, r.validUntil.map(_.value)))
              .toSet

            val converted = expected.map { case (a, b, c) => (a.mapping, b, c) }
            val missing = converted -- have
            val excess = have -- converted

            if (missing.nonEmpty || excess.nonEmpty) {
              logger.warn(
                s"Missing:\n  ${missing.mkString("\n  ")}\nExcess:\n  ${excess.mkString("\n  ")}"
              )
            }
            missing shouldBe empty
            excess shouldBe empty

          }

          val et = EffectiveTime(ts1)

          for {
            _ <- update(store, ts1, add = Seq(nsd_p1, nsd_p2, otk_p1))
            _ <- update(store, ts2, add = Seq(otk_p2))
            _ <- update(
              store,
              ts3,
              add = Seq(),
              removals = Map(
                nsd_p2.mapping.uniqueKey -> (Some(nsd_p2.serial), Set.empty),
                otk_p2.mapping.uniqueKey -> (Some(otk_p2.serial), Set.empty),
              ),
            )
            _ <- update(store, ts4, add = Seq(dtc_p2_synchronizer1))
            _ <- update(store, ts5, add = Seq(mds_med1_synchronizer1))
            allNsF <- store.fetchAllDescending(
              Seq(
                StateKeyFetch(nsd_p1.mapping.code, nsd_p1.mapping.namespace, None, et),
                StateKeyFetch(nsd_p2.mapping.code, nsd_p2.mapping.namespace, None, et),
              )
            )
            onlyNs1 <- store.fetchAllDescending(
              Seq(
                StateKeyFetch(nsd_p1.mapping.code, nsd_p1.mapping.namespace, None, et)
              )
            )
            mix <- store.fetchAllDescending(
              Seq(
                StateKeyFetch(nsd_p1.mapping.code, nsd_p1.mapping.namespace, None, et),
                StateKeyFetch(
                  otk_p2.mapping.code,
                  otk_p2.mapping.namespace,
                  otk_p2.mapping.maybeUid.map(_.identifier),
                  et,
                ),
              )
            )
            onlyUid <- store.fetchAllDescending(
              Seq(
                StateKeyFetch(
                  otk_p2.mapping.code,
                  otk_p2.mapping.namespace,
                  otk_p2.mapping.maybeUid.map(_.identifier),
                  et,
                ),
                StateKeyFetch(
                  otk_p1.mapping.code,
                  otk_p1.mapping.namespace,
                  otk_p1.mapping.maybeUid.map(_.identifier),
                  et,
                ),
              )
            )
          } yield {
            validate(onlyUid)(Set((otk_p2, ts2, ts3.some), (otk_p1, ts1, None)))
            validate(mix)(Set((otk_p2, ts2, ts3.some), (nsd_p1, ts1, None)))
            validate(onlyNs1)(Set((nsd_p1, ts1, None)))
            validate(allNsF)(Set((nsd_p1, ts1, None), (nsd_p2, ts1, ts3.some)))

          }
        }

      }

      "compute correctly effective state changes" when {
        def assertResult(
            actual: Seq[EffectiveStateChange],
            expected: Seq[EffectiveStateChange],
        ): Assertion = {
          type PosTxSet = Set[StoredTopologyTransaction[TopologyChangeOp.Replace, TopologyMapping]]
          val emptyPositive: PositiveStoredTopologyTransactions =
            StoredTopologyTransactions(Nil)
          def makeComparable(
              effectiveStateChange: EffectiveStateChange
          ): (EffectiveStateChange, PosTxSet, PosTxSet) =
            (
              effectiveStateChange.copy(
                before = emptyPositive, // clear for comparison
                after = emptyPositive, // clear for comparison
              ),
              effectiveStateChange.before.result.toSet,
              effectiveStateChange.after.result.toSet,
            )
          actual.map(makeComparable).toSet shouldBe expected.map(makeComparable).toSet
        }

        "store is evolving in different ways" in {
          val store = mk(synchronizer1_p1p2_physicalSynchronizerId, "case11")

          for {
            // store is empty
            atResultEmpty <- store.findEffectiveStateChanges(
              fromEffectiveInclusive = ts1,
              onlyAtEffective = true,
            )
            fromResultEmpty <- store.findEffectiveStateChanges(
              fromEffectiveInclusive = ts1,
              onlyAtEffective = false,
            )
            _ = {
              atResultEmpty shouldBe List()
              fromResultEmpty shouldBe List()
            }

            // added a party mapping
            partyToParticipant1 = makeSignedTx(
              PartyToParticipant
                .create(
                  partyId = party1,
                  threshold = PositiveInt.one,
                  participants = Seq(
                    HostingParticipant(
                      participantId = p1Id,
                      permission = ParticipantPermission.Submission,
                    )
                  ),
                  partySigningKeysWithThreshold = None,
                )
                .value
            )(p1Key)
            proposedPartyToParticipant = makeSignedTx(
              mapping = PartyToParticipant
                .create(
                  partyId = party3,
                  threshold = PositiveInt.one,
                  participants = Seq(
                    HostingParticipant(
                      participantId = p1Id,
                      permission = ParticipantPermission.Submission,
                    )
                  ),
                  partySigningKeysWithThreshold = None,
                )
                .value,
              isProposal = true,
            )(p1Key)
            rejectedPartyToParticipant = makeSignedTx(
              mapping = PartyToParticipant
                .create(
                  partyId = party2,
                  threshold = PositiveInt.one,
                  participants = Seq(
                    HostingParticipant(
                      participantId = p1Id,
                      permission = ParticipantPermission.Submission,
                    )
                  ),
                  partySigningKeysWithThreshold = None,
                )
                .value
            )(p1Key)
            _ <- store.update(
              SequencedTime(ts1),
              EffectiveTime(ts2),
              removals = Map.empty,
              additions = Seq(
                ValidatedTopologyTransaction(
                  transaction = partyToParticipant1,
                  rejectionReason = None,
                ),
                ValidatedTopologyTransaction(
                  transaction = rejectedPartyToParticipant,
                  rejectionReason =
                    Some(TopologyTransactionRejection.RequiredMapping.InvalidTopologyMapping("sad")),
                ),
                ValidatedTopologyTransaction(
                  transaction = proposedPartyToParticipant,
                  rejectionReason = None,
                ),
              ),
            )
            _ <- for {
              atTs1Result <- store.findEffectiveStateChanges(
                fromEffectiveInclusive = ts1,
                onlyAtEffective = true,
              )

              atTs2ResultWithoutMappingFilter <- store.findEffectiveStateChanges(
                fromEffectiveInclusive = ts2,
                onlyAtEffective = true,
              )
              atTs2ResultWithMappingFilter <- store.findEffectiveStateChanges(
                fromEffectiveInclusive = ts2,
                onlyAtEffective = true,
                filterTypes = Some(NonEmpty(Seq, TopologyMapping.Code.PartyToParticipant)),
              )
              // no OTK
              atTs2ResultWithMappingEmptyFilter <- store.findEffectiveStateChanges(
                fromEffectiveInclusive = ts2,
                onlyAtEffective = true,
                filterTypes = Some(NonEmpty(Seq, TopologyMapping.Code.OwnerToKeyMapping)),
              )
              atTs3Result <- store.findEffectiveStateChanges(
                fromEffectiveInclusive = ts3,
                onlyAtEffective = true,
              )
              fromTs1Result <- store.findEffectiveStateChanges(
                fromEffectiveInclusive = ts1,
                onlyAtEffective = false,
              )
              fromTs2Result <- store.findEffectiveStateChanges(
                fromEffectiveInclusive = ts2,
                onlyAtEffective = false,
              )
              fromTs3Result <- store.findEffectiveStateChanges(
                fromEffectiveInclusive = ts3,
                onlyAtEffective = false,
              )
            } yield {
              val resultTs2 = EffectiveStateChange(
                effectiveTime = EffectiveTime(ts2),
                sequencedTime = SequencedTime(ts1),
                before = StoredTopologyTransactions[TopologyChangeOp.Replace, TopologyMapping](
                  Seq.empty
                ),
                after = StoredTopologyTransactions[TopologyChangeOp.Replace, TopologyMapping](
                  Seq(
                    StoredTopologyTransaction(
                      sequenced = SequencedTime(ts1),
                      validFrom = EffectiveTime(ts2),
                      validUntil = None,
                      transaction = partyToParticipant1,
                      rejectionReason = None,
                    )
                  )
                ),
              )
              assertResult(atTs1Result, Seq.empty)

              assertResult(atTs2ResultWithoutMappingFilter, Seq(resultTs2))
              assertResult(atTs2ResultWithMappingFilter, Seq(resultTs2))
              assertResult(atTs2ResultWithMappingEmptyFilter, Seq())

              assertResult(atTs3Result, Seq.empty)
              assertResult(fromTs1Result, Seq(resultTs2))
              assertResult(fromTs2Result, Seq(resultTs2))
              assertResult(fromTs3Result, Seq.empty)
              ()
            }

            // changed a party mapping, and adding mapping for a different party
            partyToParticipant2transient1 = makeSignedTx(
              mapping = PartyToParticipant
                .create(
                  partyId = party1,
                  threshold = PositiveInt.one,
                  participants = Seq(
                    HostingParticipant(
                      participantId = p1Id,
                      permission = ParticipantPermission.Confirmation,
                    ),
                    HostingParticipant(
                      participantId = p2Id,
                      permission = ParticipantPermission.Submission,
                    ),
                  ),
                  partySigningKeysWithThreshold = None,
                )
                .value,
              serial = PositiveInt.two,
            )(p1Key, p2Key)
            partyToParticipant2transient2 = makeSignedTx(
              mapping = PartyToParticipant
                .create(
                  partyId = party1,
                  threshold = PositiveInt.one,
                  participants = Seq(
                    HostingParticipant(
                      participantId = p1Id,
                      permission = ParticipantPermission.Observation,
                    ),
                    HostingParticipant(
                      participantId = p2Id,
                      permission = ParticipantPermission.Submission,
                    ),
                  ),
                  partySigningKeysWithThreshold = None,
                )
                .value,
              serial = PositiveInt.three,
            )(p1Key, p2Key)
            partyToParticipant2transient3 = makeSignedTx(
              mapping = PartyToParticipant
                .create(
                  partyId = party1,
                  threshold = PositiveInt.one,
                  participants = Seq(
                    HostingParticipant(
                      participantId = p1Id,
                      permission = ParticipantPermission.Observation,
                    ),
                    HostingParticipant(
                      participantId = p2Id,
                      permission = ParticipantPermission.Submission,
                    ),
                  ),
                  partySigningKeysWithThreshold = None,
                )
                .value,
              op = TopologyChangeOp.Remove,
              serial = PositiveInt.tryCreate(4),
            )(p1Key)
            partyToParticipant2 = makeSignedTx(
              mapping = PartyToParticipant
                .create(
                  partyId = party1,
                  threshold = PositiveInt.one,
                  participants = Seq(
                    HostingParticipant(
                      participantId = p1Id,
                      permission = ParticipantPermission.Submission,
                    ),
                    HostingParticipant(
                      participantId = p2Id,
                      permission = ParticipantPermission.Submission,
                    ),
                  ),
                  partySigningKeysWithThreshold = None,
                )
                .value,
              serial = PositiveInt.tryCreate(5),
            )(p1Key, p2Key)
            party2ToParticipant = makeSignedTx(
              mapping = PartyToParticipant
                .create(
                  partyId = party2,
                  threshold = PositiveInt.one,
                  participants = Seq(
                    HostingParticipant(
                      participantId = p1Id,
                      permission = ParticipantPermission.Confirmation,
                    ),
                    HostingParticipant(
                      participantId = p2Id,
                      permission = ParticipantPermission.Observation,
                    ),
                  ),
                  partySigningKeysWithThreshold = None,
                )
                .value,
              serial = PositiveInt.one,
            )(p1Key, p2Key)
            _ <- store.update(
              SequencedTime(ts2),
              EffectiveTime(ts3),
              removals = Map(
                partyToParticipant2.mapping.uniqueKey -> (Some(
                  partyToParticipant2.serial
                ), Set.empty)
              ),
              additions = Seq(
                ValidatedTopologyTransaction(
                  transaction = partyToParticipant2transient1,
                  rejectionReason = None,
                  expireImmediately = true,
                ),
                ValidatedTopologyTransaction(
                  transaction = partyToParticipant2transient2,
                  rejectionReason = None,
                  expireImmediately = true,
                ),
                ValidatedTopologyTransaction(
                  transaction = partyToParticipant2transient3,
                  rejectionReason = None,
                  expireImmediately = true,
                ),
                ValidatedTopologyTransaction(
                  transaction = partyToParticipant2,
                  rejectionReason = None,
                ),
                ValidatedTopologyTransaction(
                  transaction = party2ToParticipant,
                  rejectionReason = None,
                ),
              ),
            )
            resultTs2 = EffectiveStateChange(
              effectiveTime = EffectiveTime(ts2),
              sequencedTime = SequencedTime(ts1),
              before = StoredTopologyTransactions[TopologyChangeOp.Replace, TopologyMapping](
                Seq.empty
              ),
              after = StoredTopologyTransactions[TopologyChangeOp.Replace, TopologyMapping](
                Seq(
                  StoredTopologyTransaction(
                    sequenced = SequencedTime(ts1),
                    validFrom = EffectiveTime(ts2),
                    validUntil = Some(EffectiveTime(ts3)),
                    transaction = partyToParticipant1,
                    rejectionReason = None,
                  )
                )
              ),
            )
            _ <- for {
              atTs2Result <- store.findEffectiveStateChanges(
                fromEffectiveInclusive = ts2,
                onlyAtEffective = true,
              )
              atTs3Result <- store.findEffectiveStateChanges(
                fromEffectiveInclusive = ts3,
                onlyAtEffective = true,
              )
              atTs4Result <- store.findEffectiveStateChanges(
                fromEffectiveInclusive = ts4,
                onlyAtEffective = true,
              )
              fromTs2Result <- store.findEffectiveStateChanges(
                fromEffectiveInclusive = ts2,
                onlyAtEffective = false,
              )
              fromTs3Result <- store.findEffectiveStateChanges(
                fromEffectiveInclusive = ts3,
                onlyAtEffective = false,
              )
              fromTs4Result <- store.findEffectiveStateChanges(
                fromEffectiveInclusive = ts4,
                onlyAtEffective = false,
              )
            } yield {
              val resultTs3 = EffectiveStateChange(
                effectiveTime = EffectiveTime(ts3),
                sequencedTime = SequencedTime(ts2),
                before = StoredTopologyTransactions[TopologyChangeOp.Replace, TopologyMapping](
                  Seq(
                    StoredTopologyTransaction(
                      sequenced = SequencedTime(ts1),
                      validFrom = EffectiveTime(ts2),
                      validUntil = Some(EffectiveTime(ts3)),
                      transaction = partyToParticipant1,
                      rejectionReason = None,
                    )
                  )
                ),
                after = StoredTopologyTransactions[TopologyChangeOp.Replace, TopologyMapping](
                  Seq(
                    StoredTopologyTransaction(
                      sequenced = SequencedTime(ts2),
                      validFrom = EffectiveTime(ts3),
                      validUntil = None,
                      transaction = partyToParticipant2,
                      rejectionReason = None,
                    ),
                    StoredTopologyTransaction(
                      sequenced = SequencedTime(ts2),
                      validFrom = EffectiveTime(ts3),
                      validUntil = None,
                      transaction = party2ToParticipant,
                      rejectionReason = None,
                    ),
                  )
                ),
              )
              assertResult(atTs2Result, Seq(resultTs2))
              assertResult(atTs3Result, Seq(resultTs3))
              assertResult(atTs4Result, Seq.empty)
              assertResult(fromTs2Result, Seq(resultTs2, resultTs3))
              assertResult(fromTs3Result, Seq(resultTs3))
              assertResult(fromTs4Result, Seq.empty)
              ()
            }

            // remove a party mapping
            partyToParticipant3 = makeSignedTx(
              mapping = PartyToParticipant
                .create(
                  partyId = party1,
                  threshold = PositiveInt.one,
                  participants = Seq(
                    HostingParticipant(
                      participantId = p1Id,
                      permission = ParticipantPermission.Submission,
                    ),
                    HostingParticipant(
                      participantId = p2Id,
                      permission = ParticipantPermission.Submission,
                    ),
                  ),
                  partySigningKeysWithThreshold = None,
                )
                .value,
              op = TopologyChangeOp.Remove,
              serial = PositiveInt.tryCreate(6),
            )(p1Key)
            _ <- store.update(
              SequencedTime(ts3),
              EffectiveTime(ts4),
              removals = Map(
                partyToParticipant3.mapping.uniqueKey -> (Some(
                  partyToParticipant3.serial
                ), Set.empty)
              ),
              additions = Seq(
                ValidatedTopologyTransaction(
                  transaction = partyToParticipant3,
                  rejectionReason = None,
                )
              ),
            )
            resultTs3 = EffectiveStateChange(
              effectiveTime = EffectiveTime(ts3),
              sequencedTime = SequencedTime(ts2),
              before = StoredTopologyTransactions[TopologyChangeOp.Replace, TopologyMapping](
                Seq(
                  StoredTopologyTransaction(
                    sequenced = SequencedTime(ts1),
                    validFrom = EffectiveTime(ts2),
                    validUntil = Some(EffectiveTime(ts3)),
                    transaction = partyToParticipant1,
                    rejectionReason = None,
                  )
                )
              ),
              after = StoredTopologyTransactions[TopologyChangeOp.Replace, TopologyMapping](
                Seq(
                  StoredTopologyTransaction(
                    sequenced = SequencedTime(ts2),
                    validFrom = EffectiveTime(ts3),
                    validUntil = Some(EffectiveTime(ts4)),
                    transaction = partyToParticipant2,
                    rejectionReason = None,
                  ),
                  StoredTopologyTransaction(
                    sequenced = SequencedTime(ts2),
                    validFrom = EffectiveTime(ts3),
                    validUntil = None,
                    transaction = party2ToParticipant,
                    rejectionReason = None,
                  ),
                )
              ),
            )
            resultTs4 = EffectiveStateChange(
              effectiveTime = EffectiveTime(ts4),
              sequencedTime = SequencedTime(ts3),
              before = StoredTopologyTransactions[TopologyChangeOp.Replace, TopologyMapping](
                Seq(
                  StoredTopologyTransaction(
                    sequenced = SequencedTime(ts2),
                    validFrom = EffectiveTime(ts3),
                    validUntil = Some(EffectiveTime(ts4)),
                    transaction = partyToParticipant2,
                    rejectionReason = None,
                  )
                )
              ),
              after = StoredTopologyTransactions[TopologyChangeOp.Replace, TopologyMapping](
                Seq.empty
              ),
            )
            _ <- for {
              atTs3Result <- store.findEffectiveStateChanges(
                fromEffectiveInclusive = ts3,
                onlyAtEffective = true,
              )
              atTs4Result <- store.findEffectiveStateChanges(
                fromEffectiveInclusive = ts4,
                onlyAtEffective = true,
              )
              atTs5Result <- store.findEffectiveStateChanges(
                fromEffectiveInclusive = ts5,
                onlyAtEffective = true,
              )
              fromTs3Result <- store.findEffectiveStateChanges(
                fromEffectiveInclusive = ts3,
                onlyAtEffective = false,
              )
              fromTs4Result <- store.findEffectiveStateChanges(
                fromEffectiveInclusive = ts4,
                onlyAtEffective = false,
              )
              fromTs5Result <- store.findEffectiveStateChanges(
                fromEffectiveInclusive = ts5,
                onlyAtEffective = false,
              )
            } yield {
              assertResult(atTs3Result, Seq(resultTs3))
              assertResult(atTs4Result, Seq(resultTs4))
              assertResult(atTs5Result, Seq.empty)
              assertResult(fromTs3Result, Seq(resultTs3, resultTs4))
              assertResult(fromTs4Result, Seq(resultTs4))
              assertResult(fromTs5Result, Seq.empty)
              ()
            }

            // add remove twice, both transient
            partyToParticipant4transient1 = makeSignedTx(
              mapping = PartyToParticipant
                .create(
                  partyId = party1,
                  threshold = PositiveInt.one,
                  participants = Seq(
                    HostingParticipant(
                      participantId = p1Id,
                      permission = ParticipantPermission.Observation,
                    )
                  ),
                  partySigningKeysWithThreshold = None,
                )
                .value,
              op = TopologyChangeOp.Replace,
              serial = PositiveInt.tryCreate(7),
            )(p1Key)
            partyToParticipant4transient2 = makeSignedTx(
              mapping = PartyToParticipant
                .create(
                  partyId = party1,
                  threshold = PositiveInt.one,
                  participants = Seq(
                    HostingParticipant(
                      participantId = p1Id,
                      permission = ParticipantPermission.Observation,
                    )
                  ),
                  partySigningKeysWithThreshold = None,
                )
                .value,
              op = TopologyChangeOp.Remove,
              serial = PositiveInt.tryCreate(8),
            )(p1Key)
            partyToParticipant4transient3 = makeSignedTx(
              mapping = PartyToParticipant
                .create(
                  partyId = party1,
                  threshold = PositiveInt.one,
                  participants = Seq(
                    HostingParticipant(
                      participantId = p1Id,
                      permission = ParticipantPermission.Confirmation,
                    )
                  ),
                  partySigningKeysWithThreshold = None,
                )
                .value,
              op = TopologyChangeOp.Replace,
              serial = PositiveInt.tryCreate(9),
            )(p1Key)
            partyToParticipant4 = makeSignedTx(
              mapping = PartyToParticipant
                .create(
                  partyId = party1,
                  threshold = PositiveInt.one,
                  participants = Seq(
                    HostingParticipant(
                      participantId = p1Id,
                      permission = ParticipantPermission.Observation,
                    )
                  ),
                  partySigningKeysWithThreshold = None,
                )
                .value,
              op = TopologyChangeOp.Remove,
              serial = PositiveInt.tryCreate(10),
            )(p1Key)
            _ <- store.update(
              SequencedTime(ts4),
              EffectiveTime(ts5),
              removals = Map(
                partyToParticipant4.mapping.uniqueKey -> (Some(
                  partyToParticipant4.serial
                ), Set.empty)
              ),
              additions = Seq(
                ValidatedTopologyTransaction(
                  transaction = partyToParticipant4transient1,
                  rejectionReason = None,
                  expireImmediately = true,
                ),
                ValidatedTopologyTransaction(
                  transaction = partyToParticipant4transient2,
                  rejectionReason = None,
                  expireImmediately = true,
                ),
                ValidatedTopologyTransaction(
                  transaction = partyToParticipant4transient3,
                  rejectionReason = None,
                  expireImmediately = true,
                ),
                ValidatedTopologyTransaction(
                  transaction = partyToParticipant4,
                  rejectionReason = None,
                ),
              ),
            )
            _ <- for {
              atTs4Result <- store.findEffectiveStateChanges(
                fromEffectiveInclusive = ts4,
                onlyAtEffective = true,
              )
              atTs5Result <- store.findEffectiveStateChanges(
                fromEffectiveInclusive = ts5,
                onlyAtEffective = true,
              )
              atTs6Result <- store.findEffectiveStateChanges(
                fromEffectiveInclusive = ts6,
                onlyAtEffective = true,
              )
              fromTs4Result <- store.findEffectiveStateChanges(
                fromEffectiveInclusive = ts4,
                onlyAtEffective = false,
              )
              fromTs5Result <- store.findEffectiveStateChanges(
                fromEffectiveInclusive = ts5,
                onlyAtEffective = false,
              )
              fromTs6Result <- store.findEffectiveStateChanges(
                fromEffectiveInclusive = ts6,
                onlyAtEffective = false,
              )
            } yield {
              assertResult(atTs4Result, Seq(resultTs4))
              assertResult(atTs5Result, Seq.empty)
              assertResult(atTs6Result, Seq.empty)
              assertResult(fromTs4Result, Seq(resultTs4))
              assertResult(fromTs5Result, Seq.empty)
              assertResult(fromTs6Result, Seq.empty)
              ()
            }

            // add mapping again
            partyToParticipant5 = makeSignedTx(
              mapping = PartyToParticipant
                .create(
                  partyId = party1,
                  threshold = PositiveInt.one,
                  participants = Seq(
                    HostingParticipant(
                      participantId = p3Id,
                      permission = ParticipantPermission.Submission,
                    )
                  ),
                  partySigningKeysWithThreshold = None,
                )
                .value,
              op = TopologyChangeOp.Replace,
              serial = PositiveInt.tryCreate(11),
            )(p1Key, p3Key)
            _ <- store.update(
              SequencedTime(ts5),
              EffectiveTime(ts6),
              removals = Map(
                partyToParticipant5.mapping.uniqueKey -> (Some(
                  partyToParticipant5.serial
                ), Set.empty)
              ),
              additions = Seq(
                ValidatedTopologyTransaction(
                  transaction = partyToParticipant5,
                  rejectionReason = None,
                )
              ),
            )
            // now testing all the results
            resultTs6 = EffectiveStateChange(
              effectiveTime = EffectiveTime(ts6),
              sequencedTime = SequencedTime(ts5),
              before = StoredTopologyTransactions[TopologyChangeOp.Replace, TopologyMapping](
                Seq.empty
              ),
              after = StoredTopologyTransactions[TopologyChangeOp.Replace, TopologyMapping](
                Seq(
                  StoredTopologyTransaction(
                    sequenced = SequencedTime(ts5),
                    validFrom = EffectiveTime(ts6),
                    validUntil = None,
                    transaction = partyToParticipant5,
                    rejectionReason = None,
                  )
                )
              ),
            )
            (testTimestamps, testExpectedAtResults) = List(
              ts1 -> None,
              ts2 -> Some(resultTs2),
              ts3 -> Some(resultTs3),
              ts4 -> Some(resultTs4),
              ts5 -> None,
              ts6 -> Some(resultTs6),
              ts7 -> None,
            ).unzip
            _ <- for {
              atResults <- MonadUtil.sequentialTraverse(testTimestamps)(
                store.findEffectiveStateChanges(
                  _,
                  onlyAtEffective = true,
                )
              )
              fromResults <- MonadUtil.sequentialTraverse(testTimestamps)(
                store.findEffectiveStateChanges(
                  _,
                  onlyAtEffective = false,
                )
              )
            } yield {
              testTimestamps.zip(testExpectedAtResults).zip(atResults).foreach {
                case ((ts, expected), actual) =>
                  withClue(s"at $ts") {
                    assertResult(actual, expected.toList)
                  }
              }
              testTimestamps
                .zip(testExpectedAtResults)
                .zip(fromResults)
                .reverse
                .foldLeft(Seq.empty[EffectiveStateChange]) {
                  case (accEffectiveChanges, ((ts, expected), actual)) =>
                    withClue(s"from $ts") {
                      val acc = accEffectiveChanges ++ expected.toList
                      assertResult(actual, acc)
                      acc
                    }
                }
                .toSet shouldBe testExpectedAtResults.flatten.toSet
              ()
            }
          } yield succeed
        }
      }

      "removals" should {

        "work by mapping and tx hash" in {
          val store = mk(synchronizer1_p1p2_physicalSynchronizerId, "caseRm1")

          for {
            _ <- update(store, ts1, add = Seq(nsd_p1, nsd_p2, otk_p1, otk_p2, otk_p2_proposal))
            _ <- update(
              store,
              ts2,
              add = Seq(nsd_p3),
              removals = Map(
                otk_p2.mapping.uniqueKey -> (Some(otk_p2.serial), Set(otk_p2.hash)),
                nsd_p2.mapping.uniqueKey -> (None, Set(nsd_p2.hash)),
              ),
            )
            _ <- update(
              store,
              ts3,
              add = Seq(),
              removals = Map(
                otk_p2.mapping.uniqueKey -> (None, Set(otk_p2.hash))
              ),
            )
            _ <- update(
              store,
              ts4,
              add = Seq(),
              removals = Map(
                otk_p2_proposal.mapping.uniqueKey -> (None, Set(otk_p2_proposal.hash))
              ),
            )
            snapshot1 <- inspect(store, TimeQuery.Snapshot(ts1.immediateSuccessor))
            snapshot2 <- inspect(store, TimeQuery.Snapshot(ts2.immediateSuccessor))
            snapshot2p <- inspect(
              store,
              TimeQuery.Snapshot(ts2.immediateSuccessor),
              proposals = true,
            )
            snapshot3p <- inspect(
              store,
              TimeQuery.Snapshot(ts3.immediateSuccessor),
              proposals = true,
            )
            snapshot4p <- inspect(
              store,
              TimeQuery.Snapshot(ts4.immediateSuccessor),
              proposals = true,
            )
          } yield {
            expectTransactions(snapshot1, Seq(nsd_p1, nsd_p2, otk_p1, otk_p2))
            expectTransactions(snapshot2, Seq(nsd_p1, otk_p1, nsd_p3))
            expectTransactions(snapshot2p, Seq(otk_p2_proposal))
            expectTransactions(snapshot3p, Seq(otk_p2_proposal))
            expectTransactions(snapshot4p, Seq())
          }

        }

      }

      "findEffectiveStateChangesAtTopologyInit" should {
        def streamed(
            store: TopologyStore[TopologyStoreId.SynchronizerStore],
            onboardingEffectiveTime: CantonTimestamp,
            fromExclusive: CantonTimestamp = CantonTimestamp.MinValue,
            filterTypes: Option[NonEmpty[Seq[TopologyMapping.Code]]] = None,
        ): FutureUnlessShutdown[Seq[StoredTopologyTransaction.GenericStoredTopologyTransaction]] =
          FutureUnlessShutdown.outcomeF(
            store
              .findEffectiveStateChangesAtTopologyInit(
                fromExclusive = EffectiveTime(fromExclusive),
                toInclusive = EffectiveTime(onboardingEffectiveTime),
                filterTypes,
              )
              .runWith(Sink.seq)
          )

        def hashes(txs: Seq[StoredTopologyTransaction.GenericStoredTopologyTransaction]) =
          txs.map(_.hash)

        "return nothing for an empty store" in {
          val store = mk(synchronizer1_p1p2_physicalSynchronizerId, "atInitEmpty")
          streamed(store, ts3).map(_ shouldBe empty)
        }

        "return the state effective at the onboarding time, honoring bounds and filters" in {
          val store = mk(synchronizer1_p1p2_physicalSynchronizerId, "atInitState")
          for {
            _ <- update(store, ts1, add = Seq(nsd_p1, otk_p1))
            // nsd_p3 and a proposal for otk_p2 are added
            _ <- update(store, ts2, add = Seq(nsd_p3, otk_p2_proposal))
            // p2 onboards at ts3: its namespace delegation and owner-to-key mapping are sequenced
            // together with the trust certificate. nsd_p3 is deactivated at exactly ts3.
            _ <- update(
              store,
              ts3,
              add = Seq(nsd_p2, otk_p2, dtc_p2_synchronizer1),
              removals = Map(nsd_p3.mapping.uniqueKey -> (None, Set(nsd_p3.hash))),
            )
            // nsd_p1 is deactivated only after the onboarding, so it is still part of the state at ts3
            _ <- update(
              store,
              ts4,
              add = Seq(),
              removals = Map(nsd_p1.mapping.uniqueKey -> (None, Set(nsd_p1.hash))),
            )

            content <- store.dumpStoreContent()
            atTs3 <- streamed(store, onboardingEffectiveTime = ts3)
            atTs2 <- streamed(store, onboardingEffectiveTime = ts2)
            atTs3FromTs1 <- streamed(store, onboardingEffectiveTime = ts3, fromExclusive = ts1)
            atTs3FromTs3 <- streamed(store, onboardingEffectiveTime = ts3, fromExclusive = ts3)
            atTs3OnlyOtk <- streamed(
              store,
              onboardingEffectiveTime = ts3,
              filterTypes = Some(NonEmpty(Seq, TopologyMapping.Code.OwnerToKeyMapping)),
            )
          } yield {
            // no proposals and no transactions deactivated at or before the onboarding time
            hashes(atTs3).toSet shouldBe
              Set(nsd_p1.hash, otk_p1.hash, nsd_p2.hash, otk_p2.hash, dtc_p2_synchronizer1.hash)
            // results are ordered by effective time
            atTs3.map(_.validFrom.value) shouldBe atTs3.map(_.validFrom.value).sorted

            // nsd_p3 is still active at ts2, and the p2 onboarding transactions are not yet effective
            hashes(atTs2).toSet shouldBe Set(nsd_p1.hash, otk_p1.hash, nsd_p3.hash)

            // fromExclusive excludes the transactions effective at that time
            hashes(atTs3FromTs1).toSet shouldBe
              Set(nsd_p2.hash, otk_p2.hash, dtc_p2_synchronizer1.hash)
            atTs3FromTs3 shouldBe empty

            hashes(atTs3OnlyOtk).toSet shouldBe Set(otk_p1.hash, otk_p2.hash)
          }
        }

        "return only replacements that are not rejected" in {
          val store = mk(synchronizer1_p1p2_physicalSynchronizerId, "atInitRejected")
          for {
            _ <- store.update(
              SequencedTime(ts1),
              EffectiveTime(ts1),
              removals = Map.empty,
              additions = Seq(
                ValidatedTopologyTransaction(nsd_p1, None),
                ValidatedTopologyTransaction(
                  nsd_p2,
                  Some(TopologyTransactionRejection.RequiredMapping.InvalidTopologyMapping("sad")),
                ),
              ),
            )
            result <- streamed(store, ts1)
          } yield hashes(result) shouldBe Seq(nsd_p1.hash)
        }

        "stream a large state in effective time order" in {
          val store = mk(synchronizer1_p1p2_physicalSynchronizerId, "atInitLarge")
          val from = CantonTimestamp.Epoch.plusSeconds(10)
          val to = CantonTimestamp.Epoch.plusSeconds(30)
          for {
            _ <- store.bulkInsert(largeTestSnapshot)
            result <- streamed(store, onboardingEffectiveTime = to, fromExclusive = from)
          } yield {
            val expected = largeTestSnapshot.result
              .filter(tx => tx.validFrom.value > from && tx.validFrom.value <= to)
            expected should not be empty
            hashes(result) shouldBe expected.map(_.hash)
          }
        }
      }

      "findStoredByHashes" should {
        "return no records for an empty set of hashes" in {
          val store = mk(synchronizer1_p1p2_physicalSynchronizerId, "findStoredByHashes_empty")
          store.findStoredByHashes(CantonTimestamp.MaxValue, Set.empty).map(_ shouldBe empty)
        }

        "match single lookups across batches, rejection filters, and exclusive timestamps" in {
          val store = mk(synchronizer1_p1p2_physicalSynchronizerId, "findStoredByHashes_mixed")
          val ts1 = CantonTimestamp.Epoch
          val ts2 = ts1.plusSeconds(10)
          val rejected = TopologyTransactionRejection.Authorization.NotAuthorizedByNamespaceKey
          val transactions = Seq(nsd_p1, nsd_p2, otk_p1, otk_p2)
          val hashes = transactions.map(_.hash).toSet

          for {
            _ <- store.update(
              SequencedTime(ts1),
              EffectiveTime(ts1),
              removals = Map.empty,
              additions = Seq(
                ValidatedTopologyTransaction(nsd_p1),
                ValidatedTopologyTransaction(nsd_p2, Some(rejected)),
                ValidatedTopologyTransaction(otk_p1),
              ),
            )
            _ <- store.update(
              SequencedTime(ts2),
              EffectiveTime(ts2),
              removals = Map.empty,
              additions = Seq(ValidatedTopologyTransaction(nsd_p1, Some(rejected))),
            )
            _ <- MonadUtil.sequentialTraverse_(
              Seq(ts1, ts1.immediateSuccessor, ts2, ts2.immediateSuccessor)
            ) { asOf =>
              MonadUtil.sequentialTraverse_(Seq(false, true)) { includeRejected =>
                for {
                  batch <- store.findStoredByHashes(asOf, hashes, includeRejected)
                  singles <- MonadUtil.sequentialTraverse(transactions) { tx =>
                    store.findStored(asOf, tx, includeRejected).map(_.map(tx.hash -> _))
                  }
                } yield {
                  batch shouldBe singles.flatten.toMap
                }
              }
            }
            latest <- store.findStoredByHashes(
              CantonTimestamp.MaxValue,
              hashes,
              includeRejected = true,
            )
          } yield {
            latest.keySet shouldBe Set(nsd_p1.hash, nsd_p2.hash, otk_p1.hash)
            latest(nsd_p1.hash).validFrom shouldBe EffectiveTime(ts2)
            latest(nsd_p1.hash).rejectionReason shouldBe Some(rejected.asString300)
          }
        }
      }

      "filterProvidesAdditionalSignatures" should {

        val ts1 = CantonTimestamp.Epoch
        val ts2 = ts1.plusSeconds(10)

        "return an empty sequence when given an empty batch (fast-path)" in {
          val store = mk(synchronizer1_p1p2_physicalSynchronizerId, "filterSigs_empty")

          for {
            filteredBatch <- store.filterProvidesAdditionalSignatures(Seq.empty)
          } yield {
            filteredBatch shouldBe empty
          }
        }

        "include a brand new proposal that does not exist in the store" in {
          val store = mk(synchronizer1_p1p2_physicalSynchronizerId, "filterSigs_new")
          val key = factory.SigningKeys.key1
          val mapping = OwnerToKeyMapping.tryCreate(p1Id, NonEmpty(Seq, key))
          val brandNewProposal = makeSignedTx(mapping, isProposal = true)(p1Key, key)

          for {
            filteredBatch <- store.filterProvidesAdditionalSignatures(Seq(brandNewProposal))
          } yield {
            filteredBatch should contain only brandNewProposal
          }
        }

        "include a proposal that adds a new signature to an existing proposal" in {
          val store = mk(synchronizer1_p1p2_physicalSynchronizerId, "filterSigs_extraSig")
          val keyA = factory.SigningKeys.key1
          val mapping = OwnerToKeyMapping.tryCreate(p1Id, NonEmpty(Seq, keyA))

          val baseProposal = makeSignedTx(mapping, isProposal = true)(p1Key, keyA)
          val proposalWithExtraSig = makeSignedTx(mapping, isProposal = true)(p1Key, p2Key)

          for {
            _ <- store.update(
              SequencedTime(ts1),
              EffectiveTime(ts1),
              removals = Map.empty,
              additions = Seq(ValidatedTopologyTransaction(baseProposal)),
            )
            filteredBatch <- store.filterProvidesAdditionalSignatures(Seq(proposalWithExtraSig))
          } yield {
            filteredBatch should contain only proposalWithExtraSig
          }
        }

        "drop a proposal that provides duplicate signatures" in {
          val store = mk(synchronizer1_p1p2_physicalSynchronizerId, "filterSigs_duplicate")
          val keyA = factory.SigningKeys.key1
          val mapping = OwnerToKeyMapping.tryCreate(p1Id, NonEmpty(Seq, keyA))

          val baseProposal = makeSignedTx(mapping, isProposal = true)(p1Key, keyA)
          val duplicateProposal = baseProposal.copy()

          for {
            _ <- store.update(
              SequencedTime(ts1),
              EffectiveTime(ts1),
              removals = Map.empty,
              additions = Seq(ValidatedTopologyTransaction(baseProposal)),
            )
            filteredBatch <- store.filterProvidesAdditionalSignatures(Seq(duplicateProposal))
          } yield {
            filteredBatch shouldBe empty
          }
        }

        "drop a proposal if the store already has a superset of its signatures" in {
          val store = mk(synchronizer1_p1p2_physicalSynchronizerId, "filterSigs_subset")
          val keyA = factory.SigningKeys.key1
          val mapping = OwnerToKeyMapping.tryCreate(p1Id, NonEmpty(Seq, keyA))

          val fullySignedProposal = makeSignedTx(mapping, isProposal = true)(p1Key, p2Key)
          val incomingSubsetProposal =
            makeSignedTx(mapping, isProposal = true)(p1Key) // Missing p2Key

          for {
            _ <- store.update(
              SequencedTime(ts1),
              EffectiveTime(ts1),
              removals = Map.empty,
              additions = Seq(ValidatedTopologyTransaction(fullySignedProposal)),
            )
            filteredBatch <- store.filterProvidesAdditionalSignatures(Seq(incomingSubsetProposal))
          } yield {
            filteredBatch shouldBe empty
          }
        }

        "drop a proposal if the transaction is already fully authorized in the store" in {
          val store = mk(synchronizer1_p1p2_physicalSynchronizerId, "filterSigs_authorized")
          val keyA = factory.SigningKeys.key1
          val mapping = OwnerToKeyMapping.tryCreate(p1Id, NonEmpty(Seq, keyA))

          val authorizedTx = makeSignedTx(mapping, isProposal = false)(p1Key)
          val incomingForAuthorized = makeSignedTx(mapping, isProposal = true)(p1Key, p2Key)

          for {
            _ <- store.update(
              SequencedTime(ts1),
              EffectiveTime(ts1),
              removals = Map.empty,
              additions = Seq(ValidatedTopologyTransaction(authorizedTx)),
            )
            filteredBatch <- store.filterProvidesAdditionalSignatures(Seq(incomingForAuthorized))
          } yield {
            filteredBatch shouldBe empty
          }
        }

        "drop a proposal if its store counterpart is already expired" in {
          val store = mk(synchronizer1_p1p2_physicalSynchronizerId, "filterSigs_expired")
          val keyA = factory.SigningKeys.key1
          val mapping = OwnerToKeyMapping.tryCreate(p1Id, NonEmpty(Seq, keyA))

          val expiredProposal = makeSignedTx(mapping, isProposal = true)(p1Key)
          val incomingForExpired = makeSignedTx(mapping, isProposal = true)(p1Key, p2Key)

          for {
            // Add the proposal
            _ <- store.update(
              SequencedTime(ts1),
              EffectiveTime(ts1),
              removals = Map.empty,
              additions = Seq(ValidatedTopologyTransaction(expiredProposal)),
            )
            // Expire it - NOTE: we use mapping.uniqueKey here, not mapping.uniqueKey.hash!
            _ <- store.update(
              SequencedTime(ts2),
              EffectiveTime(ts2),
              removals = Map(mapping.uniqueKey -> (None, Set(expiredProposal.hash))),
              additions = Seq.empty,
            )
            filteredBatch <- store.filterProvidesAdditionalSignatures(Seq(incomingForExpired))
          } yield {
            filteredBatch shouldBe empty
          }
        }

        "include a proposal if the previous attempt in the store was rejected" in {
          val store = mk(synchronizer1_p1p2_physicalSynchronizerId, "filterSigs_rejected")
          val keyA = factory.SigningKeys.key1
          val mapping = OwnerToKeyMapping.tryCreate(p1Id, NonEmpty(Seq, keyA))

          val rejectedProposal = makeSignedTx(mapping, isProposal = true)(p1Key)
          val incomingForRejected = makeSignedTx(mapping, isProposal = true)(p1Key, p2Key)

          for {
            _ <- store.update(
              SequencedTime(ts1),
              EffectiveTime(ts1),
              removals = Map.empty,
              additions = Seq(
                ValidatedTopologyTransaction(
                  rejectedProposal,
                  rejectionReason = Some(
                    TopologyTransactionRejection.RequiredMapping.InvalidTopologyMapping(
                      "Insufficient signatures"
                    )
                  ),
                )
              ),
            )
            filteredBatch <- store.filterProvidesAdditionalSignatures(Seq(incomingForRejected))
          } yield {
            // The DB ignores rejected rows, so the filter treats it as a brand new proposal
            filteredBatch should contain only incomingForRejected
          }
        }

        "correctly process a batch of multiple mixed transactions in a single invocation" in {
          val store = mk(synchronizer1_p1p2_physicalSynchronizerId, "filterSigs_mixedBatch")

          val keyA = factory.SigningKeys.key1
          val keyB = factory.SigningKeys.key2
          val keyC = factory.SigningKeys.key3
          val keyD = factory.SigningKeys.key4

          // Transaction to be augmented (needs extra sig)
          val mappingAugment = OwnerToKeyMapping.tryCreate(p1Id, NonEmpty(Seq, keyA))
          val baseForAugment = makeSignedTx(mappingAugment, isProposal = true)(p1Key)
          val incomingAugment = makeSignedTx(mappingAugment, isProposal = true)(p1Key, p2Key)

          // Transaction that is a duplicate (should be dropped)
          val mappingDuplicate = OwnerToKeyMapping.tryCreate(p2Id, NonEmpty(Seq, keyB))
          val baseDuplicate = makeSignedTx(mappingDuplicate, isProposal = true)(p2Key)
          val incomingDuplicate = baseDuplicate.copy()

          // Transaction that is already authorized (should be dropped)
          val mappingAuthorized = OwnerToKeyMapping.tryCreate(p1Id, NonEmpty(Seq, keyC))
          val baseAuthorized = makeSignedTx(mappingAuthorized, isProposal = false)(p1Key)
          val incomingForAuthorized =
            makeSignedTx(mappingAuthorized, isProposal = true)(p1Key, p2Key)

          // Brand-new transaction (should be kept)
          val mappingNew = OwnerToKeyMapping.tryCreate(p2Id, NonEmpty(Seq, keyD))
          val incomingNew = makeSignedTx(mappingNew, isProposal = true)(p2Key)

          for {
            // Seed the database with the baseline states
            _ <- store.update(
              SequencedTime(ts1),
              EffectiveTime(ts1),
              removals = Map.empty,
              additions = Seq(
                ValidatedTopologyTransaction(baseForAugment),
                ValidatedTopologyTransaction(baseDuplicate),
                ValidatedTopologyTransaction(baseAuthorized),
              ),
            )

            // Pass all incoming transactions as a single batch
            filteredBatch <- store.filterProvidesAdditionalSignatures(
              Seq(
                incomingAugment,
                incomingDuplicate,
                incomingForAuthorized,
                incomingNew,
              )
            )
          } yield {
            // Assert that the batch was correctly filtered
            filteredBatch should contain theSameElementsAs Seq(
              incomingAugment,
              incomingNew,
            )
          }
        }
      }

    }

    "detect topology inconsistencies" in {
      def makeSss(
          synchronizerId: SynchronizerId,
          isProposal: Boolean = false,
          serial: PositiveInt = PositiveInt.one,
      ) = makeSignedTx(
        mapping = SequencerSynchronizerState
          .create(
            synchronizerId = synchronizerId,
            threshold = PositiveInt.one,
            active = Seq(seq1Id),
            observers = Seq(seq2Id),
          )
          .value,
        op = TopologyChangeOp.Replace,
        serial = serial,
        isProposal = isProposal,
      )(dnd_p1p2_keys*)

      def lsid(i: Int) = SynchronizerId.tryFromString(s"$i::synchronizer-id")
      def psid(i: Int) = PhysicalSynchronizerId(
        lsid(i),
        serial = NonNegativeInt.zero,
        protocolVersion = testedProtocolVersion,
      )
      val store1 = mk(psid(1), "id mismatch with LSU announcement")
      val store2 = mk(psid(2), "concurrently effective transactions with the same unique key")
      val store3 = mk(psid(3), "multiple effective proposals for the same transaction hash")
      val store4 = mk(psid(4), "multiple effective proposals with different serials")
      val store5 = mk(
        psid(5),
        "effective proposals with serial less than or equal to the highest fully authorized transaction",
      )

      val lsuPsid1 = OpaquePhysicalSynchronizerId(
        store1.storeId.psid.logical,
        serial = NonNegativeInt.one, // default PSId and static parameters include serial=0
        protocolVersionNumber = testedProtocolVersion.v,
      )
      for {
        _ <- store1.update(
          SequencedTime(ts1),
          EffectiveTime(ts1),
          removals = Map.empty,
          additions = Seq(
            ValidatedTopologyTransaction(
              makeSss(lsuPsid1.logical)
            ), // required to pass the other checks
            ValidatedTopologyTransaction(
              makeSignedTx(
                mapping = LsuAnnouncement(
                  successorSynchronizerId = lsuPsid1,
                  upgradeTime = ts1,
                ),
                op = TopologyChangeOp.Replace,
                serial = PositiveInt.one,
              )(dnd_p1p2_keys*)
            ),
          ),
        )
        result1 <- store1
          .checkConsistency(
            synchronizerParameters = defaultStaticSynchronizerParameters,
            ignoreLsuPsidCheck = false,
          )
          .value
        fullyAuthorizedTx2 = StoredTopologyTransaction(
          sequenced = SequencedTime(ts1),
          validFrom = EffectiveTime(ts1),
          validUntil = None,
          transaction = makeSss(store2.storeId.psid.logical),
          rejectionReason = None,
        )
        offendingMultipleFullyAuthorizedTxs2 = Seq(fullyAuthorizedTx2, fullyAuthorizedTx2)
        _ <- store2.bulkInsert(
          StoredTopologyTransactions[TopologyChangeOp, TopologyMapping](
            offendingMultipleFullyAuthorizedTxs2
          )
        )
        result2 <- store2
          .checkConsistency(
            synchronizerParameters = defaultStaticSynchronizerParameters,
            ignoreLsuPsidCheck = false,
          )
          .value
        fullyAuthorizedTx3 = StoredTopologyTransaction(
          sequenced = SequencedTime(ts1),
          validFrom = EffectiveTime(ts1),
          validUntil = None,
          transaction = makeSss(store3.storeId.psid.logical),
          rejectionReason = None,
        )
        proposalTx3 = StoredTopologyTransaction(
          sequenced = SequencedTime(ts1),
          validFrom = EffectiveTime(ts1),
          validUntil = None,
          transaction = makeSss(
            store3.storeId.psid.logical,
            isProposal = true,
            serial = PositiveInt.tryCreate(2),
          ),
          rejectionReason = None,
        )
        offendingMultipleEffectiveProposals5 = Seq(proposalTx3, proposalTx3)
        _ <- store3.bulkInsert(
          StoredTopologyTransactions[TopologyChangeOp, TopologyMapping](
            Seq(fullyAuthorizedTx3) ++ offendingMultipleEffectiveProposals5
          )
        )
        result3 <- store3
          .checkConsistency(
            synchronizerParameters = defaultStaticSynchronizerParameters,
            ignoreLsuPsidCheck = false,
          )
          .value
        fullyAuthorizedTx4 = StoredTopologyTransaction(
          sequenced = SequencedTime(ts1),
          validFrom = EffectiveTime(ts1),
          validUntil = None,
          transaction = makeSss(store4.storeId.psid.logical),
          rejectionReason = None,
        )
        proposalTx4a = StoredTopologyTransaction(
          sequenced = SequencedTime(ts1),
          validFrom = EffectiveTime(ts1),
          validUntil = None,
          transaction = makeSss(
            store4.storeId.psid.logical,
            isProposal = true,
            serial = PositiveInt.tryCreate(2),
          ),
          rejectionReason = None,
        )
        proposalTx4b = StoredTopologyTransaction(
          sequenced = SequencedTime(ts1),
          validFrom = EffectiveTime(ts1),
          validUntil = None,
          transaction = makeSss(
            store4.storeId.psid.logical,
            isProposal = true,
            serial = PositiveInt.tryCreate(3),
          ),
          rejectionReason = None,
        )
        offendingMultipleEffectiveProposalsWithDifferentSerials6 = Seq(proposalTx4a, proposalTx4b)
        _ <- store4.bulkInsert(
          StoredTopologyTransactions[TopologyChangeOp, TopologyMapping](
            Seq(fullyAuthorizedTx4) ++ offendingMultipleEffectiveProposalsWithDifferentSerials6
          )
        )
        result4 <- store4
          .checkConsistency(
            synchronizerParameters = defaultStaticSynchronizerParameters,
            ignoreLsuPsidCheck = false,
          )
          .value
        fullyAuthorizedTx5 = StoredTopologyTransaction(
          sequenced = SequencedTime(ts1),
          validFrom = EffectiveTime(ts1),
          validUntil = None,
          transaction = makeSss(store5.storeId.psid.logical),
          rejectionReason = None,
        )
        offendingEffectiveProposalWithSerialLessThanOrEqualToHighestFullyAuthorizedTx7 = Seq(
          StoredTopologyTransaction(
            sequenced = SequencedTime(ts1),
            validFrom = EffectiveTime(ts1),
            validUntil = None,
            transaction = makeSss(
              store5.storeId.psid.logical,
              isProposal = true,
              serial = PositiveInt.tryCreate(1),
            ),
            rejectionReason = None,
          )
        )
        _ <- store5.bulkInsert(
          StoredTopologyTransactions[TopologyChangeOp, TopologyMapping](
            Seq(
              fullyAuthorizedTx5
            ) ++ offendingEffectiveProposalWithSerialLessThanOrEqualToHighestFullyAuthorizedTx7
          )
        )
        result5 <- store5
          .checkConsistency(
            synchronizerParameters = defaultStaticSynchronizerParameters,
            ignoreLsuPsidCheck = false,
          )
          .value
      } yield {
        result1 shouldBe Left(
          TopologyManagerError.InconsistentTopologySnapshot.UnexpectedPhysicalSynchronizerId(
            fromParameters = store1.storeId.psid,
            fromAnnouncement = lsuPsid1,
          )
        )
        result2 shouldBe Left(
          TopologyManagerError.InconsistentTopologySnapshot.MultipleEffectiveMappingsPerUniqueKey(
            Seq(
              "concurrently effective transactions with the same unique key" -> offendingMultipleFullyAuthorizedTxs2
            )
          )
        )
        result3 shouldBe Left(
          TopologyManagerError.InconsistentTopologySnapshot.MultipleEffectiveMappingsPerUniqueKey(
            Seq(
              "multiple effective proposals for the same transaction hash" -> offendingMultipleEffectiveProposals5
            )
          )
        )
        result4 shouldBe Left(
          TopologyManagerError.InconsistentTopologySnapshot.MultipleEffectiveMappingsPerUniqueKey(
            Seq(
              "multiple effective proposals with different serials" -> offendingMultipleEffectiveProposalsWithDifferentSerials6
            )
          )
        )
        result5 shouldBe Left(
          TopologyManagerError.InconsistentTopologySnapshot.MultipleEffectiveMappingsPerUniqueKey(
            Seq(
              "effective proposals with serial less than or equal to the highest fully authorized transaction" -> offendingEffectiveProposalWithSerialLessThanOrEqualToHighestFullyAuthorizedTx7
            )
          )
        )
      }
    }

    "require an LSU announcement when requested" in {
      val store = mk(synchronizer1_p1p2_physicalSynchronizerId, "missing LSU announcement")
      val announcement = LsuAnnouncement(
        successorSynchronizerId = synchronizer1_p1p2_physicalSynchronizerId.opaque,
        upgradeTime = ts2,
      )
      val proposal = makeSignedTx(announcement, isProposal = true)(dnd_p1p2_keys*)
      val authorized = makeSignedTx(announcement)(dnd_p1p2_keys*)
      val cancellation =
        makeSignedTx(announcement, op = TopologyChangeOp.Remove, serial = PositiveInt.two)(
          dnd_p1p2_keys*
        )
      val replacementSuccessor = store.storeId.psid.incrementSerial.value
      val replacement = makeSignedTx(
        LsuAnnouncement(replacementSuccessor.opaque, upgradeTime = ts4),
        serial = PositiveInt.three,
      )(dnd_p1p2_keys*)
      for {
        // An empty store passes optional consistency checks, but not the announcement requirement.
        optionalResult <- store
          .checkConsistency(
            synchronizerParameters = defaultStaticSynchronizerParameters,
            ignoreLsuPsidCheck = false,
          )
          .value
        requiredResult <- store.requireLsuAnnouncement(store.storeId.psid).value
        // A proposal does not count as a fully authorized announcement.
        _ <- store.update(
          SequencedTime(ts1),
          EffectiveTime(ts1),
          removals = Map.empty,
          additions = Seq(ValidatedTopologyTransaction(proposal)),
        )
        proposalResult <- store.requireLsuAnnouncement(store.storeId.psid).value
        // A fully authorized announcement satisfies the requirement only for its named successor.
        _ <- store.update(
          SequencedTime(ts2),
          EffectiveTime(ts2),
          removals = Map.empty,
          additions = Seq(ValidatedTopologyTransaction(authorized)),
        )
        authorizedResult <- store.requireLsuAnnouncement(store.storeId.psid).value
        otherSuccessorResult <- store
          .requireLsuAnnouncement(store.storeId.psid.incrementSerial.value)
          .value
        // Cancellation invalidates the announcement even though its positive transaction is retained.
        _ <- store.update(
          SequencedTime(ts3),
          EffectiveTime(ts3),
          removals = Map(announcement.uniqueKey -> (Some(PositiveInt.two), Set.empty)),
          additions = Seq(ValidatedTopologyTransaction(cancellation)),
        )
        cancelledResult <- store.requireLsuAnnouncement(store.storeId.psid).value
        // Re-announcing for another successor must not make the cancelled successor valid again.
        _ <- store.update(
          SequencedTime(ts4),
          EffectiveTime(ts4),
          removals = Map(announcement.uniqueKey -> (Some(PositiveInt.three), Set.empty)),
          additions = Seq(ValidatedTopologyTransaction(replacement)),
        )
        replacedResult <- store.requireLsuAnnouncement(store.storeId.psid).value
        replacementResult <- store.requireLsuAnnouncement(replacementSuccessor).value
      } yield {
        optionalResult shouldBe Right(())
        requiredResult.left.value shouldBe a[
          TopologyManagerError.MissingTopologyMapping.MissingLsuAnnouncement
        ]
        proposalResult.left.value shouldBe a[
          TopologyManagerError.MissingTopologyMapping.MissingLsuAnnouncement
        ]
        authorizedResult shouldBe Right(())
        otherSuccessorResult.left.value shouldBe a[
          TopologyManagerError.MissingTopologyMapping.MissingLsuAnnouncement
        ]
        cancelledResult.left.value shouldBe a[
          TopologyManagerError.MissingTopologyMapping.MissingLsuAnnouncement
        ]
        replacedResult.left.value shouldBe a[
          TopologyManagerError.MissingTopologyMapping.MissingLsuAnnouncement
        ]
        replacementResult shouldBe Right(())
      }
    }
  }
}
