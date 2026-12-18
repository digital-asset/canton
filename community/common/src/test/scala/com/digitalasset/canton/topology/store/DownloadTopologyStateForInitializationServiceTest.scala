// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.topology.store

import cats.syntax.option.*
import com.digitalasset.canton.config.CantonRequireTypes.String300
import com.digitalasset.canton.crypto.topology.TopologyStateHash
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.topology.processing.{EffectiveTime, SequencedTime}
import com.digitalasset.canton.topology.store.StoredTopologyTransactions.GenericStoredTopologyTransactions
import com.digitalasset.canton.topology.store.TopologyStoreId.SynchronizerStore
import com.digitalasset.canton.topology.transaction.SignedTopologyTransaction.GenericSignedTopologyTransaction
import com.digitalasset.canton.topology.{Member, PhysicalSynchronizerId}
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.canton.{
  FailOnShutdown,
  HasActorSystem,
  HasExecutionContext,
  ProtocolVersionChecksAsyncWordSpec,
}
import org.apache.pekko.NotUsed
import org.apache.pekko.stream.scaladsl.{Sink, Source}
import org.scalatest.wordspec.AsyncWordSpec

trait DownloadTopologyStateForInitializationServiceTest
    extends AsyncWordSpec
    with TopologyStoreTestBase
    with FailOnShutdown
    with HasActorSystem
    with HasExecutionContext
    with ProtocolVersionChecksAsyncWordSpec {

  protected def mkStore(
      synchronizerId: PhysicalSynchronizerId,
      testName: String,
  ): TopologyStore[SynchronizerStore]

  private val testData =
    new TopologyStoreTestData(testedProtocolVersion, loggerFactory)
  import testData.*

  val bootstrapTransactions = StoredTopologyTransactions(
    Seq[
      (CantonTimestamp, (GenericSignedTopologyTransaction, Option[CantonTimestamp]))
    ](
      ts4 -> (dnd_p1seq, None),
      ts5 -> (ptp_fred_p1, None),
      ts5 -> (dtc_p2_synchronizer1, None),
      ts6 -> (mds_med1_synchronizer1, None),
      ts8 -> (sds_seq1_synchronizer1, None),
    ).map { case (from, (tx, until)) =>
      StoredTopologyTransaction(
        SequencedTime(from),
        EffectiveTime(from),
        until.map(EffectiveTime(_)),
        tx,
        None,
      )
    }
  )

  val bootstrapTransactionsWithUpdates = StoredTopologyTransactions(
    Seq[
      (CantonTimestamp, (GenericSignedTopologyTransaction, Option[CantonTimestamp]))
    ](
      ts4 -> (dnd_p1seq, None),
      ts5 -> (ptp_fred_p1, None),
      ts5 -> (dtc_p2_synchronizer1, ts6.some),
      ts6 -> (dtc_p2_synchronizer1_update, None),
      ts6 -> (mds_med1_synchronizer1, ts7.some),
      ts7 -> (mds_med1_synchronizer1_update, None),
      ts8 -> (sds_seq1_synchronizer1, None),
    ).map { case (from, (tx, until)) =>
      StoredTopologyTransaction(
        SequencedTime(from),
        EffectiveTime(from),
        until.map(EffectiveTime(_)),
        tx,
        None,
      )
    }
  )

  // Same as above, but with a topology change delay of 2s, i.e., effective = sequenced + 2s.
  // The participant's trust certificate is sequenced at ts2 and effective at ts4. The mediator state
  // sequenced at ts3 (before the participant's effective time) is superseded by an update sequenced
  // at ts5, which is effective at ts7. So the snapshot for the participant, which includes everything
  // sequenced up to ts4, has max effective time ts5 > ts4 and contains the mediator state with
  // validUntil = None.
  private val topologyChangeDelay = java.time.Duration.ofSeconds(2)
  private val bootstrapTransactionsWithMediatorUpdate = StoredTopologyTransactions(
    Seq[
      (CantonTimestamp, (GenericSignedTopologyTransaction, Option[CantonTimestamp]))
    ](
      ts1 -> (dnd_p1seq, None),
      ts2 -> (ptp_fred_p1, None),
      ts2 -> (dtc_p2_synchronizer1, None),
      ts3 -> (mds_med1_synchronizer1, ts7.some),
      ts5 -> (mds_med1_synchronizer1_update, None),
    ).map { case (sequenced, (tx, until)) =>
      StoredTopologyTransaction(
        SequencedTime(sequenced),
        EffectiveTime(sequenced.add(topologyChangeDelay)),
        until.map(EffectiveTime(_)),
        tx,
        None,
      )
    }
  )

  private def initializeStore(
      storedTransactions: GenericStoredTopologyTransactions
  ): FutureUnlessShutdown[TopologyStore[SynchronizerStore]] = {
    val store = mkStore(synchronizer1_p1p2_physicalSynchronizerId, "download")
    val groupedBySequencedTime =
      storedTransactions.result.groupBy(tx => (tx.sequenced, tx.validFrom)).toSeq.sortBy {
        case (sequenced, _) => sequenced
      }
    import com.digitalasset.canton.util.MonadUtil.syntax.*
    groupedBySequencedTime
      .sequentialTraverse_ { case ((sequencedTime, effectiveTime), transactions) =>
        store.update(
          sequencedTime,
          effective = EffectiveTime(effectiveTime.value),
          removals = transactions.groupBy(_.mapping.uniqueKey).map { case (k, txs) =>
            (k, (txs.map(_.serial).maxOption, Set.empty))
          },
          additions = transactions.map(stored => ValidatedTopologyTransaction(stored.transaction)),
        )
      }
      .map(_ => store)
  }

  private def toFuture[A](source: Source[A, NotUsed]): FutureUnlessShutdown[Seq[A]] =
    FutureUnlessShutdown.outcomeF(source.runWith(Sink.seq[A]))

  "DownloadTopologyStateForInitializationService" should {
    "return a valid topology state" when {
      "there's only one SynchronizerTrustCertificate" in {
        for {
          store <- initializeStore(bootstrapTransactions)
          service = new StoreBasedTopologyStateForInitializationService(
            store,
            sequencingTimeLowerBoundExclusive = None,
            loggerFactory,
          )
          result <- toFuture(service.initialSnapshot(dtc_p2_synchronizer1.mapping.participantId))
        } yield {
          // all transactions should be valid and not expired
          result.foreach(_.validUntil shouldBe empty)
          result.map(_.transaction) shouldBe Seq(dnd_p1seq, ptp_fred_p1, dtc_p2_synchronizer1)
        }
      }
      "the first SynchronizerTrustCertificate is superseded by another one" in {
        for {
          store <- initializeStore(bootstrapTransactionsWithUpdates)
          service = new StoreBasedTopologyStateForInitializationService(
            store,
            sequencingTimeLowerBoundExclusive = None,
            loggerFactory,
          )
          result <- toFuture(service.initialSnapshot(dtc_p2_synchronizer1.mapping.participantId))
        } yield {
          // all transactions should be valid and not expired
          result.foreach(_.validUntil shouldBe empty)
          result.map(_.transaction) shouldBe Seq(dnd_p1seq, ptp_fred_p1, dtc_p2_synchronizer1)
          result.last.validUntil shouldBe None
        }
      }

      "the sequencer was started with a configured minimum sequencing time" in {
        for {
          store <- initializeStore(bootstrapTransactionsWithUpdates)
          service = new StoreBasedTopologyStateForInitializationService(
            store,
            sequencingTimeLowerBoundExclusive = Some(ts6),
            loggerFactory,
          )
          result <- toFuture(service.initialSnapshot(dtc_p2_synchronizer1.mapping.participantId))
        } yield {
          // all transactions should have a validUntil <= ts6
          forAll(result)(_.validUntil.map(_.value) should be <= Option(ts6))
          result shouldBe bootstrapTransactionsWithUpdates
            .filter(_.validFrom.value <= ts6)
            .asSnapshotAtMaxEffectiveTime
            .result
        }
      }

      "there's only one MediatorSynchronizerState" in {
        for {
          store <- initializeStore(bootstrapTransactions)
          service = new StoreBasedTopologyStateForInitializationService(
            store,
            sequencingTimeLowerBoundExclusive = None,
            loggerFactory,
          )
          result <- toFuture(service.initialSnapshot(med1Id))
        } yield {
          // all transactions should be valid and not expired
          result.foreach(_.validUntil shouldBe empty)
          result.map(_.transaction) shouldBe Seq(
            dnd_p1seq,
            ptp_fred_p1,
            dtc_p2_synchronizer1,
            mds_med1_synchronizer1,
          )
        }
      }

      "the first MediatorSynchronizerState is superseded by another one" in {
        for {
          store <- initializeStore(bootstrapTransactionsWithUpdates)
          service = new StoreBasedTopologyStateForInitializationService(
            store,
            sequencingTimeLowerBoundExclusive = None,
            loggerFactory,
          )
          result <- toFuture(service.initialSnapshot(med1Id))
        } yield {
          // all transactions should be valid and not validUntil capped at ts6
          result.foreach(_.validUntil.foreach(_.value should be <= ts6))
          result.map(_.transaction) shouldBe Seq(
            dnd_p1seq,
            ptp_fred_p1,
            dtc_p2_synchronizer1,
            dtc_p2_synchronizer1_update,
            mds_med1_synchronizer1,
          )
          result.last.validUntil shouldBe None
        }
      }
    }
    "provide the snapshot with all rejected transactions and all proposals" in {
      val snapshot = StoredTopologyTransactions(
        Seq[
          (
              CantonTimestamp,
              (GenericSignedTopologyTransaction, Option[CantonTimestamp], Option[String300]),
          )
        ](
          ts4 -> (dnd_p1seq, None, None),
          // expiring the proposal at ts6. the snapshot itself is inconsistent, but that's not what we're testing here
          ts4 -> (otk_p2_proposal, ts6.some, None),
          // expiring the transaction immediately
          ts5 -> (ptp_fred_p1, ts5.some, Some(String300.tryCreate("rejection"))),
          ts5 -> (dtc_p2_synchronizer1, ts6.some, None),
          ts6 -> (dtc_p2_synchronizer1_update, None, None),
        ).map { case (from, (tx, until, rejection)) =>
          StoredTopologyTransaction(
            SequencedTime(from),
            EffectiveTime(from),
            until.map(EffectiveTime(_)),
            tx,
            rejection,
          )
        }
      )
      for {
        store <- initializeStore(snapshot)
        service = new StoreBasedTopologyStateForInitializationService(
          store,
          sequencingTimeLowerBoundExclusive = None,
          loggerFactory,
        )
        result <- toFuture(service.initialSnapshot(p2Id))
      } yield {
        // all transactions should be valid and not expired
        result.foreach(_.validUntil.foreach(_.value should be < ts6))
        result
          .map(_.transaction) shouldBe Seq(
          dnd_p1seq,
          otk_p2_proposal,
          ptp_fred_p1,
          dtc_p2_synchronizer1,
        )
        succeed
      }
    }

    "compute hashes consistent with the downloaded snapshot" when {
      def check(
          name: String,
          txs: GenericStoredTopologyTransactions,
          member: Member,
      ) =
        name in {
          for {
            store <- initializeStore(txs)
            service = new StoreBasedTopologyStateForInitializationService(
              store,
              sequencingTimeLowerBoundExclusive = None,
              loggerFactory,
            )
            snapshot <- toFuture(service.initialSnapshot(member))
            hash <- service.initialSnapshotHash(member)
          } yield {
            val expected =
              if (testedProtocolVersion > ProtocolVersion.v38)
                snapshot
                  .foldLeft(TopologyStateHash.build())(_.addTransaction(_, testedProtocolVersion))
                  .finish()
              else
                snapshot.foldLeft(TopologyStateHash.build())((b, tx) => b.addHash(tx.hash)).finish()
            hash shouldBe expected
          }
        }

      check("a single trust certificate", bootstrapTransactions, p2Id)
      check("a superseded trust certificate", bootstrapTransactionsWithUpdates, p2Id)
      check("a mediator onboarding", bootstrapTransactionsWithUpdates, med1Id)
      check(
        "a mediator state superseded by a change that becomes effective after the onboarding",
        bootstrapTransactionsWithMediatorUpdate,
        p2Id,
      )
    }

    "compute an extended hash that covers more than the transaction hashes" onlyRunWhen (testedProtocolVersion > ProtocolVersion.v38) in {
      for {
        store <- initializeStore(bootstrapTransactionsWithUpdates)
        service = new StoreBasedTopologyStateForInitializationService(
          store,
          sequencingTimeLowerBoundExclusive = None,
          loggerFactory,
        )
        snapshot <- toFuture(service.initialSnapshot(p2Id))
        extended <- service.initialSnapshotHash(p2Id)
      } yield {
        val hashOnly =
          snapshot.foldLeft(TopologyStateHash.build())((b, tx) => b.addHash(tx.hash)).finish()
        extended should not be hashOnly
        // changing the validUntil of a transaction changes the extended hash
        val tampered = snapshot
          .map(tx => tx.copy(validUntil = Some(EffectiveTime(ts8))))
          .foldLeft(TopologyStateHash.build())(_.addTransaction(_, testedProtocolVersion))
          .finish()
        tampered should not be extended
      }
    }

    // TODO(#13371) explore all edge cases that the logic for determining a topology snapshot for initialization has to deal with

  }
}
