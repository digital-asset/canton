// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.topology.store.memory

import cats.data.EitherT
import cats.syntax.apply.*
import cats.syntax.eq.*
import cats.syntax.foldable.*
import cats.syntax.functorFilter.*
import com.digitalasset.canton.config.CantonRequireTypes.{String185, String300}
import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.crypto.Hash
import com.digitalasset.canton.crypto.topology.TopologyStateHash
import com.digitalasset.canton.data.{CantonTimestamp, SynchronizerPredecessor}
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.{ErrorLoggingContext, NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.protocol.StaticSynchronizerParameters
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.processing.{EffectiveTime, SequencedTime}
import com.digitalasset.canton.topology.store.*
import com.digitalasset.canton.topology.store.StoredTopologyTransaction.{
  GenericStoredTopologyTransaction,
  PositiveStoredTopologyTransaction,
}
import com.digitalasset.canton.topology.store.StoredTopologyTransactions.{
  GenericStoredTopologyTransactions,
  NegativeStoredTopologyTransactions,
  PositiveStoredTopologyTransactions,
}
import com.digitalasset.canton.topology.store.TopologyStore.{
  EffectiveStateChange,
  StateKeyFetch,
  TopologyStoreDeactivations,
}
import com.digitalasset.canton.topology.store.TopologyStoreId.SynchronizerStore
import com.digitalasset.canton.topology.store.ValidatedTopologyTransaction.GenericValidatedTopologyTransaction
import com.digitalasset.canton.topology.transaction.*
import com.digitalasset.canton.topology.transaction.SignedTopologyTransaction.GenericSignedTopologyTransaction
import com.digitalasset.canton.topology.transaction.TopologyMapping.MappingHash
import com.digitalasset.canton.topology.transaction.TopologyTransaction.{
  GenericTopologyTransaction,
  TxHash,
}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.{EitherTUtil, ErrorUtil, Mutex, PekkoUtil}
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.nonempty.NonEmpty
import com.digitalasset.nonempty.NonEmptyReturningOps.`NE Iterable Ops`
import com.google.common.annotations.VisibleForTesting
import org.apache.pekko.NotUsed
import org.apache.pekko.stream.Materializer
import org.apache.pekko.stream.scaladsl.Source

import java.util.concurrent.atomic.AtomicReference
import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.ExecutionContext
import scala.math.Ordering.Implicits.*

class InMemoryTopologyStore[+StoreId <: TopologyStoreId](
    val storeId: StoreId,
    val predecessor: Option[SynchronizerPredecessor],
    override val protocolVersion: ProtocolVersion,
    val loggerFactory: NamedLoggerFactory,
    override val timeouts: ProcessingTimeout,
)(implicit ec: ExecutionContext)
    extends TopologyStore[StoreId]
    with NamedLogging {

  private val lock = new Mutex()

  override def onClosed(): Unit = ()

  private case class TopologyStoreEntry(
      transaction: GenericSignedTopologyTransaction,
      sequenced: SequencedTime,
      from: EffectiveTime,
      batchIdx: Int,
      rejected: Option[String300],
      until: Option[EffectiveTime],
  ) extends DelegatedTopologyTransactionLike[TopologyChangeOp, TopologyMapping] {

    val indexKey: (TopologyMapping.Code, Namespace, Option[String185]) = (
      transaction.mapping.code,
      transaction.mapping.namespace,
      transaction.mapping.maybeUid.map(_.identifier),
    )

    override protected def transactionLikeDelegate
        : TopologyTransactionLike[TopologyChangeOp, TopologyMapping] = transaction

    def toStoredTransaction: StoredTopologyTransaction[TopologyChangeOp, TopologyMapping] =
      StoredTopologyTransaction(sequenced, from, until, transaction, rejected)
  }

  private val topologyTransactionStore = ArrayBuffer[TopologyStoreEntry]()
  // the unique key is defined in the database migration file for the common_topology_transactions table
  private val topologyTransactionsStoreUniqueIndex = mutable.Set.empty[
    (
        EffectiveTime,
        Int,
    )
  ]
  private val watermark = new AtomicReference[Option[CantonTimestamp]](None)

  def findLatestTransactionsAndProposalsByTxHash(hashes: Set[TxHash])(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Seq[GenericSignedTopologyTransaction]] =
    if (hashes.isEmpty) FutureUnlessShutdown.pure(Seq.empty)
    else
      filteredState(
        (lock.exclusive(topologyTransactionStore.toSeq)),
        filter = entry => hashes.contains(entry.hash),
      ).map(_.collectLatestByTxHash.result.map(_.transaction))

  private def findFilter(
      asOfExclusive: EffectiveTime,
      filter: TopologyStoreEntry => Boolean,
  ): FutureUnlessShutdown[Seq[GenericSignedTopologyTransaction]] = FutureUnlessShutdown.pure {
    lock.exclusive {
      topologyTransactionStore
        .filter(x =>
          x.from.value < asOfExclusive.value
            && x.rejected.isEmpty
            && x.until.forall(_.value >= asOfExclusive.value)
            && filter(x)
        )
        .map(_.transaction)
        .toSeq
    }
  }

  override def findTransactionsForMapping(
      asOfExclusive: EffectiveTime,
      hashes: NonEmpty[Set[MappingHash]],
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Seq[GenericSignedTopologyTransaction]] =
    findFilter(
      asOfExclusive,
      entry =>
        !entry.transaction.isProposal && hashes.contains(
          entry.mapping.uniqueKey
        ),
    )

  override def update(
      sequenced: SequencedTime,
      effective: EffectiveTime,
      removals: TopologyStoreDeactivations,
      additions: Seq[GenericValidatedTopologyTransaction],
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = {

    def mustRemove(tx: TopologyStoreEntry): Boolean =
      removals.get(tx.mapping.uniqueKey).fold(false) { case (serialO, txSet) =>
        serialO.exists(_ >= tx.serial) || txSet.contains(tx.hash)
      }

    {
      lock.exclusive {
        // transactionally
        // UPDATE txs SET valid_until = effective WHERE effective < $effective AND valid_from is NULL
        //    AND ((mapping_key_hash IN $removeMapping AND serial_counter <= $serial) OR (tx_hash IN $removeTxs))
        // INSERT IGNORE DUPLICATES (...)
        topologyTransactionStore.zipWithIndex.foreach { case (tx, idx) =>
          if (tx.from.value < effective.value && tx.until.isEmpty && mustRemove(tx)) {
            topologyTransactionStore.update(idx, tx.copy(until = Some(effective)))
          }
        }
        additions.zipWithIndex.foreach { case (tx, batchIdx) =>
          val uniqueKey = (
            effective,
            batchIdx,
          )
          if (topologyTransactionsStoreUniqueIndex.add(uniqueKey))
            topologyTransactionStore.append(
              TopologyStoreEntry(
                tx.transaction,
                sequenced,
                from = effective,
                batchIdx = batchIdx,
                rejected = tx.rejectionReason.map(_.asString300),
                until = Option.when(
                  tx.rejectionReason.nonEmpty || tx.expireImmediately
                )(effective),
              )
            )
          else {
            topologyTransactionStore
              .find(tt => tt.from === effective && tt.batchIdx === batchIdx)
              .foreach { entry =>
                if (
                  entry.transaction =!= tx.transaction || entry.rejected =!= tx.rejectionReason
                    .map(_.asString300)
                ) {
                  throw new IllegalArgumentException(
                    s"Corrupt topology store.\nFOUND: $entry\nADDING$tx"
                  )
                }
              }
          }
        }
      }
    }
    FutureUnlessShutdown.unit
  }

  def fetchAllDescending(
      items: Seq[StateKeyFetch]
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[GenericStoredTopologyTransactions] = {
    val itemsMap = items
      .groupMap1(key => (key.code, key.namespace, key.identifier))(_.validUntilCutoff)
      .view
      .mapValues(_.min1)
      .toMap
    val found = lock
      .exclusive {
        topologyTransactionStore
          .filter { entry =>
            itemsMap.get(entry.indexKey).exists { validUntil =>
              entry.rejected.isEmpty
              && entry.until.forall(ts => ts >= validUntil)
            }
          }
      }
      .sortBy(c => (c.until.map(_.value).getOrElse(CantonTimestamp.MaxValue), c.batchIdx))
      .reverse
      .map(_.toStoredTransaction)
      .toSeq
    FutureUnlessShutdown.pure(StoredTopologyTransactions(found))
  }

  override def bulkInsert(
      initialSnapshot: GenericStoredTopologyTransactions
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = {
    lock.exclusive {
      initialSnapshot.result
        .foldLeft((CantonTimestamp.MinValue, -1)) { case ((prevTs, prevBatch), tx) =>
          val batchIdx = if (prevTs < tx.validFrom.value || prevBatch === -1) 0 else prevBatch + 1
          val uniqueKey = (
            tx.validFrom,
            batchIdx,
          )
          if (topologyTransactionsStoreUniqueIndex.add(uniqueKey)) {
            topologyTransactionStore.append(
              TopologyStoreEntry(
                tx.transaction,
                tx.sequenced,
                from = tx.validFrom,
                batchIdx = batchIdx,
                until = tx.validUntil,
                rejected = tx.rejectionReason,
              )
            )
          }
          (tx.validFrom.value, batchIdx)
        }
        .discard
    }
    FutureUnlessShutdown.unit
  }

  @VisibleForTesting
  override protected[canton] def dumpStoreContent()(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[GenericStoredTopologyTransactions] = {
    val entries =
      lock.exclusive {
        logger.debug(
          topologyTransactionStore
            .map(_.toString)
            .mkString("Topology Store Content[", ", ", "]")
        )
        topologyTransactionStore.toSeq

      }
    FutureUnlessShutdown.pure(
      StoredTopologyTransactions(
        entries.map(e =>
          StoredTopologyTransaction(e.sequenced, e.from, e.until, e.transaction, e.rejected)
        )
      )
    )
  }

  private def asOfFilter(
      asOf: CantonTimestamp,
      asOfInclusive: Boolean,
  ): (CantonTimestamp, Option[CantonTimestamp]) => Boolean =
    if (asOfInclusive) { case (validFrom, validUntil) =>
      validFrom <= asOf && validUntil.forall(until => asOf < until)
    }
    else { case (validFrom, validUntil) =>
      validFrom < asOf && validUntil.forall(until => asOf <= until)
    }

  private def filteredState(
      table: Seq[TopologyStoreEntry],
      filter: TopologyStoreEntry => Boolean,
      includeRejected: Boolean = false,
  ): FutureUnlessShutdown[StoredTopologyTransactions[TopologyChangeOp, TopologyMapping]] =
    FutureUnlessShutdown.pure(
      StoredTopologyTransactions(
        table.collect {
          case entry if filter(entry) && (entry.rejected.isEmpty || includeRejected) =>
            entry.toStoredTransaction
        }
      )
    )

  override def inspectKnownParties(
      asOfExclusive: CantonTimestamp,
      filterParty: String,
      filterParticipant: String,
      limit: Int,
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Set[PartyId]] = {

    def filter(entry: TopologyStoreEntry): Boolean =
      // active
      entry.from.value < asOfExclusive &&
        entry.until.forall(until => asOfExclusive <= until.value) &&
        // not rejected
        entry.rejected.isEmpty &&
        // is not a proposal
        !entry.transaction.isProposal &&
        // is of type Replace
        entry.operation === TopologyChangeOp.Replace

    val transactions = (lock.exclusive(topologyTransactionStore.toSeq))
    val mappings = transactions.filter(filter).map(_.mapping)

    FutureUnlessShutdown.pure(
      TopologyStore.determineValidParties(
        mappings,
        filterParty,
        filterParticipant,
        limit,
      )
    )

  }

  override def inspect(
      proposals: Boolean,
      timeQuery: TimeQuery,
      asOfExclusiveO: Option[CantonTimestamp],
      op: Option[TopologyChangeOp],
      types: Seq[TopologyMapping.Code],
      idFilter: Option[String],
      namespaceFilter: Option[String],
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[StoredTopologyTransactions[TopologyChangeOp, TopologyMapping]] = {
    def mkAsOfFilter(asOf: CantonTimestamp): TopologyStoreEntry => Boolean = entry =>
      asOfFilter(asOf, asOfInclusive = false)(entry.from.value, entry.until.map(_.value))

    val filter1: TopologyStoreEntry => Boolean = timeQuery match {
      case TimeQuery.HeadState =>
        // use recent timestamp to avoid race conditions (as we are looking
        // directly into the store, while the recent time still needs to propagate)
        asOfExclusiveO.map(mkAsOfFilter).getOrElse(entry => entry.until.isEmpty)
      case TimeQuery.Snapshot(asOf) => mkAsOfFilter(asOf)
      case TimeQuery.Range(from, until) =>
        entry =>
          from.forall(ts => entry.from.value >= ts) && until.forall(ts => entry.from.value <= ts)
    }

    val filter2: TopologyStoreEntry => Boolean = entry => op.forall(_ === entry.operation)

    val filter3: TopologyStoreEntry => Boolean =
      idFilter match {
        case Some(value) if value.nonEmpty =>
          (entry: TopologyStoreEntry) =>
            entry.mapping.maybeUid.exists(_.identifier.unwrap.startsWith(value))
        case _ => _ => true
      }

    val filter4: TopologyStoreEntry => Boolean =
      namespaceFilter match {
        case Some(value) if value.nonEmpty =>
          (entry: TopologyStoreEntry) =>
            entry.mapping.namespace.fingerprint.unwrap.startsWith(value)
        case _ => _ => true
      }

    val filter0: TopologyStoreEntry => Boolean = entry =>
      types.isEmpty || types.contains(entry.mapping.code)

    filteredState(
      (lock.exclusive(topologyTransactionStore.toSeq)),
      entry =>
        filter0(entry) && (entry.transaction.isProposal === proposals) && filter1(entry) && filter2(
          entry
        ) && filter3(entry) && filter4(entry),
    )
  }

  override def findPositiveTransactions(
      asOf: CantonTimestamp,
      asOfInclusive: Boolean,
      isProposal: Boolean,
      types: Seq[TopologyMapping.Code],
      filterUid: Option[NonEmpty[Seq[UniqueIdentifier]]],
      filterNamespace: Option[NonEmpty[Seq[Namespace]]],
      pagination: Option[(Option[UniqueIdentifier], Int)] = None,
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[PositiveStoredTopologyTransactions] =
    findTransactionsInStore(
      asOf,
      asOfInclusive,
      isProposal,
      types,
      filterUid,
      filterNamespace,
      pagination,
    ).map(
      _.collectOfType[TopologyChangeOp.Replace]
    )

  override def findNegativeTransactions(
      asOf: CantonTimestamp,
      asOfInclusive: Boolean,
      isProposal: Boolean,
      types: Seq[TopologyMapping.Code],
      filterUid: Option[NonEmpty[Seq[UniqueIdentifier]]],
      filterNamespace: Option[NonEmpty[Seq[Namespace]]],
      pagination: Option[(Option[UniqueIdentifier], Int)] = None,
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[NegativeStoredTopologyTransactions] =
    findTransactionsInStore(
      asOf,
      asOfInclusive,
      isProposal,
      types,
      filterUid,
      filterNamespace,
      pagination,
    ).map(
      _.collectOfType[TopologyChangeOp.Remove]
    )

  override def findAllTransactions(
      asOf: CantonTimestamp,
      asOfInclusive: Boolean,
      isProposal: Boolean,
      types: Seq[TopologyMapping.Code],
      filterUid: Option[NonEmpty[Seq[UniqueIdentifier]]],
      filterNamespace: Option[NonEmpty[Seq[Namespace]]],
      pagination: Option[(Option[UniqueIdentifier], Int)] = None,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[StoredTopologyTransactions[TopologyChangeOp, TopologyMapping]] =
    findTransactionsInStore(
      asOf,
      asOfInclusive,
      isProposal,
      types,
      filterUid,
      filterNamespace,
      pagination,
    )

  private def findTransactionsInStore(
      asOf: CantonTimestamp,
      asOfInclusive: Boolean,
      isProposal: Boolean,
      types: Seq[TopologyMapping.Code],
      filterUid: Option[NonEmpty[Seq[UniqueIdentifier]]],
      filterNamespace: Option[NonEmpty[Seq[Namespace]]],
      pagination: Option[(Option[UniqueIdentifier], Int)],
  ): FutureUnlessShutdown[GenericStoredTopologyTransactions] = {
    val timeFilter = asOfFilter(asOf, asOfInclusive)
    def pathFilter(mapping: TopologyMapping): Boolean =
      if (filterUid.isEmpty && filterNamespace.isEmpty)
        true
      else {
        mapping.maybeUid.exists(uid => filterUid.exists(_.contains(uid))) ||
        filterNamespace.exists(_.contains(mapping.namespace))
      }

    implicit val orderingUid = UniqueIdentifier.orderingIdentifierThenNamespace
    implicit val orderingParticipantId = ParticipantId.orderingIdentifierThenNamespace

    def paginationFilter(mapping: TopologyMapping): Boolean = {
      val participantStartExclusive = pagination.flatMap(_._1)
      val matchesPage =
        participantStartExclusive.forall(bound => mapping.maybeUid.exists(_ > bound))
      matchesPage
    }

    filteredState(
      (lock.exclusive(topologyTransactionStore.toSeq)),
      entry => {
        timeFilter(entry.from.value, entry.until.map(_.value)) &&
        types.contains(entry.mapping.code) &&
        pathFilter(entry.mapping) &&
        entry.transaction.isProposal === isProposal &&
        paginationFilter(entry.mapping)
      },
    ).map { transactions =>
      pagination match {
        case None => transactions
        case Some((_, pageLimit)) =>
          StoredTopologyTransactions(
            transactions
              .collectOfMapping[VettedPackages]
              .collectLatestByUniqueKey
              .result
              .sortBy(_.mapping.participantId)
              .take(pageLimit)
          )
      }
    }
  }

  override def findFirstSequencerStateForSequencer(
      sequencerId: SequencerId
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[
    Option[StoredTopologyTransaction[TopologyChangeOp.Replace, SequencerSynchronizerState]]
  ] =
    filteredState(
      (lock.exclusive(topologyTransactionStore.toSeq)),
      entry =>
        !entry.transaction.isProposal &&
          entry.operation === TopologyChangeOp.Replace &&
          entry.mapping
            .select[SequencerSynchronizerState]
            .exists(m => m.allSequencers.contains(sequencerId)),
    ).map(
      _.collectOfType[TopologyChangeOp.Replace]
        .collectOfMapping[SequencerSynchronizerState]
        .result
        .minByOption(tx => (tx.serial, tx.validFrom))
    )

  override def findFirstMediatorStateForMediator(
      mediatorId: MediatorId
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[
    Option[StoredTopologyTransaction[TopologyChangeOp.Replace, MediatorSynchronizerState]]
  ] =
    filteredState(
      (lock.exclusive(topologyTransactionStore.toSeq)),
      entry =>
        !entry.transaction.isProposal &&
          entry.operation === TopologyChangeOp.Replace &&
          entry.mapping
            .select[MediatorSynchronizerState]
            .exists(m => m.observers.contains(mediatorId) || m.active.contains(mediatorId)),
    ).map(
      _.collectOfType[TopologyChangeOp.Replace]
        .collectOfMapping[MediatorSynchronizerState]
        .result
        .minByOption(tx => (tx.serial, tx.validFrom))
    )

  def findFirstTrustCertificateForParticipant(
      participant: ParticipantId
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[
    Option[StoredTopologyTransaction[TopologyChangeOp.Replace, SynchronizerTrustCertificate]]
  ] =
    filteredState(
      (lock.exclusive(topologyTransactionStore.toSeq)),
      entry =>
        !entry.transaction.isProposal &&
          entry.operation === TopologyChangeOp.Replace &&
          entry.mapping
            .select[SynchronizerTrustCertificate]
            .exists(_.participantId === participant),
    ).map(
      _.collectOfType[TopologyChangeOp.Replace]
        .collectOfMapping[SynchronizerTrustCertificate]
        .result
        .minByOption(tx => (tx.serial, tx.validFrom))
    )

  override def findEssentialStateAtSequencedTime(
      asOfInclusive: SequencedTime,
      includeRejected: Boolean,
  )(implicit
      traceContext: TraceContext
  ): Source[GenericStoredTopologyTransaction, NotUsed] = {
    // asOfInclusive is the effective time of the transaction that onboarded the member.
    // 1. load all transactions with a sequenced time <= asOfInclusive, including proposals
    val dataF = filteredState(
      (lock.exclusive {
        topologyTransactionStore.toSeq
      }),
      entry => entry.sequenced <= asOfInclusive,
      includeRejected = includeRejected,
    ).map(
      // 2. transform the result such that the validUntil fields are set as they were at maxEffective time of the snapshot
      _.asSnapshotAtMaxEffectiveTime
    ).map(stored => Source(stored.result))
    PekkoUtil.futureSourceUS(dataF)
  }

  override def findEssentialStateInInterval(
      fromExclusiveO: Option[SequencedTime],
      toInclusive: SequencedTime,
      includeRejected: Boolean,
  )(implicit traceContext: TraceContext): Source[GenericStoredTopologyTransaction, NotUsed] = {
    // 1. load all transactions with a sequenced time <= asOfInclusive, including proposals
    val dataF = filteredState(
      (lock.exclusive {
        topologyTransactionStore.toSeq
      }),
      entry => fromExclusiveO.forall(entry.sequenced > _) && entry.sequenced <= toInclusive,
      includeRejected = includeRejected,
    ).map(
      // 2. transform the result such that the validUntil fields are set as they were at maxEffective time of the snapshot
      _.asSnapshotAtMaxEffectiveTime
    ).map(stored => Source(stored.result))
    PekkoUtil.futureSourceUS(dataF)
  }

  override def findEssentialStateHashAtSequencedTime(
      asOfInclusive: SequencedTime
  )(implicit materializer: Materializer, traceContext: TraceContext): FutureUnlessShutdown[Hash] =
    FutureUnlessShutdown.outcomeF(
      findEssentialStateAtSequencedTime(asOfInclusive, includeRejected = true)
        .runFold(TopologyStateHash.build())((builder, tx) => builder.addHash(tx.hash))
        .map(_.finish())
    )

  override def findEssentialStateHashAtSequencedTimeV2(
      asOfInclusive: SequencedTime
  )(implicit materializer: Materializer, traceContext: TraceContext): FutureUnlessShutdown[Hash] =
    FutureUnlessShutdown.outcomeF(
      // findEssentialStateAtSequencedTime already unsets validUntil later than the max effective
      // time of the snapshot, which is exactly what the downloaded snapshot looks like
      findEssentialStateAtSequencedTime(asOfInclusive, includeRejected = true)
        .runFold(TopologyStateHash.build())(_.addTransaction(_, protocolVersion))
        .map(_.finish())
    )

  override def filterProvidesAdditionalSignatures(
      transactions: Seq[GenericSignedTopologyTransaction]
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Seq[GenericSignedTopologyTransaction]] =
    FutureUnlessShutdown.wrap {
      lock.exclusive {
        transactions.filter { tx =>
          val inStoreOpt = topologyTransactionStore
            .findLast { entry =>
              entry.transaction.hash === tx.hash &&
              entry.from.value < CantonTimestamp.MaxValue &&
              entry.rejected.isEmpty
            }
            .map(_.toStoredTransaction)

          inStoreOpt.forall { inStore =>
            TopologyStore.providesAdditionalSignatures(tx, inStore)
          }
        }
      }
    }

  override def findUpcomingEffectiveChanges(asOfInclusive: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Seq[TopologyStore.Change]] =
    FutureUnlessShutdown.wrap {
      lock.exclusive {
        topologyTransactionStore
          .filter(entry => entry.from.value >= asOfInclusive && entry.rejected.isEmpty)
          .map(_.toStoredTransaction)
          .map(TopologyStore.Change.selectChange)
          .toSeq
          .sortBy(_.validFrom)
          .distinct
      }
    }

  override def maxTimestamp(
      sequencedTime: SequencedTime,
      includeRejected: Boolean,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Option[(SequencedTime, EffectiveTime)]] = FutureUnlessShutdown.wrap {
    lock.exclusive {
      topologyTransactionStore
        .findLast(entry =>
          entry.sequenced <= sequencedTime && (includeRejected || entry.rejected.isEmpty)
        )
        .map(x => (x.sequenced, x.from))
    }
  }

  override def latestTopologyChangeTimestamp()(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Option[(SequencedTime, EffectiveTime)]] =
    FutureUnlessShutdown.wrap {
      lock.exclusive {
        topologyTransactionStore
          .findLast(entry => entry.rejected.isEmpty && !entry.transaction.isProposal)
          .map(x => (x.sequenced, x.from))
      }
    }

  override def findDispatchingTransactionsAfter(
      timestampExclusive: CantonTimestamp,
      limit: Option[Int],
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[GenericStoredTopologyTransactions] =
    FutureUnlessShutdown.pure((lock.exclusive {
      val selected = topologyTransactionStore
        .filter(x =>
          x.from.value > timestampExclusive && (!x.transaction.isProposal || x.until.isEmpty) && x.rejected.isEmpty
        )
        .map(_.toStoredTransaction)
        .toSeq
      StoredTopologyTransactions(limit.fold(selected)(selected.take))
    }))

  private def allTransactions(
      includeRejected: Boolean = false
  ): FutureUnlessShutdown[GenericStoredTopologyTransactions] =
    filteredState(
      (lock.exclusive(topologyTransactionStore.toSeq)),
      _ => true,
      includeRejected,
    )

  override def findStored(
      asOfExclusive: CantonTimestamp,
      transaction: GenericSignedTopologyTransaction,
      includeRejected: Boolean = false,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Option[GenericStoredTopologyTransaction]] =
    allTransactions(includeRejected).map(
      _.result.findLast(tx => tx.hash === transaction.hash && tx.validFrom.value < asOfExclusive)
    )

  override def findStoredByHashes(
      asOfExclusive: CantonTimestamp,
      hashes: Set[TxHash],
      includeRejected: Boolean = false,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Map[TxHash, GenericStoredTopologyTransaction]] =
    FutureUnlessShutdown.wrap {
      lock.exclusive {
        topologyTransactionStore.iterator
          .filter(entry =>
            hashes.contains(entry.transaction.hash) &&
              entry.from.value < asOfExclusive &&
              (includeRejected || entry.rejected.isEmpty)
          )
          .map(entry => entry.transaction.hash -> entry.toStoredTransaction)
          .toMap
      }
    }

  override def findStoredForVersion(
      asOfExclusive: CantonTimestamp,
      transaction: GenericTopologyTransaction,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Option[GenericStoredTopologyTransaction]] = {
    val rpv = transaction.representativeProtocolVersion

    allTransactions().map(
      _.result.findLast(tx =>
        // Comparison is done against the stored INNER payload (tx.transaction.transaction),
        // not the wrapper (tx.transaction), bringing this in line with DbTopologyStore.
        tx.transaction.transaction === transaction && tx.transaction.transaction.representativeProtocolVersion === rpv && tx.validFrom.value < asOfExclusive
      )
    )
  }

  override def findParticipantOnboardingTransactions(
      participantId: ParticipantId,
      synchronizerId: SynchronizerId,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Seq[GenericSignedTopologyTransaction]] = {
    val res = (lock.exclusive {
      topologyTransactionStore.filter(x =>
        !x.transaction.isProposal && TopologyStore.initialParticipantDispatchingSet.contains(
          x.mapping.code
        )
      )
    })

    FutureUnlessShutdown.pure(
      TopologyStore.filterInitialParticipantDispatchingTransactions(
        participantId,
        synchronizerId,
        res.map(_.transaction).toSeq,
      )
    )
  }

  override def currentDispatchingWatermark(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Option[CantonTimestamp]] =
    FutureUnlessShutdown.pure(watermark.get())

  override def updateDispatchingWatermark(
      timestamp: CantonTimestamp
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = {
    watermark.getAndSet(Some(timestamp)) match {
      case Some(old) if old > timestamp =>
        logger.error(
          s"Topology dispatching watermark is running backwards! new=$timestamp, old=$old"
        )
      case _ => ()
    }
    FutureUnlessShutdown.unit
  }

  override def findEffectiveStateChanges(
      fromEffectiveInclusive: CantonTimestamp,
      filterTypes: Option[NonEmpty[Seq[TopologyMapping.Code]]],
      onlyAtEffective: Boolean,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Seq[EffectiveStateChange]] = {
    val inRange: EffectiveTime => Boolean =
      if (onlyAtEffective) _.value === fromEffectiveInclusive
      else _.value >= fromEffectiveInclusive

    def isEffective(x: TopologyStoreEntry) = inRange(x.from) || x.until.exists(inRange)
    def hasCorrectType(x: TopologyStoreEntry) = filterTypes.fold(true)(_.contains(x.mapping.code))

    val res = (lock.exclusive {
      topologyTransactionStore.view
        .filter(x =>
          !x.transaction.isProposal &&
            isEffective(x) &&
            !x.until.contains(x.from) &&
            x.rejected.isEmpty && hasCorrectType(x)
        )
        .toSeq
    })
    FutureUnlessShutdown.pure(
      StoredTopologyTransactions(
        res.map(e =>
          StoredTopologyTransaction(e.sequenced, e.from, e.until, e.transaction, e.rejected)
        )
      ).toEffectiveStateChanges(fromEffectiveInclusive, onlyAtEffective)
    )
  }

  override def deleteAllData()(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = {
    (lock.exclusive {
      topologyTransactionStore.clear()
      topologyTransactionsStoreUniqueIndex.clear()
      watermark.set(None)
    })
    FutureUnlessShutdown.unit
  }

  override def deleteDataChunk(
      chunkSize: PositiveInt
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Boolean] = {
    def removeFromIndex(tx: TopologyStoreEntry) =
      topologyTransactionsStoreUniqueIndex.remove((tx.from, tx.batchIdx)).discard
    val deleted = lock.exclusive {
      val count = chunkSize.value
      if (topologyTransactionStore.nonEmpty && count > 0) {
        topologyTransactionStore.view.takeRight(count).foreach(removeFromIndex)
        topologyTransactionStore.dropRightInPlace(count)
        watermark.set(None) // Assumes this was only set if the store is non-empty.
        true
      } else false
    }
    FutureUnlessShutdown.pure(deleted)
  }

  override protected def doCopyFromPredecessorSynchronizerStore(
      sourceStore: TopologyStore[TopologyStoreId.SynchronizerStore]
  )(implicit
      ev: StoreId <:< TopologyStoreId.SynchronizerStore,
      errorLoggingContext: ErrorLoggingContext,
  ): FutureUnlessShutdown[Unit] = {
    implicit val tc = errorLoggingContext.traceContext
    val targetPsid = ev(storeId).psid
    val sourcePsid = sourceStore.storeId.psid

    for {
      _ <- ErrorUtil.requireArgumentAsyncShutdown(
        targetPsid.logical === sourcePsid.logical,
        s"unexpected logical synchronizer id: expected=${targetPsid.logical}, actual=${sourcePsid.logical}",
      )
      _ <- ErrorUtil.requireArgumentAsyncShutdown(
        sourcePsid < targetPsid,
        s"source synchronizer [$sourcePsid] is not a predecessor of the target synchronizer [$targetPsid]",
      )
      sourceInMemoryStore <- sourceStore match {
        case store: InMemoryTopologyStore[SynchronizerStore] => FutureUnlessShutdown.pure(store)
        case _ =>
          ErrorUtil.invalidArgumentAsyncShutdown(
            s"cannot transfer topology from a topology store of type ${sourceStore.getClass} to $this"
          )
      }
      sourceData = sourceInMemoryStore.lock.exclusive(
        sourceInMemoryStore.topologyTransactionStore.toSeq
      )
      toCopy = sourceData.mapFilter { entry =>
        // The filters here must be kept in sync with the filters in
        // - GrpcTopologyManagerReadService.logicalUpgradeState
        // - DbTopologyStore.copyFromPredecessorSynchronizerStore
        val isNotRejected = entry.rejected.isEmpty
        val isNonLsu =
          !TopologyMapping.Code.lsuMappingsExcludedFromUpgrade.contains(
            entry.transaction.mapping.code
          )
        val isFullyAuthorizedOrNotExpiredProposal =
          !entry.transaction.isProposal || entry.until.isEmpty

        Option.when(isNotRejected && isNonLsu && isFullyAuthorizedOrNotExpiredProposal)(
          entry.toStoredTransaction
        )
      }

      _ <- bulkInsert(StoredTopologyTransactions(toCopy))
    } yield {
      logger.info(
        s"Transferred ${topologyTransactionStore.size} topology transactions from $sourcePsid to $targetPsid"
      )
    }

  }

  override def findEffectiveStateChangesAtTopologyInit(
      fromExclusive: EffectiveTime,
      toInclusive: EffectiveTime,
      filterTypes: Option[NonEmpty[Seq[TopologyMapping.Code]]],
  )(implicit traceContext: TraceContext): Source[PositiveStoredTopologyTransaction, NotUsed] = {
    val result = lock.exclusive {
      topologyTransactionStore.view
        .filter(tx =>
          tx.from > fromExclusive && tx.from <= toInclusive &&
            tx.until.forall(
              _ > toInclusive
            ) && tx.rejected.isEmpty && !tx.transaction.isProposal && tx.operation === TopologyChangeOp.Replace &&
            filterTypes.forall(_.contains(tx.mapping.code))
        )
        .flatMap(e =>
          StoredTopologyTransaction(e.sequenced, e.from, e.until, e.transaction, e.rejected)
            .selectOp[TopologyChangeOp.Replace]
        )
        .toSeq
    }
    Source(result)
  }

  override def checkConsistency(
      synchronizerParameters: StaticSynchronizerParameters,
      ignoreLsuPsidCheck: Boolean,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TopologyManagerError, Unit] =
    for {
      genesisState <- EitherT.right(
        filteredState(
          lock.exclusive(topologyTransactionStore.toSeq),
          _ => true,
        )
      )
      psidO = storeId.forSynchronizer.map(psid =>
        // preparation for the store to become logical
        PhysicalSynchronizerId(psid.logical, synchronizerParameters)
      )
      expectedUpgradePsidO = genesisState
        .collectOfMapping[LsuAnnouncement]
        .filter(entry => !entry.transaction.isProposal)
        .collectLatestByUniqueKey
        .collectOfType[
          TopologyChangeOp.Replace
        ] // must happen after collectLatestByUniqueKey, not to miss a possible LSU cancellation
        .result
        .map(_.mapping.successorSynchronizerId)
        .headOption

      // If there's an announcement in the topology snapshot, we expect that the sequencer being initialized is the successor
      _ <- EitherT.fromEither[FutureUnlessShutdown](
        (psidO, expectedUpgradePsidO).tupled.traverse_ { case (actualPsid, expectedUpgradePsid) =>
          Either.cond(
            ignoreLsuPsidCheck || expectedUpgradePsid === actualPsid.opaque,
            (),
            TopologyManagerError.InconsistentTopologySnapshot.UnexpectedPhysicalSynchronizerId(
              actualPsid,
              expectedUpgradePsid,
            ),
          )
        }
      )

      // check that the snapshot is consistent with respect to effective proposals and effective fully authorized transactions
      multipleEffectivePerUniqueKey = genesisState.result
        .groupBy(_.transaction.mapping.uniqueKey)
        // only retain effective transactions
        .values
        .toSeq
        .flatMap { topoTxs =>
          val (proposals, fullyAuthorized) =
            topoTxs.filter(tx => tx.validUntil.isEmpty).partition(_.transaction.isProposal)

          val maxFullyAuthorizedSerialO = fullyAuthorized.view.map(_.serial).maxOption

          val allProposalsLessThanOrEqualMaxSerial = {
            val unexpectedEffectiveProposals = maxFullyAuthorizedSerialO.toList.flatMap {
              maxFullyAuthorizedSerial => proposals.filter(_.serial <= maxFullyAuthorizedSerial)
            }
            if (unexpectedEffectiveProposals.nonEmpty) {
              Seq(
                "effective proposals with serial less than or equal to the highest fully authorized transaction" -> unexpectedEffectiveProposals
              )
            } else Seq.empty
          }

          val multipleEffectiveProposalsWithDifferentSerials =
            if (proposals.map(_.serial).distinct.sizeIs > 1) {
              Seq("multiple effective proposals with different serials" -> proposals)
            } else Seq.empty

          val multipleEffectiveProposalsForSameTransactionHash =
            proposals
              .groupBy(_.hash)
              .filter(_._2.sizeIs > 1)
              .values
              .map(
                "multiple effective proposals for the same transaction hash" -> _
              )

          val multipleFullyAuthorized = if (fullyAuthorized.sizeIs > 1) {
            Seq("concurrently effective transactions with the same unique key" -> fullyAuthorized)
          } else Seq.empty

          multipleFullyAuthorized ++ multipleEffectiveProposalsForSameTransactionHash ++ allProposalsLessThanOrEqualMaxSerial ++ multipleEffectiveProposalsWithDifferentSerials
        }

      _ <- EitherTUtil.condUnitET[FutureUnlessShutdown](
        multipleEffectivePerUniqueKey.isEmpty,
        TopologyManagerError.InconsistentTopologySnapshot.MultipleEffectiveMappingsPerUniqueKey(
          multipleEffectivePerUniqueKey
        ): TopologyManagerError,
      )
    } yield ()
}
