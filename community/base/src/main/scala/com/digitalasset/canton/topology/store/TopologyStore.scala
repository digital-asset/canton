// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.topology.store

import cats.data.EitherT
import cats.syntax.either.*
import cats.syntax.eq.*
import cats.syntax.traverse.*
import cats.{Eq, Monoid}
import com.digitalasset.canton.ProtoDeserializationError
import com.digitalasset.canton.config.CantonRequireTypes.{String185, String300}
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.config.{BatchingConfig, ProcessingTimeout}
import com.digitalasset.canton.crypto.Hash
import com.digitalasset.canton.data.{CantonTimestamp, SynchronizerPredecessor}
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{
  FlagCloseable,
  FutureUnlessShutdown,
  PromiseUnlessShutdown,
}
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.logging.{ErrorLoggingContext, NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.protocol.{StaticSynchronizerParameters, TopologyLimitsView}
import com.digitalasset.canton.resource.{DbStorage, MemoryStorage, Storage}
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.store.{ChunkPurgeable, IndexedStringStore, IndexedTopologyStoreId}
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.admin.v30 as adminTopoV30
import com.digitalasset.canton.topology.client.SynchronizerTopologyClient
import com.digitalasset.canton.topology.processing.{EffectiveTime, SequencedTime}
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
import com.digitalasset.canton.topology.store.db.DbTopologyStore
import com.digitalasset.canton.topology.store.memory.InMemoryTopologyStore
import com.digitalasset.canton.topology.transaction.*
import com.digitalasset.canton.topology.transaction.SignedTopologyTransaction.GenericSignedTopologyTransaction
import com.digitalasset.canton.topology.transaction.TopologyMapping.MappingHash
import com.digitalasset.canton.topology.transaction.TopologyTransaction.{
  GenericTopologyTransaction,
  TxHash,
}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.ErrorUtil
import com.digitalasset.canton.util.Thereafter.syntax.*
import com.digitalasset.canton.util.collection.MapsUtil
import com.digitalasset.canton.version.ProtocolVersionValidation.{AlwaysValidation, NoValidation}
import com.digitalasset.canton.version.{
  HasVersionedMessageCompanion,
  HasVersionedWrapper,
  ProtoVersion,
  ProtocolVersion,
}
import com.digitalasset.daml.lf.data.Ref.PackageId
import com.digitalasset.nonempty.NonEmpty
import com.google.common.annotations.VisibleForTesting
import org.apache.pekko.NotUsed
import org.apache.pekko.stream.Materializer
import org.apache.pekko.stream.scaladsl.Source

import java.util.concurrent.atomic.AtomicReference
import scala.annotation.tailrec
import scala.collection.mutable
import scala.concurrent.ExecutionContext
import scala.concurrent.duration.Duration
import scala.reflect.ClassTag

sealed trait TopologyStoreId extends PrettyPrintingFromCompanion with Product with Serializable {
  def isAuthorizedStore: Boolean = false
  def isSynchronizerStore: Boolean = false
  def isTemporaryStore: Boolean = false

  def forSynchronizer: Option[PhysicalSynchronizerId] = None
}
object TopologyStoreId {

  implicit val eqTopologyStoreId: Eq[TopologyStoreId] = Eq.fromUniversalEquals

  /** A topology store storing sequenced topology transactions
    *
    * @param psid
    *   the synchronizer id of the store
    */
  final case class SynchronizerStore(psid: PhysicalSynchronizerId) extends TopologyStoreId {

    override def prettyCompanion: PrettyPrintingCompanion[SynchronizerStore] = SynchronizerStore

    override def isSynchronizerStore: Boolean = true

    override def forSynchronizer: Option[PhysicalSynchronizerId] = Some(psid)
  }

  object SynchronizerStore extends PrettyPrintingCompanion[SynchronizerStore] {
    override protected val pretty: Pretty[SynchronizerStore] =
      prettyOfParam(_.psid)
  }

  // authorized transactions (the topology managers store)
  type AuthorizedStore = AuthorizedStore.type
  case object AuthorizedStore extends TopologyStoreId {

    override def prettyCompanion: PrettyPrintingCompanion[AuthorizedStore.type] =
      AuthorizedStorePrettyPrintingCompanion

    override def isAuthorizedStore: Boolean = true
  }

  private object AuthorizedStorePrettyPrintingCompanion
      extends PrettyPrintingCompanion[AuthorizedStore.type] {
    override protected val pretty: Pretty[AuthorizedStore.type] =
      prettyOfString(_ => "Authorized")
  }

  final case class TemporaryStore(name: String185) extends TopologyStoreId {

    override def isTemporaryStore: Boolean = true

    override def prettyCompanion: PrettyPrintingCompanion[TemporaryStore] = TemporaryStore
  }

  object TemporaryStore extends PrettyPrintingCompanion[TemporaryStore] {

    override protected val pretty: Pretty[TemporaryStore] =
      prettyOfString(_.name.unwrap)

    def create(name: String): Either[String, TemporaryStore] =
      String185.create(name).map(TemporaryStore(_))

    def tryCreate(name: String): TemporaryStore =
      create(name).valueOr(err => throw new IllegalArgumentException(err))
  }

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  def select[StoreId <: TopologyStoreId: ClassTag, TopologyStoreContainer[+_ <: TopologyStoreId]
    <: HasTopologyStoreId[? <: TopologyStoreId]](
      container: TopologyStoreContainer[TopologyStoreId]
  ): Option[TopologyStoreContainer[StoreId]] = container.storeId match {
    // this typecheck is safe to do, because we have a ClassTag in scope
    case _: StoreId => Some(container.asInstanceOf[TopologyStoreContainer[StoreId]])
    case _ => None
  }
}

/** This is a marker trait for types that refer to a
  * [[com.digitalasset.canton.topology.store.TopologyStoreId]].
  */
trait HasTopologyStoreId[+StoreId <: TopologyStoreId] {
  def storeId: StoreId
}

final case class StoredTopologyTransaction[+Op <: TopologyChangeOp, +M <: TopologyMapping](
    sequenced: SequencedTime,
    validFrom: EffectiveTime,
    validUntil: Option[EffectiveTime],
    transaction: SignedTopologyTransaction[Op, M],
    rejectionReason: Option[String300],
) extends DelegatedTopologyTransactionLike[Op, M]
    with HasVersionedWrapper[StoredTopologyTransaction[TopologyChangeOp, TopologyMapping]]
    with PrettyPrintingFromCompanion {

  override protected def companionObj: StoredTopologyTransaction.type = StoredTopologyTransaction

  def toAdminProtoV30: adminTopoV30.TopologyTransactions.Item =
    adminTopoV30.TopologyTransactions.Item(
      sequenced = Some(sequenced.value.toProtoTimestamp),
      validFrom = Some(validFrom.value.toProtoTimestamp),
      validUntil = validUntil.map(_.value.toProtoTimestamp),
      transaction = transaction.toByteString,
      rejectionReason = rejectionReason.map(_.str),
    )

  override protected def transactionLikeDelegate: TopologyTransactionLike[Op, M] = transaction

  override def prettyCompanion
      : PrettyPrintingCompanion[StoredTopologyTransaction[TopologyChangeOp, TopologyMapping]] =
    StoredTopologyTransaction

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  def selectMapping[TargetMapping <: TopologyMapping: ClassTag] = transaction
    .selectMapping[TargetMapping]
    .map(_ => this.asInstanceOf[StoredTopologyTransaction[Op, TargetMapping]])

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  def selectOp[TargetOp <: TopologyChangeOp: ClassTag] = transaction
    .selectOp[TargetOp]
    .map(_ => this.asInstanceOf[StoredTopologyTransaction[TargetOp, M]])

  def isActiveAsOf(asOf: EffectiveTime, asOfInclusive: Boolean): Boolean =
    if (asOfInclusive)
      validFrom.value <= asOf.value && validUntil.forall(x => x.value > asOf.value)
    else
      validFrom.value < asOf.value && validUntil.forall(x => x.value >= asOf.value)

}

object StoredTopologyTransaction
    extends HasVersionedMessageCompanion[
      StoredTopologyTransaction[TopologyChangeOp, TopologyMapping]
    ]
    with PrettyPrintingCompanion[
      StoredTopologyTransaction[TopologyChangeOp, TopologyMapping]
    ] {

  override protected val pretty
      : Pretty[StoredTopologyTransaction[TopologyChangeOp, TopologyMapping]] =
    prettyOfClass(
      unnamedParam(_.transaction),
      param("sequenced", _.sequenced.value),
      param("validFrom", _.validFrom.value),
      paramIfDefined("validUntil", _.validUntil.map(_.value)),
      paramIfDefined("rejectionReason", _.rejectionReason.map(_.str.singleQuoted)),
    )

  override def name: String = "stored topology transaction"

  // TODO(#38892): Migrate to RepresentativeProtocolVersion tooling
  // Data was already validated when it was written, so we can skip validation here.
  @SuppressWarnings(Array("com.digitalasset.canton.NoProtocolVersionValidation"))
  def fromProtoV30(
      proto: adminTopoV30.TopologyTransactions.Item
  ): ParsingResult[StoredTopologyTransaction[TopologyChangeOp, TopologyMapping]] =
    for {
      sequenced <- ProtoConverter
        .required("sequenced", proto.sequenced)
        .flatMap(CantonTimestamp.fromProtoTimestamp(NoValidation, "sequenced", _))
        .map(SequencedTime(_))
      validFrom <- ProtoConverter
        .required("valid_from", proto.validFrom)
        .flatMap(CantonTimestamp.fromProtoTimestamp(NoValidation, "valid_from", _))
        .map(EffectiveTime(_))
      validUntil <- proto.validUntil
        .traverse(CantonTimestamp.fromProtoTimestamp(NoValidation, "valid_until", _))
        .map(_.map(EffectiveTime(_)))
      rejectionReason <- proto.rejectionReason.traverse(
        String300.fromProtoPrimitive(_, "rejection_reason")
      )
      // Trusted bytes from the node's own store, so the validators pass the content through and
      // the limits in the context are never read.
      signedTx <- SignedTopologyTransaction.fromTrustedByteString(
        TopologyTransactionDeserializationContext(TopologyLimitsView.default)
      )(proto.transaction)
    } yield StoredTopologyTransaction(sequenced, validFrom, validUntil, signedTx, rejectionReason)

  override def supportedProtoVersions: StoredTopologyTransaction.SupportedProtoVersions =
    SupportedProtoVersions(
      ProtoVersion(30) -> ProtoCodec(
        ProtocolVersion.minimum,
        supportedProtoVersion(adminTopoV30.TopologyTransactions.Item)(fromProtoV30),
        _.toAdminProtoV30,
      )
    )

  type GenericStoredTopologyTransaction =
    StoredTopologyTransaction[TopologyChangeOp, TopologyMapping]
  type PositiveStoredTopologyTransaction =
    StoredTopologyTransaction[TopologyChangeOp.Replace, TopologyMapping]

}

final case class ValidatedTopologyTransaction[+Op <: TopologyChangeOp, +M <: TopologyMapping](
    transaction: SignedTopologyTransaction[Op, M],
    rejectionReason: Option[TopologyTransactionRejection] = None,
    expireImmediately: Boolean = false,
) extends DelegatedTopologyTransactionLike[Op, M]
    with PrettyPrintingFromCompanion {

  override protected def transactionLikeDelegate: TopologyTransactionLike[Op, M] = transaction

  def collectOfMapping[TargetM <: TopologyMapping: ClassTag]
      : Option[ValidatedTopologyTransaction[Op, TargetM]] =
    transaction.selectMapping[TargetM].map(tx => copy[Op, TargetM](transaction = tx))

  override def prettyCompanion
      : PrettyPrintingCompanion[ValidatedTopologyTransaction[TopologyChangeOp, TopologyMapping]] =
    ValidatedTopologyTransaction
}

object ValidatedTopologyTransaction
    extends PrettyPrintingCompanion[
      ValidatedTopologyTransaction[TopologyChangeOp, TopologyMapping]
    ] {

  override protected val pretty
      : Pretty[ValidatedTopologyTransaction[TopologyChangeOp, TopologyMapping]] =
    prettyOfClass(
      unnamedParam(_.transaction),
      paramIfDefined("rejectionReason", _.rejectionReason),
      paramIfTrue("expireImmediately", _.expireImmediately),
    )

  type GenericValidatedTopologyTransaction =
    ValidatedTopologyTransaction[TopologyChangeOp, TopologyMapping]
}

abstract class TopologyStore[+StoreID <: TopologyStoreId](implicit
    protected val ec: ExecutionContext
) extends HasTopologyStoreId[StoreID]
    with FlagCloseable
    with ChunkPurgeable {
  this: NamedLogging =>

  def protocolVersion: ProtocolVersion

  def predecessor: Option[SynchronizerPredecessor]

  def name: String = s"topology-store ($storeId)"

  /** fetch the effective time updates greater than or equal to a certain timestamp
    *
    * this function is used to recover the future effective timestamp such that we can reschedule
    * "pokes" of the topology client and updates of the acs commitment processor on startup
    */
  def findUpcomingEffectiveChanges(asOfInclusive: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Seq[TopologyStore.Change]]

  /** Finds the transaction with maximum effective time that has been sequenced at or before
    * `sequencedTime` and yields the sequenced / effective time of that transaction.
    *
    * @param includeRejected
    *   whether to include rejected transactions
    */
  def maxTimestamp(
      sequencedTime: SequencedTime,
      includeRejected: Boolean,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Option[(SequencedTime, EffectiveTime)]]

  /** Returns the timestamps of the latest accepted topology change (non-proposal and non-rejected),
    * in the store.
    */
  def latestTopologyChangeTimestamp()(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Option[(SequencedTime, EffectiveTime)]]

  /** Checks basic invariants of the store's contents (e.g. only 1 effective topology transaction
    * per unique mapping key).
    */
  def checkConsistency(
      synchronizerParameters: StaticSynchronizerParameters,
      ignoreLsuPsidCheck: Boolean,
  )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, TopologyManagerError, Unit]

  /** Require an effective, fully authorized LSU announcement for the initialized successor. */
  def requireLsuAnnouncement(successor: PhysicalSynchronizerId)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TopologyManagerError, Unit] =
    EitherT(
      findPositiveTransactions(
        asOf = CantonTimestamp.MaxValue,
        asOfInclusive = true,
        isProposal = false,
        types = Seq(LsuAnnouncement.code),
        filterUid = Some(NonEmpty(Seq, successor.uid)),
        filterNamespace = Some(NonEmpty(Seq, successor.uid.namespace)),
      ).map { transactions =>
        Either.cond[TopologyManagerError, Unit](
          transactions
            .collectOfMapping[LsuAnnouncement]
            .result
            .exists(_.mapping.successorSynchronizerId === successor.opaque),
          (),
          TopologyManagerError.MissingTopologyMapping.MissingLsuAnnouncement(successor),
        )
      }
    )

  /** returns the current dispatching watermark
    *
    * for topology transaction dispatching, we keep track up to which point in time we have mirrored
    * the authorized store to the remote store
    *
    * the timestamp always refers to the timestamp of the authorized store!
    */
  def currentDispatchingWatermark(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Option[CantonTimestamp]]

  /** update the dispatching watermark for this target store */
  def updateDispatchingWatermark(timestamp: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Unit]

  def findLatestTransactionsAndProposalsByTxHash(hashes: Set[TxHash])(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Seq[GenericSignedTopologyTransaction]]

  def findTransactionsForMapping(asOfExclusive: EffectiveTime, hashes: NonEmpty[Set[MappingHash]])(
      implicit traceContext: TraceContext
  ): FutureUnlessShutdown[Seq[GenericSignedTopologyTransaction]]

  /** returns the set of positive transactions
    *
    * this function is used by the topology processor to determine the set of transaction, such that
    * we can perform cascading updates if there was a certificate revocation
    *
    * @param asOfInclusive
    *   whether the search interval should include the current timepoint or not. the state at t is
    *   defined as "exclusive" of t, whereas for updating the state, we need to be able to query
    *   inclusive.
    */
  def findPositiveTransactions(
      asOf: CantonTimestamp,
      asOfInclusive: Boolean,
      isProposal: Boolean,
      types: Seq[TopologyMapping.Code],
      filterUid: Option[NonEmpty[Seq[UniqueIdentifier]]],
      filterNamespace: Option[NonEmpty[Seq[Namespace]]],
      pagination: Option[(Option[UniqueIdentifier], Int)] = None,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[PositiveStoredTopologyTransactions]

  /** Returns the upgrade time of the LSU that lead to current synchronizer.
    */
  def findUpgradeTimeFromPredecessor()(implicit
      ev: StoreID <:< SynchronizerStore,
      traceContext: TraceContext,
  ): FutureUnlessShutdown[
    Option[CantonTimestamp]
  ] = {
    val currentPsid = ev(storeId).psid

    inspect(
      proposals = false,
      timeQuery = TimeQuery.Range(None, None),
      asOfExclusiveO = None,
      op = Some(TopologyChangeOp.Replace),
      types = Seq(TopologyMapping.Code.LsuAnnouncement),
      idFilter = Some(currentPsid.identifier.toProtoPrimitive),
      namespaceFilter = Some(currentPsid.namespace.toProtoPrimitive),
    ).map(
      _.collectOfMapping[LsuAnnouncement]
        .filter(_.mapping.successor.psid === currentPsid.opaque)
        .result
        .maxByOption(_.serial)
        .map(_.mapping.upgradeTime)
    )
  }

  /** Same as [[findPositiveTransactions]] but returns negative transactions (with a remove
    * operation)
    */
  def findNegativeTransactions(
      asOf: CantonTimestamp,
      asOfInclusive: Boolean,
      isProposal: Boolean,
      types: Seq[TopologyMapping.Code],
      filterUid: Option[NonEmpty[Seq[UniqueIdentifier]]],
      filterNamespace: Option[NonEmpty[Seq[Namespace]]],
      pagination: Option[(Option[UniqueIdentifier], Int)] = None,
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[NegativeStoredTopologyTransactions]

  def findAllTransactions(
      asOf: CantonTimestamp,
      asOfInclusive: Boolean,
      isProposal: Boolean,
      types: Seq[TopologyMapping.Code],
      filterUid: Option[NonEmpty[Seq[UniqueIdentifier]]],
      filterNamespace: Option[NonEmpty[Seq[Namespace]]],
      pagination: Option[(Option[UniqueIdentifier], Int)] = None,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[StoredTopologyTransactions[TopologyChangeOp, TopologyMapping]]

  /** Fetch all items for the given state keys in descending order
    *
    * This function is used by the batch loader. As such, we assume that the request is already
    * batched and therefore that the number of items is capped
    */
  def fetchAllDescending(
      items: Seq[StateKeyFetch]
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[GenericStoredTopologyTransactions]

  /** Updates topology transactions. The method proceeds as follows: For each mapping hash, it will
    * have optionally a serial and a set of tx hashes. The tx hashes represent proposals which must
    * be expired. The serial means that all existing transactions with the same mapping and equal or
    * lower serial must be expired.
    *
    * The mapping hash is redundant in the tx hashes, but kept together here to avoid serialization
    * issues in large batches.
    *
    * The serial accompanying the txHash is only used for efficiency purposes
    *
    * Expiring means that valid_until is set to effective time unless it has already been set.
    *
    * It adds all transactions in additions and sets valid_until to effective, if there is a
    * rejection reason or if `expireImmediately`.
    *
    * Note, the updates are idempotent and transactional, written as serializable. However, the
    * update must be called with incremental sequenced time. If the update is called twice, it must
    * be called with the same arguments.
    */
  def update(
      sequenced: SequencedTime,
      effective: EffectiveTime,
      removals: TopologyStoreDeactivations,
      additions: Seq[GenericValidatedTopologyTransaction],
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Unit]

  def bulkInsert(
      initialSnapshot: GenericStoredTopologyTransactions
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit]

  @VisibleForTesting
  protected[canton] def dumpStoreContent()(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[GenericStoredTopologyTransactions]

  /** query optimized for inspection
    *
    * @param proposals
    *   if true, query only for proposals instead of approved transaction mappings
    * @param asOfExclusiveO
    *   if exists, use this timestamp for the head state to prevent race conditions on the console
    */
  def inspect(
      proposals: Boolean,
      timeQuery: TimeQuery,
      asOfExclusiveO: Option[CantonTimestamp],
      op: Option[TopologyChangeOp],
      types: Seq[TopologyMapping.Code],
      idFilter: Option[String],
      namespaceFilter: Option[String],
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[StoredTopologyTransactions[TopologyChangeOp, TopologyMapping]]

  def inspectKnownParties(
      asOfExclusive: CantonTimestamp,
      filterParty: String,
      filterParticipant: String,
      limit: Int,
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Set[PartyId]]

  /** Finds the topology transaction that first onboarded the sequencer with ID `sequencerId`
    */
  def findFirstSequencerStateForSequencer(
      sequencerId: SequencerId
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[
    Option[StoredTopologyTransaction[TopologyChangeOp.Replace, SequencerSynchronizerState]]
  ]

  /** Finds the topology transaction that first onboarded the mediator with ID `mediatorId`
    */
  def findFirstMediatorStateForMediator(
      mediatorId: MediatorId
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[
    Option[StoredTopologyTransaction[TopologyChangeOp.Replace, MediatorSynchronizerState]]
  ]

  /** Finds the topology transaction that first onboarded the participant with ID `participantId`
    */
  def findFirstTrustCertificateForParticipant(
      participant: ParticipantId
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[
    Option[StoredTopologyTransaction[TopologyChangeOp.Replace, SynchronizerTrustCertificate]]
  ]

  /** Yields all transactions with sequenced time less than or equal to `asOfInclusive`. Sets
    * `validUntil` to `None`, if `validUntil` is strictly greater than the maximum value of
    * `validFrom`.
    */
  def findEssentialStateAtSequencedTime(
      asOfInclusive: SequencedTime,
      includeRejected: Boolean,
  )(implicit traceContext: TraceContext): Source[GenericStoredTopologyTransaction, NotUsed]

  /** Yields all transactions with sequenced time greater than `fromExclusive` and less than or
    * equal to `toInclusive`. Sets `validUntil` to `None`, if `validUntil` is strictly greater than
    * the maximum value of `validFrom`.
    */
  def findEssentialStateInInterval(
      fromExclusiveO: Option[SequencedTime],
      toInclusive: SequencedTime,
      includeRejected: Boolean,
  )(implicit traceContext: TraceContext): Source[GenericStoredTopologyTransaction, NotUsed]

  /** Yields a hash corresponding to the contents of the respective
    * [[findEssentialStateAtSequencedTime]], with `includeRejected = true`
    */
  def findEssentialStateHashAtSequencedTime(
      asOfInclusive: SequencedTime
  )(implicit materializer: Materializer, traceContext: TraceContext): FutureUnlessShutdown[Hash]

  /** Yields a hash corresponding to the contents of the respective
    * [[findEssentialStateAtSequencedTime]], with `includeRejected = true`.
    *
    * The hash includes the fields:
    *
    *   - sequenced
    *   - valid_from
    *   - valid_until
    *   - rejection_reason is not null
    *   - is_proposal
    *   - tx_hash
    *   - hash_of_signatures
    *
    * It is correct to include the hash of signatures from the persisted column, because a sequencer
    * always persists topology transactions with the protocol version of the physical synchronizer,
    * and the client recomputes the hash of signatures with the same protocol version.
    *
    * validUntil is unset if it is later than the max effective time of the snapshot, as in
    * [[findEssentialStateAtSequencedTime]].
    */
  def findEssentialStateHashAtSequencedTimeV2(
      asOfInclusive: SequencedTime
  )(implicit materializer: Materializer, traceContext: TraceContext): FutureUnlessShutdown[Hash]

  /** Checks whether the given signed topology transaction has signatures (at this point still
    * unvalidated) from signing keys, for which there aren't yet signatures in the store.
    */
  def providesAdditionalSignatures(
      transaction: GenericSignedTopologyTransaction
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Boolean] =
    findStored(CantonTimestamp.MaxValue, transaction).map(_.forall { inStore =>
      TopologyStore.providesAdditionalSignatures(transaction, inStore)
    })

  /** Filters a sequence of topology transactions, returning only those that provide additional
    * signatures not yet present in the store for unexpired proposals.
    *
    * @note
    *   Callers (e.g., the queue-based outbox) typically pre-batch transactions based on network
    *   broadcast limits (e.g., `topologyConfig.broadcastBatchSize`). I/O implementations of this
    *   method (e.g., database) should independently ensure safety (e.g., via
    *   `batchingConfig.maxItemsInBatch`).
    */
  def filterProvidesAdditionalSignatures(
      transactions: Seq[GenericSignedTopologyTransaction]
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Seq[GenericSignedTopologyTransaction]]

  /** Returns initial set of onboarding transactions that should be dispatched to the synchronizer.
    * Includes:
    *   - SynchronizerTrustCertificates for the given participantId
    *   - OwnerToKeyMappings for the given participantId
    *   - NamespaceDelegations for the participantId's namespace
    *   - The above even if they are expired.
    *   - Transactions with operation REMOVE. Excludes:
    *   - Proposals
    *   - Rejected transactions
    *   - Transactions that are not valid for synchronizerId
    */
  def findParticipantOnboardingTransactions(
      participantId: ParticipantId,
      synchronizerId: SynchronizerId,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Seq[GenericSignedTopologyTransaction]]

  /** Yields transactions with `validFrom` strictly greater than `timestampExclusive`. Excludes
    * rejected transactions and expired proposals.
    */
  def findDispatchingTransactionsAfter(
      timestampExclusive: CantonTimestamp,
      limit: Option[Int],
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[GenericStoredTopologyTransactions]

  /** Finds the last (i.e. highest id) stored transaction with `validFrom` strictly before
    * `asOfExclusive` that has the same hash as `transaction`. Excludes rejected transactions.
    */
  def findStoredForVersion(
      asOfExclusive: CantonTimestamp,
      transaction: GenericTopologyTransaction,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Option[GenericStoredTopologyTransaction]]

  /** Finds the last (i.e. highest id) stored transaction with `validFrom` strictly before
    * `asOfExclusive` that has the same hash as `transaction`.
    */
  def findStored(
      asOfExclusive: CantonTimestamp,
      transaction: GenericSignedTopologyTransaction,
      includeRejected: Boolean = false,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Option[GenericStoredTopologyTransaction]]

  /** Finds the last stored transaction for each requested hash with `validFrom` strictly before
    * `asOfExclusive`. Hashes without a matching record are omitted.
    */
  def findStoredByHashes(
      asOfExclusive: CantonTimestamp,
      hashes: Set[TxHash],
      includeRejected: Boolean = false,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Map[TxHash, GenericStoredTopologyTransaction]]

  /** Find all effective-time state changes. One EffectiveStateChange contains all positive
    * transactions which have valid_from == fromEffectiveInclusive for the new state, and all
    * positive transactions which have valid_until == fromEffectiveInclusive for the old/previous,
    * but none of those transactions which meet both criteria (transient topology changes). This
    * query does not return proposals, rejected transactions or removals.
    *
    * @param fromEffectiveInclusive
    *   If onlyAtEffective is true, look up state change for a single effective time, which should
    *   produce at most one result per mapping unique key. If onlyAtEffective is false, this defines
    *   the inclusive lower bound for effective time: lookup up all state changes for all effective
    *   times bigger than or equal to this.
    * @param filterTypes
    *   If defined, restrict the query to specific mappings.
    * @param onlyAtEffective
    *   Controls whether fromEffectiveInclusive defines a single effective time, or an inclusive
    *   lower bound for the query.
    * @return
    *   A sequence of EffectiveStateChange. Neither the sequence, nor the before/after fields in the
    *   results are ordered.
    */
  def findEffectiveStateChanges(
      fromEffectiveInclusive: CantonTimestamp,
      filterTypes: Option[NonEmpty[Seq[TopologyMapping.Code]]] = None,
      onlyAtEffective: Boolean,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Seq[EffectiveStateChange]]

  def deleteAllData()(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit]

  /** Dedups concurrent copies from the predecessor (handshake + connect paths can both trigger
    * one). The first caller runs it, and subsequent callers await the same promise. The reference
    * is cleared once the copy completes (success, failure, or shutdown) so a later caller can
    * always trigger a fresh copy — the dedup only prevents concurrent runs.
    */
  private val ongoingCopyFromPredecessor: AtomicReference[Option[PromiseUnlessShutdown[Unit]]] =
    new AtomicReference(None)

  /** Copies the topology state from an existing topology store. If two calls to this method are
    * made concurrently, only one will perform the copy, and the other will wait for the same copy
    * to complete. Should only be done if the local copy is functionally equivalent to downloading
    * the topology state from the sequencer.
    * @param sourceStore
    *   The store from which the topology state should be copied.
    */
  @tailrec
  final def copyFromPredecessorSynchronizerStore(
      sourceStore: TopologyStore[SynchronizerStore]
  )(implicit
      ev: StoreID <:< SynchronizerStore,
      errorLoggingContext: ErrorLoggingContext,
  ): FutureUnlessShutdown[Unit] = {
    val newPromise = PromiseUnlessShutdown.unsupervised[Unit]()
    val newRef = Some(newPromise)
    if (!predecessor.exists(_.psid === sourceStore.storeId.psid)) {
      ErrorUtil.invalidArgumentAsyncShutdown(
        s"source synchronizer [${sourceStore.storeId.psid}] does not match the configured predecessor [${predecessor
            .map(_.psid)}]"
      )
    } else if (ongoingCopyFromPredecessor.compareAndSet(None, newRef)) {
      errorLoggingContext.info(
        s"LSU: About to copy topology from ${sourceStore.storeId.psid.suffix}"
      )
      val work = doCopyFromPredecessorSynchronizerStore(sourceStore).map { _ =>
        errorLoggingContext.info(
          s"LSU: Done copying topology from ${sourceStore.storeId.psid.suffix}"
        )
      }
      newPromise
        .completeWithUS(
          work.thereafter(_ => ongoingCopyFromPredecessor.compareAndSet(newRef, None).discard)
        )
        .discard
      newPromise.futureUS
    } else {
      ongoingCopyFromPredecessor.get() match {
        case Some(existing) => existing.futureUS
        // if the reference is cleared, we retry the copy
        case None => copyFromPredecessorSynchronizerStore(sourceStore)
      }
    }
  }

  /** Actual implementation of copying the topology state from the predecessor synchronizer store.
    * This is separated from `copyFromPredecessorSynchronizerStore` to allow for deduplication of
    * concurrent calls to be handled in the public method, while this method can focus on the actual
    * copy logic.
    */
  protected def doCopyFromPredecessorSynchronizerStore(
      sourceStore: TopologyStore[SynchronizerStore]
  )(implicit
      ev: StoreID <:< SynchronizerStore,
      errorLoggingContext: ErrorLoggingContext,
  ): FutureUnlessShutdown[Unit]

  /** Finds the effective topology transactions with an effective time up to including
    * `toInclusive`. In other words, the topology transactions that are effective as of
    * `toInclusive.immediateSuccessor`.
    *
    * @param fromExclusive
    *   the exclusive lower bound for the `validFrom` of the returned topology transaction. All
    *   topology transaction up to this effective have been successfully processed before. Can be
    *   set to `CantonTimestamp.MinValue` if no transaction has been processed before. This
    *   parameter is used by crash recovery to not re-process previously processed transactions
    *   again.
    * @param toInclusive
    *   the effective time of the node's onboarding transaction
    * @param filterTypes
    *   the type of topology transactions that should be included in the result
    */
  def findEffectiveStateChangesAtTopologyInit(
      fromExclusive: EffectiveTime,
      toInclusive: EffectiveTime,
      filterTypes: Option[NonEmpty[Seq[TopologyMapping.Code]]],
  )(implicit
      traceContext: TraceContext
  ): Source[PositiveStoredTopologyTransaction, NotUsed]
}

object TopologyStore {

  type TopologyStoreDeactivations =
    Map[MappingHash, (Option[PositiveInt], Set[TxHash])]

  sealed trait Change extends Product with Serializable {
    def sequenced: SequencedTime
    def validFrom: EffectiveTime
  }

  object Change {
    final case class Other(sequenced: SequencedTime, validFrom: EffectiveTime) extends Change

    def selectChange(tx: GenericStoredTopologyTransaction): Change =
      Change.Other(tx.sequenced, tx.validFrom)
  }

  def create[StoreID <: TopologyStoreId](
      storeId: StoreID,
      storage: Storage,
      indexedStringStore: IndexedStringStore,
      predecessor: Option[SynchronizerPredecessor],
      protocolVersion: ProtocolVersion,
      timeouts: ProcessingTimeout,
      batchingConfig: BatchingConfig,
      loggerFactory: NamedLoggerFactory,
  )(implicit
      ec: ExecutionContext,
      traceContext: TraceContext,
  ): FutureUnlessShutdown[TopologyStore[StoreID]] =
    IndexedTopologyStoreId.indexed(indexedStringStore)(storeId).map { storeIndex =>
      val storeLoggerFactory = loggerFactory.append("store", storeId.toString)
      storage match {
        case _: MemoryStorage =>
          new InMemoryTopologyStore(
            storeId,
            predecessor,
            protocolVersion,
            storeLoggerFactory,
            timeouts,
          )
        case dbStorage: DbStorage =>
          new DbTopologyStore(
            dbStorage,
            storeId,
            storeIndex,
            predecessor,
            protocolVersion,
            timeouts,
            batchingConfig,
            storeLoggerFactory,
          )
      }
    }

  lazy val initialParticipantDispatchingSet: NonEmpty[Set[TopologyMapping.Code]] = NonEmpty(
    Set,
    TopologyMapping.Code.SynchronizerTrustCertificate,
    TopologyMapping.Code.OwnerToKeyMapping,
    TopologyMapping.Code.NamespaceDelegation,
  )

  def filterInitialParticipantDispatchingTransactions(
      participantId: ParticipantId,
      synchronizerId: SynchronizerId,
      transactions: Seq[GenericSignedTopologyTransaction],
  ): Seq[GenericSignedTopologyTransaction] =
    transactions.filter { signedTx =>
      initialParticipantDispatchingSet.contains(signedTx.mapping.code) &&
      signedTx.mapping.maybeUid.forall(_ === participantId.uid) &&
      signedTx.mapping.namespace === participantId.namespace &&
      signedTx.mapping.restrictedToSynchronizer.forall(_ === synchronizerId)
    }

  /** Best-effort ordering key for initial participant onboarding transactions: namespace
    * delegations (root certificates first), then the owner-to-key mapping, then the synchronizer
    * trust certificate.
    */
  def initialParticipantDispatchingOrder(signedTx: GenericSignedTopologyTransaction): Int =
    signedTx.mapping.code match {
      case TopologyMapping.Code.NamespaceDelegation =>
        if (NamespaceDelegation.isRootCertificate(signedTx)) 0 else 1
      case TopologyMapping.Code.OwnerToKeyMapping => 2
      case TopologyMapping.Code.SynchronizerTrustCertificate => 3
      case _ => 4
    }

  /** Checks that the given transactions form a valid initial participant onboarding set: only
    * onboarding mappings, exactly one owner-to-key mapping (holding a signing and an encryption
    * key) and exactly one synchronizer trust certificate.
    */
  def validateInitialParticipantDispatchingTransactions(
      participantId: ParticipantId,
      transactions: Seq[GenericSignedTopologyTransaction],
  ): Either[String, Unit] = {
    val mappings = transactions.map(_.mapping)

    // a mapping is expected only if it is an onboarding mapping for this participant
    val unexpected = mappings.filterNot { m =>
      initialParticipantDispatchingSet.contains(m.code) &&
      m.maybeUid.forall(_ === participantId.uid) &&
      m.namespace === participantId.namespace
    }
    val ownerToKeyMappings = mappings.collect { case otk @ OwnerToKeyMapping(`participantId`, _) =>
      otk
    }
    val providedKeys = ownerToKeyMappings.flatMap(_.keys)
    val trustCertificates = mappings.collect { case cert: SynchronizerTrustCertificate => cert }

    for {
      _ <- Either.cond(
        unexpected.isEmpty,
        (),
        s"Onboarding transactions contain unexpected mappings (only ${initialParticipantDispatchingSet
            .mkString(", ")} are allowed): ${unexpected.mkString(", ")}",
      )
      _ <- Either.cond(
        ownerToKeyMappings.sizeCompare(1) === 0,
        (),
        s"Onboarding transactions must contain exactly one owner-to-key mapping for the participant, found ${ownerToKeyMappings.size}",
      )
      _ <- Either.cond(
        trustCertificates.sizeCompare(1) === 0,
        (),
        s"Onboarding transactions must contain exactly one synchronizer trust certificate, found ${trustCertificates.size}",
      )
      _ <- Either.cond(
        providedKeys.exists(_.isEncryption),
        (),
        "Onboarding transactions do not contain a valid encryption key for the participant",
      )
      _ <- Either.cond(
        providedKeys.exists(_.isSigning),
        (),
        "Onboarding transactions do not contain a valid signing key for the participant",
      )
    } yield ()
  }

  /** convenience method waiting until the last eligible transaction inserted into the source store
    * has been dispatched successfully to the target synchronizer
    */
  def awaitTxObserved(
      client: SynchronizerTopologyClient,
      transaction: GenericSignedTopologyTransaction,
      target: TopologyStore[?],
      timeout: Duration,
  )(implicit
      traceContext: TraceContext,
      executionContext: ExecutionContext,
  ): FutureUnlessShutdown[Boolean] =
    client.awaitUS(
      // we know that the transaction is stored and effective once we find it in the target
      // synchronizer store and once the effective time (valid from) is smaller than the client timestamp
      sp =>
        target
          .findStored(sp.timestamp, transaction, includeRejected = true)
          .map(_.nonEmpty),
      timeout,
    )

  final case class EffectiveStateChange(
      effectiveTime: EffectiveTime,
      sequencedTime: SequencedTime,
      before: PositiveStoredTopologyTransactions,
      after: PositiveStoredTopologyTransactions,
  )

  /** determine valid parties within the given mappings (requires ptp and stc) */
  private[store] def determineValidParties(
      mappings: Seq[TopologyMapping],
      filterParty: String,
      filterParticipant: String,
      limit: Int,
  ): Set[PartyId] = {
    val (filterPartyIdentifier, filterPartyNamespaceO) =
      UniqueIdentifier.splitFilter(filterParty)
    val (
      filterParticipantIdentifier,
      filterParticipantNamespaceO,
    ) = UniqueIdentifier.splitFilter(filterParticipant)

    val validParties = mappings.view
      .collect {
        case ptp: PartyToParticipant => (ptp.partyId, ptp.participantIds)
        case cert: SynchronizerTrustCertificate =>
          (cert.participantId.adminParty, Seq(cert.participantId))
      }
      .filter { case (partyId, participants) =>
        lazy val matchesPartyFilter =
          partyId.uid.matchesFilters(filterPartyIdentifier, filterPartyNamespaceO)
        lazy val matchesParticipantFilter = participants.exists(
          _.uid.matchesFilters(filterParticipantIdentifier, filterParticipantNamespaceO)
        )

        (filterParty.isEmpty || matchesPartyFilter) && (filterParticipant.isEmpty || matchesParticipantFilter)
      }
      .map { case (partyId, _) => partyId }
      // use LinkedHashSet so that in the end we can return a result that is limited and stable, based on the order
      // of appearance in mappings
      .to(mutable.LinkedHashSet)
    validParties.take(limit).toSet
  }

  /** Data type to instruct state fetching
    *
    * @param identifier
    *   the identifier if we are fetching by uid, empty for NSD and DND
    * @param validUntilCutoff
    *   fetch all state changes which are relevant starting from validUntilCutOff (including) until
    *   infinity
    */
  final case class StateKeyFetch(
      code: TopologyMapping.Code,
      namespace: Namespace,
      identifier: Option[String185],
      validUntilCutoff: EffectiveTime,
  ) extends PrettyPrintingFromCompanion {
    override def prettyCompanion: PrettyPrintingCompanion[StateKeyFetch] = StateKeyFetch
  }
  object StateKeyFetch extends PrettyPrintingCompanion[StateKeyFetch] {

    override val pretty: Pretty[StateKeyFetch] = prettyOfClass[StateKeyFetch](
      param("code", _.code.code.unquoted),
      param("namespace", _.namespace),
      paramIfDefined("identifier", _.identifier.map(_.str.unquoted)),
      param("cutoff", _.validUntilCutoff.value),
    )
  }

  /** Shared predicate to determine if an incoming transaction provides fresh signatures compared to
    * the currently stored transaction.
    */
  def providesAdditionalSignatures(
      incomingTx: GenericSignedTopologyTransaction,
      inStoreTx: StoredTopologyTransaction[TopologyChangeOp, TopologyMapping],
  ): Boolean =
    incomingTx.signatures
      .map(_.authorizingLongTermKey)
      .diff(inStoreTx.transaction.signatures.map(_.authorizingLongTermKey))
      .nonEmpty &&
      inStoreTx.transaction.isProposal &&
      inStoreTx.validUntil.isEmpty

}

sealed trait TimeQuery {
  def toProtoV30: adminTopoV30.BaseQuery.TimeQuery
}

object TimeQuery {
  case object HeadState extends TimeQuery {
    override def toProtoV30: adminTopoV30.BaseQuery.TimeQuery =
      adminTopoV30.BaseQuery.TimeQuery.HeadState(com.google.protobuf.empty.Empty())
  }
  final case class Snapshot(asOf: CantonTimestamp) extends TimeQuery {
    override def toProtoV30: adminTopoV30.BaseQuery.TimeQuery =
      adminTopoV30.BaseQuery.TimeQuery.Snapshot(asOf.toProtoTimestamp)
  }
  final case class Range(from: Option[CantonTimestamp], until: Option[CantonTimestamp])
      extends TimeQuery {
    override def toProtoV30: adminTopoV30.BaseQuery.TimeQuery =
      adminTopoV30.BaseQuery.TimeQuery.Range(
        adminTopoV30.BaseQuery
          .TimeRange(from.map(_.toProtoTimestamp), until.map(_.toProtoTimestamp))
      )
  }

  def fromProto(
      proto: adminTopoV30.BaseQuery.TimeQuery,
      fieldName: String,
  ): ParsingResult[TimeQuery] =
    proto match {
      case adminTopoV30.BaseQuery.TimeQuery.Empty =>
        Left(ProtoDeserializationError.FieldNotSet(fieldName))
      case adminTopoV30.BaseQuery.TimeQuery.Snapshot(value) =>
        CantonTimestamp
          .fromProtoTimestamp(AlwaysValidation, "snapshot", value)
          .map(Snapshot.apply)
      case adminTopoV30.BaseQuery.TimeQuery.HeadState(_) => Right(HeadState)
      case adminTopoV30.BaseQuery.TimeQuery.Range(value) =>
        for {
          fromO <- value.from.traverse(
            CantonTimestamp.fromProtoTimestamp(AlwaysValidation, "from", _)
          )
          toO <- value.until.traverse(
            CantonTimestamp.fromProtoTimestamp(AlwaysValidation, "until", _)
          )
        } yield Range(fromO, toO)
    }
}

object UnknownOrUnvettedPackages {

  val empty: UnknownOrUnvettedPackages = UnknownOrUnvettedPackages(Map.empty, Map.empty)

  implicit val monoid: Monoid[UnknownOrUnvettedPackages] =
    new Monoid[UnknownOrUnvettedPackages] {
      override def empty: UnknownOrUnvettedPackages = UnknownOrUnvettedPackages.empty
      override def combine(
          x: UnknownOrUnvettedPackages,
          y: UnknownOrUnvettedPackages,
      ): UnknownOrUnvettedPackages =
        UnknownOrUnvettedPackages(
          unknown = MapsUtil.mergeMapsOfSets(x.unknown, y.unknown),
          unvetted = MapsUtil.mergeMapsOfSets(x.unvetted, y.unvetted),
        )

    }

  def unvetted(
      participantId: ParticipantId,
      packageIds: Set[PackageId],
  ): UnknownOrUnvettedPackages =
    if (packageIds.isEmpty) empty else empty.copy(unvetted = Map(participantId -> packageIds))
}

final case class UnknownOrUnvettedPackages(
    unknown: Map[ParticipantId, Set[PackageId]],
    unvetted: Map[ParticipantId, Set[PackageId]],
) {
  def isEmpty: Boolean = unknown.isEmpty && unvetted.isEmpty
  def unknownOrUnvetted: Map[ParticipantId, Set[PackageId]] =
    MapsUtil.mergeMapsOfSets(unknown, unvetted)
}

/** Wrapper for resolved packages and their dependencies
  *
  * @param mainPackageIds
  *   Requested packages to-be-resolved
  * @param mainPackageAndDependencyIds
  *   all dependencies of packages in `mainPackages`, including the packages in `mainPackages`
  *   themselves
  */
final case class ResolvedPackagesAndDependencies(
    mainPackageIds: Set[PackageId],
    mainPackageAndDependencyIds: Set[PackageId],
)

object ResolvedPackagesAndDependencies {
  val empty: ResolvedPackagesAndDependencies = ResolvedPackagesAndDependencies(Set.empty, Set.empty)
}

trait PackageDependencyResolver {

  /** Checks whether all provided packages are known to the participant. If some are not, a Left is
    * returned with the participant and the set of unknown packages. If all packages are known, a
    * Right is returned with the requested packages and all their direct and transitive
    * dependencies.
    */
  def resolvePackagesAndDependencies(packages: Set[PackageId])(implicit
      traceContext: TraceContext
  ): Either[(ParticipantId, Set[PackageId]), ResolvedPackagesAndDependencies]
}

object NoPackageDependencies extends PackageDependencyResolver {
  override def resolvePackagesAndDependencies(packages: Set[PackageId])(implicit
      traceContext: TraceContext
  ): Either[(ParticipantId, Set[PackageId]), ResolvedPackagesAndDependencies] = Right(
    ResolvedPackagesAndDependencies.empty
  )
}
