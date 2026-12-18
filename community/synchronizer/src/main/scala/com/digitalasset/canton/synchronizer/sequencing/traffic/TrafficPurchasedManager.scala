// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencing.traffic

import cats.data.EitherT
import cats.syntax.bifunctor.*
import cats.syntax.eq.*
import cats.syntax.flatMap.*
import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.caching.ScaffeineCache
import com.digitalasset.canton.caching.ScaffeineCache.TracedAsyncLoadingCache
import com.digitalasset.canton.checked
import com.digitalasset.canton.concurrent.FutureSupervisor
import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.lifecycle.*
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.sequencing.traffic.TrafficPurchased
import com.digitalasset.canton.synchronizer.metrics.SequencerMetrics
import com.digitalasset.canton.synchronizer.sequencer.store.{RegisteredMember, SequencerStore}
import com.digitalasset.canton.synchronizer.sequencer.time.LsuSequencingBounds
import com.digitalasset.canton.synchronizer.sequencer.traffic.SequencerTrafficConfig
import com.digitalasset.canton.synchronizer.sequencing.traffic.TrafficPurchasedManager.{
  PendingBalanceUpdate,
  PendingProcessing,
  PendingUpdate,
  PrePurchaseMinimumProtocolVersion,
  TrafficPurchasedAlreadyPruned,
  TrafficPurchasedForMember,
  TrafficPurchasedManagerError,
  isPrePurchaseSupported,
}
import com.digitalasset.canton.synchronizer.sequencing.traffic.store.TrafficPurchasedStore
import com.digitalasset.canton.topology.Member
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.{ErrorUtil, Mutex}
import com.digitalasset.canton.version.ProtocolVersion
import com.github.blemale.scaffeine.Scaffeine

import java.util.concurrent.atomic.AtomicReference
import scala.annotation.tailrec
import scala.collection.immutable.SortedMap
import scala.collection.mutable
import scala.concurrent.ExecutionContext

/** Manages traffic purchased entries for sequencer members. This borrows concepts from topology
  * management, in a simplified way. There is no "change delay", which has the direct consequence
  * that traffic purchased entry updates need to be processed sequentially before subsequent
  * messages read in the BlockUpdateGenerator can be processed. We also only here keep track of the
  * latest *few* balance updates for each member in memory. Older traffic states will have to be
  * fetched from the database. Traffic purchased entries can be automatically pruned from the cache
  * AND the store according to pruningRetentionWindow.
  */
class TrafficPurchasedManager(
    val store: TrafficPurchasedStore,
    sequencerStore: SequencerStore,
    trafficConfig: SequencerTrafficConfig,
    futureSupervisor: FutureSupervisor,
    sequencerMetrics: SequencerMetrics,
    override protected val timeouts: ProcessingTimeout,
    lsuSequencingBounds: Option[LsuSequencingBounds],
    protocolVersion: ProtocolVersion,
    override protected val loggerFactory: NamedLoggerFactory,
)(implicit executionContext: ExecutionContext)
    extends NamedLogging
    with FlagCloseable
    with HasCloseContext {

  private val lock = new Mutex()
  private val lastUpdateAt: AtomicReference[Option[CantonTimestamp]] =
    new AtomicReference[Option[CantonTimestamp]](None)
  private val pendingBalanceUpdates = new mutable.PriorityQueue[PendingUpdate]()(
    // Reverse because higher timestamp means "younger", and we want to dequeue from oldest to youngest
    Ordering.by[PendingUpdate, CantonTimestamp](_.lastSeen).reverse
  )
  // Holds a timestamp, signalled externally, before which it is safe to prune traffic purchased entries.
  // If empty, we cannot prune.
  private val safeToPruneBeforeExclusive = new AtomicReference[Option[CantonTimestamp]](None)

  // Holds the result of the current auto pruning processing, if any
  private val autoPruningPromise = new AtomicReference[Option[PromiseUnlessShutdown[Unit]]](None)

  // Async caffeine cache holding the last few balance updates for each member
  private val trafficPurchased
      : TracedAsyncLoadingCache[FutureUnlessShutdown, Member, TrafficPurchasedForMember] =
    ScaffeineCache.buildTracedAsync[FutureUnlessShutdown, Member, TrafficPurchasedForMember](
      Scaffeine()
        // Automatically cleans up inactive members from the cache
        .expireAfterAccess(trafficConfig.pruningRetentionWindow.asFiniteApproximation)
        .maximumSize(trafficConfig.maximumTrafficPurchasedCacheSize.value.toLong),
      loader = implicit traceContext =>
        store
          .lookup(_)
          .map(balances =>
            TrafficPurchasedForMember(SortedMap(balances.map(b => b.sequencingTimestamp -> b)*))
          ),
      metrics = Some(sequencerMetrics.trafficControl.purchaseCache),
    )(logger, "trafficPurchased")

  lazy val subscription = new SequencerTrafficControlSubscriber(this, loggerFactory)

  /** Initializes the traffic manager lastUpdateAt with the initial timestamp from the store if it's
    * not already set. Call before using the manager.
    */
  def initialize(implicit tc: TraceContext): FutureUnlessShutdown[Unit] =
    store.getInitialTimestamp.map {
      case Some(initialTs) =>
        logger.debug(s"Initializing manager with $initialTs from store")
        if (lastUpdateAt.compareAndSet(None, Some(initialTs)))
          logger.debug(
            s"Traffic balance manager 'lastUpdateAt' initialized with $initialTs from store"
          )
        else
          ErrorUtil.invalidState("Manager was initialized more than once.")
      case _ =>
        logger.debug("No initial timestamp found in traffic purchased entry store")
    }

  /** Timestamp of the last update made to the manager
    */
  def maxTsO: Option[CantonTimestamp] = lastUpdateAt.get()

  /** Notify this class that the provided timestamp has been observed by the sequencer client.
    * Together with [[addTrafficPurchased]], this method is expected to be called sequentially with
    * increasing timestamps.
    */
  def tick(
      timestamp: CantonTimestamp
  )(implicit tc: TraceContext): Unit =
    updateAndCompletePendingUpdates(timestamp)

  /** Add a new traffic purchased entry to the store and the cache. TrafficPurchased with a serial
    * less or equal to the most recent one will be ignored. Together with [[tick]], this method
    * expects to be called sequentially with balances in increasing order of sequencingTimestamp.
    * This method MUST NOT be called concurrently.
    */
  def addTrafficPurchased(
      balance: TrafficPurchased
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = {
    logger.debug(s"Updating traffic purchased entry: $balance")
    for {
      registeredMemberO <- sequencerStore.lookupMember(balance.member)
      // Registering a member that is only onboarding requires a protocol version whose sequencer snapshot
      // can represent it (PV37 and above). Below that, drop the purchase instead of registering the member:
      // the v30 snapshot would encode the onboarding member as disabled, which would corrupt the state of
      // any sequencer subsequently onboarded from this one.
      // Sequenced purchases are not expected to reach this branch: a TrafficPurchase is only valid if signed
      // by a threshold of sequencers, and below PV37 an honest sequencer only signs purchases for members it
      // knows as registered. So it would take a quorum of malicious sequencers to get here (the recipient
      // check at sequencing time helps, but is not a guarantee since a malicious node can drop the recipient).
      // This branch therefore only guards against a broken invariant.
      _ <-
        if (registeredMemberO.isEmpty && !isPrePurchaseSupported(protocolVersion)) {
          logger.warn(
            s"Ignoring traffic purchased entry $balance for '${balance.member}': the member is not" +
              s" registered on the synchronizer, and purchasing traffic for members that are not yet" +
              s" registered requires protocol version $PrePurchaseMinimumProtocolVersion or higher (this synchronizer" +
              s" runs protocol version $protocolVersion)."
          )
          FutureUnlessShutdown.unit
        } else applyTrafficPurchased(balance, registeredMemberO)
    } yield updateAndCompletePendingUpdates(balance.sequencingTimestamp)
  }

  private def applyTrafficPurchased(
      balance: TrafficPurchased,
      registeredMemberO: Option[RegisteredMember],
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] =
    for {
      balances <- trafficPurchased.compute(
        balance.member,
        (_, oldBalanceO) => {
          val newBalance = oldBalanceO match {
            case Some(balanceForMember) =>
              val TrafficPurchasedForMember(existingTrafficPurchased, _) = balanceForMember
              if (existingTrafficPurchased.values.maxOption.forall(_.serial < balance.serial)) {
                logger.trace(s"Updating with new balance: $balance")
                balanceForMember.copy(
                  trafficPurchasedMap = existingTrafficPurchased
                    // Limit how many balances we keep in memory
                    // trafficPurchasedCacheSizePerMember is a PositiveInt so this will be 0 at the lowest
                    .takeRight(
                      checked(trafficConfig.trafficPurchasedCacheSizePerMember.value - 1)
                    ) + (balance.sequencingTimestamp -> balance)
                )
              } else {
                logger.debug(
                  s"Ignoring outdated traffic purchased entry update: $balance, existing balances are ${existingTrafficPurchased.values}"
                )
                balanceForMember
              }
            case None =>
              TrafficPurchasedForMember(SortedMap(balance.sequencingTimestamp -> balance))
          }
          FutureUnlessShutdown.pure(newBalance)
        },
      )
      // Only insert in the store if the last balance in the cache is indeed the new one - this allows to reuse whatever
      // checks the cache logic above performed
      shouldInsert = balances.trafficPurchasedMap.lastOption.forall { case (_, cachedBalance) =>
        cachedBalance === balance
      }
      _ <-
        if (shouldInsert)
          // Traffic can be purchased for a member that is not yet onboarded, so register it if necessary
          registeredMemberO
            .fold[FutureUnlessShutdown[Unit]] {
              logger.info(s"Registering '${balance.member}' as `Onboarding` member")
              sequencerStore
                .registerOnboardingMember(balance.member, balance.sequencingTimestamp)
                .map(_ => ())
            }(_ => FutureUnlessShutdown.unit)
            .flatMap(_ => store.store(balance))
        else FutureUnlessShutdown.unit
    } yield {
      // Increment the metrics
      sequencerMetrics.trafficControl.balanceUpdateProcessed.inc()
      sequencerMetrics.trafficControl.trafficConsumption
        .extraTrafficPurchased(MetricsContext("member" -> balance.member.toString))
        .updateValue(balance.extraTrafficPurchased.value)
    }

  /** Get the balance valid at the given timestamp from the provided sorted map
    */
  private def balanceValidAt(
      balances: SortedMap[CantonTimestamp, TrafficPurchased],
      timestamp: CantonTimestamp,
  ): Option[TrafficPurchased] =
    // maxBefore is exclusive with the upper bound, therefore we consider balances effective
    // at the timestamp immediately following the sequencing timestamp
    balances.maxBefore(timestamp).map(_._2)

  /** Get the balance valid at the given timestamp from the provided seq
    */
  private def balanceValidAt(
      balances: Seq[TrafficPurchased],
      timestamp: CantonTimestamp,
  ): Option[TrafficPurchased] =
    balanceValidAt(SortedMap.from(balances.map(b => b.sequencingTimestamp -> b)), timestamp)

  /** Return the balance at a given timestamp, going to the DB if necessary. If the balance cannot
    * be found in the DB despite having at least one balance persisted, return an error, as it means
    * the balance at that timestamp must have been pruned.
    */
  private def getBalanceAt(member: Member, timestamp: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficPurchasedManagerError, Option[TrafficPurchased]] =
    EitherT
      .liftF[FutureUnlessShutdown, TrafficPurchasedManagerError, TrafficPurchasedForMember](
        trafficPurchased.get(member)
      )
      .flatMap {
        // We've got *some* balance in the cache
        case TrafficPurchasedForMember(balances, _) =>
          // See if we have the requested timestamp
          balanceValidAt(balances, timestamp) match {
            case Some(value) =>
              EitherT.rightT[FutureUnlessShutdown, TrafficPurchasedManagerError](Option(value))
            // If not, load balances from the DB
            // Note that the caffeine cache would have loaded the balances if the cache was empty for that member.
            // But because we don't keep all balances in the cache, if the cacne is not empty, we won't reload from the DB,
            // and we might not have all the values in the cache. So to be sure, we explicitly get all balances from the DB.
            // If this happen too frequently, one should consider increasing the trafficPurchasedCacheSizePerMember config value.
            case _ =>
              sequencerMetrics.trafficControl.balanceCacheMissesForTimestamp.inc()
              EitherT
                .liftF[FutureUnlessShutdown, TrafficPurchasedManagerError, Seq[TrafficPurchased]](
                  store.lookup(member)
                )
                .map(balanceValidAt(_, timestamp))
                .flatMap {
                  // If we can't find the balance in the DB, and the timestamp we're asking is older than safeToPruneBeforeExclusive,
                  // return an error, because the balance may have been pruned.
                  case None if safeToPruneBeforeExclusive.get().exists(timestamp < _) =>
                    EitherT
                      .leftT[FutureUnlessShutdown, Option[TrafficPurchased]](
                        TrafficPurchasedAlreadyPruned(member, timestamp)
                      )
                      .leftWiden[TrafficPurchasedManagerError]
                  // Otherwise return the balance as is
                  case balance =>
                    EitherT.rightT[FutureUnlessShutdown, TrafficPurchasedManagerError](balance)

                }
          }
      }

  /** Update [[lastUpdatedAt]], and complete pending updates for which we now have the valid
    * balance.
    * @param timestamp
    *   timestamp of the last update
    */
  private def updateAndCompletePendingUpdates(
      timestamp: CantonTimestamp
  )(implicit traceContext: TraceContext): Unit = {
    val prev = lastUpdateAt.getAndUpdate {
      // only update if preserves monotonicity
      case previous if previous.forall(_ <= timestamp) =>
        logger.trace(s"Updating lastUpdatedAt to $timestamp")
        Some(timestamp)
      case previous =>
        logger.trace(s"Ignoring out of order update to $timestamp for lastUpdatedAt")
        previous
    }

    prev match {
      case previous if previous.forall(_ <= timestamp) => {
        lock.exclusive {
          logger.trace(s"Dequeueing pending balances up until $timestamp")
          dequeueUntil(timestamp).foreach {
            case update: PendingBalanceUpdate =>
              logger.trace(s"Providing balance update at timestamp ${update.desired}")
              update.promise
                .completeWithUS(getBalanceAt(update.member, update.desired).value)
                .discard
            case PendingProcessing(_, promise) => promise.outcome_(())
          }
        }
      }
      case _ if lsuSequencingBounds.exists(_.upgradeTime >= timestamp) =>
        logger.debug(
          s"Ignoring out of order update at $timestamp, because it's before or at the LSU upgrade time."
        )
      case _ =>
        ErrorUtil.invalidState(
          s"Received an update out of order: Update = $timestamp. Previous timestamp was $prev"
        )
    }
  }

  private def dequeueUntil(timestamp: CantonTimestamp): List[PendingUpdate] = {
    @tailrec
    def go(acc: List[PendingUpdate]): List[PendingUpdate] =
      if (pendingBalanceUpdates.headOption.exists(_.lastSeen <= timestamp))
        go(pendingBalanceUpdates.dequeue() +: acc)
      else
        acc
    go(List.empty)
  }

  /** Return the latest known balance for the given member.
    */
  def getLatestKnownBalance(member: Member)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Option[TrafficPurchased]] =
    trafficPurchased.get(member).map(_.trafficPurchasedMap.values.lastOption)

  /** Return the traffic purchased entry valid at the given timestamp for the given member.
    * TrafficPurchased are cached in this class, according to the cache size defined in
    * trafficConfig. Requesting balances for timestamps outside of the cache will trigger a lookup
    * in the database. The balances in this class are updated after they've been processed and
    * validated by the sequencer client, however they can be queried on the sequencer read path. To
    * avoid providing incorrect balance values while balance updates are "in-flight" (as in being
    * processed by the sequencer client), the parameter lastSeen0 can be provided. This parameter
    * indicates to the function the youngest timestamp for which the caller thinks a balance update
    * might have been sequenced. This allows this function to compare this timestamp with the
    * internal state, and if necessary, wait for the potential update before providing the balance.
    * Note that if requesting a traffic purchased entry at a timestamp that has already been pruned,
    * the function will return an error.
    * @param member
    *   member to request the traffic purchased entry for
    * @param desired
    *   the timestamp for which the balance is requested
    * @param lastSeenO
    *   the youngest timestamp for which the caller thinks a balance update might have been
    *   sequenced
    * @param warnIfApproximate
    *   if no lastSeen0 is provided, and the desired timestamp is more recent than the last update,
    *   a warning will be logged if this is true
    * @return
    *   the traffic purchased entry valid at the given timestamp for the given member, or empty if
    *   no balance exists for that member
    */
  def getTrafficPurchasedAt(
      member: Member,
      desired: CantonTimestamp,
      lastSeenO: Option[CantonTimestamp] = None,
      warnIfApproximate: Boolean = true,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficPurchasedManagerError, Option[TrafficPurchased]] = {
    val lastUpdate = lastUpdateAt.get()
    val result = (lastUpdate, lastSeenO) match {
      // Desired timestamp is before or equal the timestamp just after last update, so the balance is correct and we can provide it immediately
      // This is correct because an update only becomes valid at the immediateSuccessor of its sequencing timestamp.
      // So if we ask for t1.immediateSuccessor, and the last update we saw was at t1, any further update will be at least at t1.immediateSuccessor, and therefore not relevant for t1.immediateSuccessor
      case (Some(lastUpdate), _)
          // the successor of `MaxValue` lies after every desired timestamp
          if lastUpdate.safeImmediateSuccessor.forall(desired <= _) =>
        getBalanceAt(member, desired)
      // Desired timestamp is after the last update, but the last seen timestamp is older than the last update.
      // This means there is no balance update in "transit" waiting to be processed, so we can safely provide the balance immediately
      case (Some(lastUpdate), Some(lastSeen)) if lastSeen <= lastUpdate =>
        getBalanceAt(member, desired)
      // Here we can't be sure there's no update in transit because no lastSeenO was provided.
      // If warnIfApproximate is true, we log a warning, but still provide the balance.
      case (lastUpdate, None) =>
        if (warnIfApproximate) {
          logger.warn(
            s"The desired timestamp $desired for $member is more recent than the last update ${lastUpdate.map(_.toString).getOrElse("N/A")}," +
              s" and no 'lastSeen' timestamp was provided. The provided balance may not be up to date if a balance update is being processed."
          )
        }
        getBalanceAt(member, desired)
      case (_, Some(lastSeen)) =>
        val promiseO = makePromiseForBalance(member, desired, lastSeen)
        promiseO.map(promise => EitherT(promise.futureUS)).getOrElse(getBalanceAt(member, desired))
    }
    result.flatTap { balance =>
      logger.trace(
        s"Providing balance for $member at $desired with lastSeen = $lastSeenO. Last update: $lastUpdate. Balance is $balance"
      )
      EitherT.pure(())
    }
  }

  private[traffic] def makePromiseForBalance(
      member: Member,
      desired: CantonTimestamp,
      lastSeen: CantonTimestamp,
  )(implicit
      traceContext: TraceContext
  ): Option[
    PromiseUnlessShutdown[Either[TrafficPurchasedManagerError, Option[TrafficPurchased]]]
  ] =
    lock.exclusive {
      // We need to check again here (specifically inside the synchronized block on pendingBalanceUpdates) if we haven't received an update between the beginning of the function and now.
      // By getting lastUpdateAt in the synchronized block we're sure that we won't be dequeueing pending updates concurrently, which could lead to dequeuing before we had a chance to enqueue this promise,
      // possibly leaving it in the queue forever if we don't receive anymore updates.
      val possiblyNewLastUpdate = lastUpdateAt.get()
      if (possiblyNewLastUpdate.exists(_ >= lastSeen)) {
        // We got the update in the meantime, so respond with the balance
        logger.trace(
          s"Got an update during getTrafficPurchasedAt that satisfies the requested timestamp. Desired = $desired, lastSeen = $lastSeen, lastUpdatedAt = $possiblyNewLastUpdate. Responding with the balance."
        )
        None
      } else {
        logger.trace(
          s"Balance for $member at $desired is not available yet. Waiting to observe an event at $lastSeen. Last update: $possiblyNewLastUpdate"
        )
        val promise = mkPromise[Either[TrafficPurchasedManagerError, Option[TrafficPurchased]]](
          s"waiting for traffic purchased entry for $member at $lastSeen, requested timestamp: $desired, last update: $possiblyNewLastUpdate",
          futureSupervisor,
        )
        val pendingUpdate = PendingBalanceUpdate(desired, lastSeen, member, promise)
        pendingBalanceUpdates.addOne(pendingUpdate).discard
        Some(promise)
      }
    }

  /** Completes once this manager has processed the sequenced events up to and including
    * `timestamp`, that is once [[tick]] or [[addTrafficPurchased]] has been called for that
    * timestamp or a later one. Completes immediately if that is already the case.
    *
    * Use this before reading state that is written while processing a traffic purchased entry, such
    * as the registration of a member for which traffic is purchased before it is registered.
    *
    * @param timestamp
    *   the sequencing timestamp to wait for
    */
  def awaitUpdatesUntil(timestamp: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Unit] =
    // Same synchronization as in makePromiseForBalance, so that the promise cannot be enqueued after
    // the update completing it has been dequeued
    lock
      .exclusive {
        Option.when(lastUpdateAt.get().forall(_ < timestamp)) {
          logger.trace(
            s"Waiting to observe an event at $timestamp. Last update: ${lastUpdateAt.get()}"
          )
          val promise = mkPromise[Unit](
            s"waiting for the traffic purchased entries until $timestamp to be processed",
            futureSupervisor,
          )
          pendingBalanceUpdates.addOne(PendingProcessing(timestamp, promise)).discard
          promise
        }
      }
      .fold(FutureUnlessShutdown.unit)(_.futureUS)

  /** Prune traffic purchased for members such as it can be queried for timestamps as old as
    * "timestamp"
    */
  def prune(
      upToExclusive: CantonTimestamp
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[String] = {
    safeToPruneBeforeExclusive.set(Some(upToExclusive))
    store.pruneBelowExclusive(upToExclusive)
  }

  override def onClosed(): Unit = {
    trafficPurchased.invalidateAll()
    trafficPurchased.cleanUp()
    autoPruningPromise.getAndSet(None).foreach(_.shutdown_())
  }
}

object TrafficPurchasedManager {

  /** Lowest protocol version that supports purchasing traffic for members that are not registered
    * yet, as its sequencer snapshot can represent onboarding members
    */
  val PrePurchaseMinimumProtocolVersion: ProtocolVersion = ProtocolVersion.v37

  def isPrePurchaseSupported(protocolVersion: ProtocolVersion): Boolean =
    protocolVersion >= PrePurchaseMinimumProtocolVersion

  sealed trait TrafficPurchasedManagerError extends Product with Serializable
  final case class TrafficPurchasedAlreadyPruned(member: Member, timestamp: CantonTimestamp)
      extends TrafficPurchasedManagerError

  /** Internal class to store traffic purchased entries per member in an in memory cache
    * @param trafficPurchasedMap
    *   traffic purchased entries, sorted by timestamp in a sorted map This allows to easily find
    *   the correct balance for a given timestamp
    * @param eligibleForPruningBefore
    *   If set, this member is eligible to be pruned for balances older than this timestamp
    */
  private final case class TrafficPurchasedForMember(
      trafficPurchasedMap: SortedMap[CantonTimestamp, TrafficPurchased],
      eligibleForPruningBefore: AtomicReference[Option[CantonTimestamp]] = new AtomicReference(None),
  )

  /** A promise to complete once the updates up to `lastSeen` have been processed */
  private sealed trait PendingUpdate extends Product with Serializable {
    def lastSeen: CantonTimestamp
  }

  /** Internal class holding a promise for a request for a balance value at a timestamp that isn't
    * available yet
    * @param desired
    *   requested timestamp
    * @param lastSeen
    *   timestamp for which to wait before delivering the balance
    * @param member
    *   member for which the balance is requested
    * @param promise
    *   promise to complete with the balance once it's available
    */
  private final case class PendingBalanceUpdate(
      desired: CantonTimestamp,
      lastSeen: CantonTimestamp,
      member: Member,
      promise: PromiseUnlessShutdown[Either[TrafficPurchasedManagerError, Option[TrafficPurchased]]],
  ) extends PendingUpdate

  /** Internal class holding a promise for a request to wait for the updates up to `lastSeen` */
  private final case class PendingProcessing(
      lastSeen: CantonTimestamp,
      promise: PromiseUnlessShutdown[Unit],
  ) extends PendingUpdate
}
