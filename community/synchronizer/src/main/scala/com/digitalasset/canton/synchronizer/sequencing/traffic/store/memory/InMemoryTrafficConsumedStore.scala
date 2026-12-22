// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencing.traffic.store.memory

import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.sequencing.traffic.TrafficConsumed
import com.digitalasset.canton.synchronizer.sequencing.traffic.store.TrafficConsumedStore
import com.digitalasset.canton.topology.Member
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.Mutex
import com.digitalasset.nonempty.NonEmpty

import scala.collection.concurrent.TrieMap
import scala.collection.immutable.SortedSet

/** In memory implementation of the traffic balance store
  */
class InMemoryTrafficConsumedStore(override protected val loggerFactory: NamedLoggerFactory)
    extends TrafficConsumedStore
    with NamedLogging {
  implicit private val trafficConsumedOrdering: Ordering[TrafficConsumed] =
    Ordering.by(_.sequencingTimestamp)
  private val trafficConsumedMap = TrieMap.empty[Member, NonEmpty[SortedSet[TrafficConsumed]]]
  private val lock = new Mutex()

  // Clearing the table can prevent memory leaks
  override def close(): Unit = trafficConsumedMap.clear()
  override def store(trafficUpdates: Seq[TrafficConsumed])(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Unit] = FutureUnlessShutdown.pure {
    trafficUpdates.foreach { trafficConsumed =>
      logger.debug(s"Storing traffic balance $trafficConsumed")
      this.trafficConsumedMap
        .updateWith(trafficConsumed.member) {
          case Some(old) => Some(old.incl(trafficConsumed))
          case None => Some(NonEmpty.mk(SortedSet, trafficConsumed))
        }
        .discard
    }
  }

  override def lookup(
      member: Member
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Seq[TrafficConsumed]] =
    FutureUnlessShutdown.pure(this.trafficConsumedMap.get(member).toList.flatten)

  override def lookupLast(member: Member)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Option[TrafficConsumed]] =
    FutureUnlessShutdown.pure(this.trafficConsumedMap.get(member).toList.flatten.lastOption)

  override def lookupLatestBeforeInclusive(timestamp: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Seq[TrafficConsumed]] = {
    import cats.syntax.functorFilter.*

    val latestBalances = trafficConsumedMap.toSeq.mapFilter { case (member, balances) =>
      val balancesByTs = balances.map(balance => balance.sequencingTimestamp -> balance).toMap
      val tsBeforeO =
        balances.forgetNE.map(_.sequencingTimestamp).maxBefore(timestamp.immediateSuccessor)
      tsBeforeO.map(ts => balancesByTs(ts))
    }

    FutureUnlessShutdown.pure(latestBalances)
  }

  def lookupLatestBeforeInclusiveForMember(member: Member, timestamp: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Option[TrafficConsumed]] = {
    val latestBalance = trafficConsumedMap.get(member).flatMap { balances =>
      val balanceByTs = balances.map(balance => balance.sequencingTimestamp -> balance).toMap
      balances.forgetNE
        .map(_.sequencingTimestamp)
        .maxBefore(timestamp.immediateSuccessor)
        .map(balanceByTs)
    }

    FutureUnlessShutdown.pure(latestBalance)
  }

  override def lookupAt(member: Member, timestamp: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Option[TrafficConsumed]] = FutureUnlessShutdown.pure {
    trafficConsumedMap.get(member).flatMap(_.find(_.sequencingTimestamp == timestamp))
  }

  override def pruneBelowExclusive(
      upToExclusive: CantonTimestamp
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[String] = FutureUnlessShutdown.pure {
    lock.exclusive {
      val pruned = this.trafficConsumedMap.keySet.map { member =>
        val before = this.trafficConsumedMap.get(member).map(_.size).getOrElse(0)
        this.trafficConsumedMap
          .updateWith(member) {
            case Some(balances) =>
              val maxBelowTimestamp =
                balances.forgetNE
                  .map(_.sequencingTimestamp)
                  .maxBefore(upToExclusive.immediateSuccessor)
              val aboveTimestamp =
                balances.filterNot(b => maxBelowTimestamp.exists(b.sequencingTimestamp < _))
              val keptConsumptions = NonEmpty.from(aboveTimestamp)
              keptConsumptions
            case None => None
          }
          .map(before - _.size)
          .getOrElse(0)
      }.sum
      s"Removed $pruned traffic consumed entries"
    }
  }

  override def deleteRecordsPastTimestamp(
      timestampExclusive: CantonTimestamp
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = {
    {
      lock.exclusive {
        trafficConsumedMap.foreach { case (member, _) =>
          trafficConsumedMap
            .updateWith(member) {
              case Some(currentBalances) =>
                NonEmpty.from(currentBalances.filter(_.sequencingTimestamp <= timestampExclusive))
              case None => None
            }
            .discard
        }
      }
    }
    FutureUnlessShutdown.unit
  }

  /** Truncates the entire traffic consumed store. To be used only on sequencer initialization to
    * clean up partial state.
    */
  override def truncate()(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] =
    FutureUnlessShutdown.pure {
      lock.exclusive {
        trafficConsumedMap.clear()
      }
    }
}
