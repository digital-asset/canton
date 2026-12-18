// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.topology

import cats.syntax.show.*
import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.lifecycle.UnlessShutdown.Outcome
import com.digitalasset.canton.lifecycle.{
  FlagCloseable,
  LifeCycle,
  PromiseUnlessShutdown,
  SyncCloseable,
  UnlessShutdown,
}
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.sequencing.AsyncResult
import com.digitalasset.canton.topology.transaction.SignedTopologyTransaction.GenericSignedTopologyTransaction
import com.digitalasset.canton.tracing.{TraceContext, Traced}
import com.digitalasset.canton.util.Mutex

sealed trait SynchronizerOutboxQueue extends FlagCloseable {
  def enqueue(
      txs: Seq[GenericSignedTopologyTransaction]
  )(implicit traceContext: TraceContext): AsyncResult[Unit]

  def numUnsentTransactions: Int
  def numInProcessTransactions: Int

  def dequeue(limit: PositiveInt)(implicit
      traceContext: TraceContext
  ): UnlessShutdown[Seq[GenericSignedTopologyTransaction]]

  def requeue()(implicit traceContext: TraceContext): Unit

  def completeCycle()(implicit traceContext: TraceContext): UnlessShutdown[Unit]
}

/** The [[SynchronizerOutboxQueue]] connects a [[SynchronizerTopologyManager]] and a
  * `SynchronizerOutbox`. The topology manager enqueues transactions that the synchronizer outbox
  * will pick up and send to the synchronizer to be sequenced and distributed to the nodes in the
  * synchronizer.
  *
  * On the one hand, [[com.digitalasset.canton.topology.SynchronizerOutboxQueue#enqueue]] may be
  * called at any point to add more topology transactions to the queue. On the other hand, each
  * invocation of [[com.digitalasset.canton.topology.SynchronizerOutboxQueue#dequeue]] must be
  * followed by either [[com.digitalasset.canton.topology.SynchronizerOutboxQueue#requeue]] or
  * [[com.digitalasset.canton.topology.SynchronizerOutboxQueue#completeCycle]], before
  * [[com.digitalasset.canton.topology.SynchronizerOutboxQueue#dequeue]] is called again.
  */
class SynchronizerOutboxQueueImpl(
    override val timeouts: ProcessingTimeout,
    override val loggerFactory: NamedLoggerFactory,
) extends SynchronizerOutboxQueue
    with NamedLogging {

  private val unsentQueue =
    new scala.collection.mutable.Queue[
      (Traced[GenericSignedTopologyTransaction], PromiseUnlessShutdown[Unit])
    ]
  private val inProcessQueue =
    new scala.collection.mutable.Queue[
      (Traced[GenericSignedTopologyTransaction], PromiseUnlessShutdown[Unit])
    ]
  private val lock = new Mutex()

  /** To be called by the topology manager whenever new topology transactions have been validated.
    */
  override def enqueue(
      txs: Seq[GenericSignedTopologyTransaction]
  )(implicit traceContext: TraceContext): AsyncResult[Unit] = {
    logger.trace(s"enqueuing: ${txs.map(_.hash)}")
    unlessClosing {
      (lock.exclusive {
        val p = PromiseUnlessShutdown.unsupervised[Unit]()
        unsentQueue.enqueueAll(txs.map(Traced(_) -> p)).discard
        AsyncResult(p.futureUS)
      })
    }
  }

  override def numUnsentTransactions: Int = (lock.exclusive(unsentQueue.size))
  override def numInProcessTransactions: Int = (lock.exclusive(inProcessQueue.size))

  /** Marks up to `limit` transactions as pending and returns those transactions.
    * @param limit
    *   batch size
    * @return
    *   the topology transactions that have been marked as pending.
    */
  override def dequeue(limit: PositiveInt)(implicit
      traceContext: TraceContext
  ): UnlessShutdown[Seq[GenericSignedTopologyTransaction]] =
    unlessClosing[UnlessShutdown, Seq[GenericSignedTopologyTransaction]] {
      val (txHashes, ret) = (lock.exclusive {
        val txs = unsentQueue.take(limit.value).toList
        // using the show interpolator to force the pretty instance for Traced instead of the normal toString
        val txHashes = tracedHashes(txs)
        require(
          inProcessQueue.isEmpty,
          s"tried to dequeue while pending wasn't empty: ${inProcessQueue.toSeq}",
        )
        inProcessQueue.enqueueAll(txs)
        unsentQueue.dropInPlace(limit.value)
        val ret = inProcessQueue.toSeq.map { case (Traced(tx), _) => tx }
        (txHashes, ret)
      })
      // using the show interpolator to force the pretty instance for Traced instead of the normal toString
      logger.trace(show"dequeuing: $txHashes")
      Outcome(ret)
    }

  /** Marks the currently pending transactions as unsent and adds them to the front of the queue in
    * the same order.
    */
  override def requeue()(implicit traceContext: TraceContext): Unit =
    if (!isClosing) {
      val tmpHashes = (lock.exclusive {
        // using the show interpolator to force the pretty instance for Traced instead of the normal toString
        val tmpHashes = tracedHashes(inProcessQueue)
        unsentQueue.prependAll(inProcessQueue)
        inProcessQueue.clear()
        tmpHashes
      })
      logger.trace(show"Requeued $tmpHashes")
    } else {
      logger.info("Not requeuing topology transactions due to an ongoing shutdown.")
    }

  /** Clears the currently pending transactions.
    */
  override def completeCycle()(implicit traceContext: TraceContext): UnlessShutdown[Unit] =
    unlessClosing {
      val txHashes = (
        lock.exclusive {
          inProcessQueue.foreach { case (_, promise) =>
            promise.outcome_(())
          }
          val txHashes = tracedHashes(inProcessQueue)
          // using the show interpolator to force the pretty instance for Traced instead of the normal toString
          inProcessQueue.clear()
          txHashes
        }
      )
      logger.trace(show"completeCycle $txHashes")
      UnlessShutdown.unit
    }

  private def tracedHashes(
      txs: Iterable[(Traced[GenericSignedTopologyTransaction], PromiseUnlessShutdown[Unit])]
  ) =
    txs.map(_._1.map(_.hash)).toSeq

  override protected def onClosed(): Unit = {
    val allPendingTransactions = lock.exclusive(
      inProcessQueue.removeAll() ++ unsentQueue.removeAll()
    )
    LifeCycle.close(
      SyncCloseable(
        "Aborting pending promises",
        allPendingTransactions.foreach { case (_, promise) => promise.shutdown_() },
      )
    )(logger)
  }
}

/** An implementation of queue which throws instead of doing any actual work.
  *
  * It should be used for topology managers which are forbidden to store transactions (generating
  * and signing).
  */
class ThrowingSynchronizerOutboxQueue(
    override val timeouts: ProcessingTimeout,
    override val loggerFactory: NamedLoggerFactory,
) extends SynchronizerOutboxQueue
    with NamedLogging {

  override def enqueue(txs: Seq[GenericSignedTopologyTransaction])(implicit
      traceContext: TraceContext
  ): AsyncResult[Unit] = throw new RuntimeException(
    s"No operations should be called on ${getClass.getName}"
  )

  override def numUnsentTransactions: Int = 0
  override def numInProcessTransactions: Int = 0

  override def dequeue(limit: PositiveInt)(implicit
      traceContext: TraceContext
  ): UnlessShutdown[Seq[GenericSignedTopologyTransaction]] = throw new RuntimeException(
    s"No operations should be called on ${getClass.getName}"
  )

  override def requeue()(implicit traceContext: TraceContext): Unit = throw new RuntimeException(
    s"No operations should be called on ${getClass.getName}"
  )

  override def completeCycle()(implicit traceContext: TraceContext): UnlessShutdown[Unit] =
    throw new RuntimeException(
      s"No operations should be called on ${getClass.getName}"
    )
}
