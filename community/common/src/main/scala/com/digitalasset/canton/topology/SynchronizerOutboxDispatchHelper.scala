// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.topology

import cats.data.EitherT
import cats.syntax.eq.*
import com.digitalasset.canton.SynchronizerAlias
import com.digitalasset.canton.common.sequencer.RegisterTopologyTransactionHandle
import com.digitalasset.canton.config.TopologyConfig
import com.digitalasset.canton.crypto.SynchronizerCrypto
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{
  FlagCloseable,
  FutureUnlessShutdown,
  LifeCycle,
  RunOnClosing,
  UnlessShutdown,
}
import com.digitalasset.canton.logging.NamedLogging
import com.digitalasset.canton.logging.pretty.PrettyPrintingFromCompanion
import com.digitalasset.canton.protocol.messages.TopologyTransactionsBroadcast
import com.digitalasset.canton.topology.store.{TopologyStore, TopologyStoreId}
import com.digitalasset.canton.topology.transaction.SignedTopologyTransaction.GenericSignedTopologyTransaction
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.retry.AllExceptionRetryPolicy
import com.digitalasset.canton.util.{FutureUnlessShutdownUtil, retry}
import com.digitalasset.canton.version.ProtocolVersion

import scala.concurrent.ExecutionContext
import scala.concurrent.duration.*
import scala.util.control.NonFatal

trait SynchronizerOutboxDispatchHelper extends NamedLogging {
  protected def psid: PhysicalSynchronizerId

  protected def memberId: Member

  final protected def protocolVersion: ProtocolVersion = psid.protocolVersion

  protected def crypto: SynchronizerCrypto

  protected def topologyConfig: TopologyConfig

  /** Reports locally submitted topology transactions that were sequenced but subsequently rejected
    * during topology validation on the synchronizer. Observing a transaction in the target store
    * does not imply that it was accepted, so without this check the submitting node has no
    * indication that its own request had no effect.
    */
  protected def logRejectedTransactions(
      transactions: Seq[GenericSignedTopologyTransaction],
      targetStore: TopologyStore[TopologyStoreId.SynchronizerStore],
  )(implicit
      traceContext: TraceContext,
      executionContext: ExecutionContext,
  ): FutureUnlessShutdown[Unit] =
    targetStore
      .findStoredByHashes(
        CantonTimestamp.MaxValue,
        transactions.map(_.hash).toSet,
        includeRejected = true,
      )
      .map { storedByHash =>
        transactions.foreach { tx =>
          storedByHash
            .get(tx.hash)
            .flatMap(stored => stored.rejectionReason.map(stored -> _))
            .foreach { case (stored, reason) =>
              logger.info(
                s"Topology transaction ${topologyTransaction(tx)} submitted by $memberId was sequenced at " +
                  s"${stored.sequenced.value} but rejected by $psid during topology validation: ${reason.str}"
              )
            }
        }
      }
      .recover { case NonFatal(exception) =>
        logger.warn(
          s"Unable to inspect sequenced topology transactions submitted by $memberId on $psid for rejection reasons",
          exception,
        )
        UnlessShutdown.Outcome(())
      }

  protected def topologyTransaction(
      tx: GenericSignedTopologyTransaction
  ): PrettyPrintingFromCompanion = tx.transaction

  protected def onlyApplicable(
      transactions: Seq[GenericSignedTopologyTransaction]
  ): FutureUnlessShutdown[Seq[GenericSignedTopologyTransaction]] =
    FutureUnlessShutdown.pure(
      transactions.filter(x => x.mapping.restrictedToSynchronizer.forall(_ === psid.logical))
    )

  protected def isFailedState(response: TopologyTransactionsBroadcast.State): Boolean =
    response === TopologyTransactionsBroadcast.State.Failed

  def isExpectedState(state: TopologyTransactionsBroadcast.State): Boolean = state match {
    case TopologyTransactionsBroadcast.State.Failed => false
    case TopologyTransactionsBroadcast.State.Accepted => true
  }
}

trait StoreBasedSynchronizerOutboxDispatchHelper extends SynchronizerOutboxDispatchHelper {

  def authorizedStore: TopologyStore[TopologyStoreId.AuthorizedStore]
}

trait SynchronizerOutboxDispatch extends NamedLogging with FlagCloseable {
  this: SynchronizerOutboxDispatchHelper =>

  protected def targetStore: TopologyStore[TopologyStoreId.SynchronizerStore]
  protected def handle: RegisterTopologyTransactionHandle

  // register handle close task
  // this will ensure that the handle is closed before the outbox, aborting any retries
  runOnOrAfterClose_(new RunOnClosing {
    override def name: String = "close-handle"
    override def done: Boolean = handle.isClosing
    override def run()(implicit traceContext: TraceContext): Unit = LifeCycle.close(handle)(logger)
  })(TraceContext.empty)

  protected def notAlreadyPresent(
      transactions: Seq[GenericSignedTopologyTransaction]
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Seq[GenericSignedTopologyTransaction]] =
    targetStore.filterProvidesAdditionalSignatures(transactions)

  protected def dispatch(
      synchronizerAlias: SynchronizerAlias,
      transactions: Seq[GenericSignedTopologyTransaction],
  )(implicit
      traceContext: TraceContext,
      executionContext: ExecutionContext,
  ): EitherT[FutureUnlessShutdown, String, Seq[TopologyTransactionsBroadcast.State]] =
    if (transactions.isEmpty) EitherT.rightT(Seq.empty)
    else {
      implicit val success = retry.Success.always
      val ret = retry
        .Backoff(
          logger,
          this,
          topologyConfig.topologyTransactionObservationTimeout.retries(1.second),
          1.second,
          10.seconds,
          "push topology transaction",
        )
        .unlessShutdown(
          {
            logger.debug(
              s"Attempting to push ${transactions.size} topology transactions to $synchronizerAlias: ${transactions
                  .map(_.hash)}"
            )
            FutureUnlessShutdownUtil.logOnFailureUnlessShutdown(
              handle.submit(transactions),
              s"Pushing topology transactions to $synchronizerAlias",
            )
          },
          AllExceptionRetryPolicy,
        )
        .map { responses =>
          if (responses.sizeCompare(transactions) =!= 0) {
            logger.error(
              s"Topology request contained ${transactions.length} txs, but I received responses for ${responses.length}"
            )
          }
          logger.debug(
            s"$synchronizerAlias responded the following for the given topology transactions: $responses"
          )
          val failedResponses =
            responses.zip(transactions).collect {
              case (response, tx) if isFailedState(response) => tx
            }

          Either.cond(
            failedResponses.isEmpty,
            responses,
            s"The synchronizer $synchronizerAlias failed the following topology transactions: $failedResponses",
          )
        }
      EitherT(
        ret
      )
    }
}
