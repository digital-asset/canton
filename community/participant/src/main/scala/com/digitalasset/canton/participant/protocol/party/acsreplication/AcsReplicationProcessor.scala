// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol.party.acsreplication

import cats.data.EitherT
import cats.syntax.eq.*
import com.digitalasset.canton.concurrent.FutureSupervisor
import com.digitalasset.canton.config.RequireTypes.NonNegativeLong
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{FutureUnlessShutdown, LifeCycle}
import com.digitalasset.canton.participant.admin.party.AcsReplicationTestInterceptor
import com.digitalasset.canton.participant.protocol.party.PartyReplicationProcessorStore
import com.digitalasset.canton.participant.store
import com.digitalasset.canton.sequencing.client.channel.SequencerChannelProtocolProcessor
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.{EitherTUtil, FutureUnlessShutdownUtil, SimpleExecutionQueue}
import com.google.common.annotations.VisibleForTesting

import scala.util.chaining.scalaUtilChainingOps

trait AcsReplicationProcessor extends SequencerChannelProtocolProcessor {
  def replicatedContractsCount: NonNegativeLong

  protected def name: String
  protected def futureSupervisor: FutureSupervisor
  protected def exitOnFatalFailures: Boolean

  protected def hasEndOfACSBeenReached: Boolean

  protected def isChannelOpenForCommunication: Boolean = isChannelConnected && !hasChannelCompleted

  protected def processorStore: PartyReplicationProcessorStore

  protected val executionQueue = new SimpleExecutionQueue(
    name,
    futureSupervisor,
    timeouts,
    loggerFactory,
    crashOnFailure = exitOnFatalFailures,
  )

  @VisibleForTesting
  private[party] def isExecutionQueueEmpty: Boolean = executionQueue.isEmpty

  protected def testOnlyInterceptor: AcsReplicationTestInterceptor

  protected def replicationProgressState: store.AcsReplicationProgress
  protected def onError: String => Unit
  protected def onDisconnect: (String, TraceContext) => Unit

  /** Single point of entry for progress monitoring and advancing party replication.
    */
  def progressAcsReplication()(implicit traceContext: TraceContext): Unit

  /** Ends the processor's channel endpoint, so that the processor can be discarded and the ACS
    * replication restarted with a new processor.
    *
    * The channel is ended with an error rather than a completion, so that the SP still reconnects
    * even if it has sent all ACS.
    */
  def abort(reason: String)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Unit] =
    if (hasChannelEndpoint) {
      logger.info(s"Aborting ACS replication processor: $reason")
      sendError(s"aborted: $reason")
    } else EitherTUtil.unitUS

  /** Whether the channel is disconnected, or has been disconnected since the specified disconnect
    * count was observed. Operations racing with a disconnect are expected to fail, for example
    * because the disconnect has reset the processor store or the channel endpoint, and ACS
    * replication resumes upon reconnect.
    */
  private def hasBeenDisconnectedSince(disconnectCountAtStart: Long): Boolean =
    hasChannelBeenDisconnected || channelDisconnectCount =!= disconnectCountAtStart

  /** Reports an error of the specified operation to the PartyReplicator and the counter
    * participant, unless the error is due to a channel disconnect during the operation, in which
    * case the disconnect has already been reported and ACS replication resumes upon reconnect.
    */
  protected def notifyCounterParticipantAndAcsReplicatorOnError(
      code: => EitherT[FutureUnlessShutdown, String, Unit]
  )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, String, Unit] = {
    val disconnectCountAtStart = channelDisconnectCount
    code.leftSemiflatMap { error =>
      if (hasBeenDisconnectedSince(disconnectCountAtStart)) {
        logger.info(
          s"Not reporting error \"$error\" as the channel has been disconnected, and ACS replication resumes upon reconnect"
        )
        FutureUnlessShutdown.pure(error)
      } else {
        // Let the PartyReplicator know there has been an error.
        onError(error)
        // Let the counter participant know there has been an error.
        sendError(error).value.map(_ => error)
      }
    }
  }

  final protected def executeAsync(operation: String)(
      code: => EitherT[FutureUnlessShutdown, String, Unit]
  )(implicit traceContext: TraceContext): Unit = {
    val disconnectCountAtStart = channelDisconnectCount
    def logError(
        eitherT: EitherT[
          FutureUnlessShutdown,
          String,
          Unit,
        ]
    ): FutureUnlessShutdown[Unit] =
      eitherT.valueOr { err =>
        val msg = s"\"$operation\" failed with \"$err\""
        // An operation racing with a channel disconnect is expected to fail and is retried upon reconnect.
        if (hasBeenDisconnectedSince(disconnectCountAtStart))
          logger.info(s"$msg after the channel has been disconnected")
        else logger.warn(msg)
      }

    logger.debug(s"About to $operation")
    FutureUnlessShutdownUtil.doNotAwaitUnlessShutdown(
      logError(execute[Unit](operation)(code)),
      s"$operation failed",
    )
  }

  final protected def execute[T](operation: String)(
      code: => EitherT[FutureUnlessShutdown, String, T]
  )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, String, T] =
    executionQueue.executeEUS[String, T](code, operation)

  /** Whether to notify about a disconnect even though the end of the ACS has already been reached.
    */
  protected def notifyOnDisconnectAfterEndOfAcs(status: Either[String, Unit]): Boolean = false

  /** Let the PartyReplication know that the processor has gotten disconnected from the sequencer
    * channel endpoint. Only notify if the disconnect has actually triggered a transition losing the
    * endpoint and unless ACS replication has already completed (in which case the disconnect
    * happens precisely because OnPR has completed), or [[notifyOnDisconnectAfterEndOfAcs]] demands
    * a notification anyway.
    * @return
    *   true iff the channel endpoint has been lost
    */
  override def onDisconnected(status: Either[String, Unit])(implicit
      traceContext: TraceContext
  ): Boolean =
    super
      .onDisconnected(status)
      .tap { hasLostChannelEndpoint =>
        // Clear the initial contract ordinal so the TP remembers to reinitialize the SP
        // in case we reconnect. Only do so after the channel has been marked disconnected,
        // so that concurrently running tasks skip communication rather than reinitializing.
        processorStore.resetConnection()

        if (
          hasLostChannelEndpoint && (!hasEndOfACSBeenReached || notifyOnDisconnectAfterEndOfAcs(
            status
          ))
        ) {
          logger.info("Channel endpoint has been disconnected before ACS replication completion")
          onDisconnect(
            status.swap.getOrElse("Channel endpoint has been disconnected"),
            traceContext,
          )
        }
      }

  override def onClosed(): Unit = LifeCycle.close(executionQueue)(logger)
}
