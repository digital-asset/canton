// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.sequencing

import cats.syntax.either.*
import cats.syntax.eq.*
import com.daml.nameof.NameOf
import com.digitalasset.canton.concurrent.FutureSupervisor
import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.crypto.{CryptoPureApi, Hash, HashPurpose}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.discard.Implicits.*
import com.digitalasset.canton.health.ComponentHealthState
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{
  FlagCloseable,
  FutureUnlessShutdown,
  HasRunOnClosing,
  PromiseUnlessShutdown,
  RunOnClosing,
}
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.sequencing.SequencerAggregator.{
  MessageAggregationConfig,
  SequencerAggregatorError,
}
import com.digitalasset.canton.sequencing.SequencerAggregatorXImpl.EventAndOrdinal
import com.digitalasset.canton.sequencing.client.SequencerClient.SequencerTransports
import com.digitalasset.canton.sequencing.client.pool.SequencerSubscriptionPoolImpl.SubscriptionStartProvider
import com.digitalasset.canton.sequencing.protocol.{
  AggregatedSignedContent,
  Batch,
  Envelope,
  SignedContent,
}
import com.digitalasset.canton.serialization.HasCryptographicEvidence
import com.digitalasset.canton.store.SequencedEventStore.SequencedEventWithTraceContext
import com.digitalasset.canton.topology.SequencerId
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.Mutex
import com.digitalasset.canton.util.ShowUtil.*
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.nonempty.{NonEmpty, NonEmptyUtil}
import com.google.common.annotations.VisibleForTesting
import org.slf4j.event.Level

import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.{ArrayBlockingQueue, BlockingQueue}
import scala.annotation.tailrec
import scala.collection.mutable
import scala.concurrent.{ExecutionContext, blocking}

trait SequencerAggregator extends FlagCloseable with NamedLogging with SubscriptionStartProvider {

  /** Provide a new event for aggregation. The returned `Future` will complete when the
    * SequencerAggregator has reached a decision regarding this event.
    *
    * @return
    *   A Future that completes with a `Right` if the message has been accepted and passed on to the
    *   application handler, or with a `Left` if an error has occurred.
    */
  def combineAndMergeEvent(sequencerId: SequencerId, message: ConnectionSerializedEvent)(implicit
      ec: ExecutionContext,
      traceContext: TraceContext,
  ): FutureUnlessShutdown[Either[SequencerAggregatorError, Unit]]

  /** Update the configuration of the SequencerAggregator.
    *
    * May trigger the current event to be emitted to the application handler if the new
    * configuration has a lower threshold which is already reached, or the current event to be
    * aborted with an error if the new configuration makes the threshold unreachable.
    */
  def changeMessageAggregationConfig(newConfig: MessageAggregationConfig)(implicit
      traceContext: TraceContext,
      executionContext: ExecutionContext,
  ): Unit

  /** Clear the event queue. */
  def clearEventQueue(): Unit

  /** Queue containing received and not yet handled events. Used for batched processing. */
  @VisibleForTesting
  def eventQueue: BlockingQueue[SequencedSerializedEvent]

  @VisibleForTesting
  def combine(
      messages: NonEmpty[Seq[ConnectionSerializedEvent]]
  ): Either[SequencerAggregatorError, SequencedSerializedEvent]
}

class SequencerAggregatorImpl(
    postAggregationHandler: PostAggregationHandler,
    cryptoPureApi: CryptoPureApi,
    protocolVersion: ProtocolVersion,
    eventInboxSize: PositiveInt,
    val loggerFactory: NamedLoggerFactory,
    initialConfig: MessageAggregationConfig,
    updateSendTracker: Seq[SequencedEventWithTraceContext[Batch[Envelope[?]]]] => Unit,
    override val timeouts: ProcessingTimeout,
    futureSupervisor: FutureSupervisor,
) extends SequencerAggregator {

  private val lock = Mutex()

  private val configRef: AtomicReference[MessageAggregationConfig] =
    new AtomicReference[MessageAggregationConfig](initialConfig)

  private def sequencerTrustThreshold: PositiveInt = configRef.get().sequencerTrustThreshold

  private case class SequencerMessageData(
      eventBySequencer: Map[SequencerId, ConnectionSerializedEvent],
      promise: PromiseUnlessShutdown[Either[SequencerAggregatorError, SequencerId]],
  )

  private val receivedEvents: BlockingQueue[SequencedSerializedEvent] =
    new ArrayBlockingQueue[SequencedSerializedEvent](eventInboxSize.unwrap)

  private val sequenceData = mutable.TreeMap.empty[CantonTimestamp, SequencerMessageData]

  runOnClose(new RunOnClosing {
    override def name: String = "abort-pending-sequencer-aggregations"

    override def done: Boolean = sequenceData.view.values.forall(_.promise.isCompleted)

    override def run()(implicit traceContext: TraceContext): Unit =
      lock.exclusive {
        sequenceData.view.values
          .foreach(_.promise.shutdown_())
      }
  }).discard

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private var cursor: Option[CantonTimestamp] = None

  private val latestAggregatedEventRef = new AtomicReference[Option[EventAndOrdinal]](None)

  override def getLatestProcessedEventO: Option[EventAndOrdinal] = latestAggregatedEventRef.get

  @VisibleForTesting
  override val eventQueue: BlockingQueue[SequencedSerializedEvent] = receivedEvents

  override def clearEventQueue(): Unit = receivedEvents.clear()

  private def hash(message: ConnectionSerializedEvent) =
    SignedContent.hashContent(
      cryptoPureApi,
      message.signedEvent.content,
      HashPurpose.SequencedEventSignature,
    )

  override def combine(
      messages: NonEmpty[Seq[ConnectionSerializedEvent]]
  ): Either[SequencerAggregatorError, SequencedSerializedEvent] = {
    val message: ConnectionSerializedEvent = messages.head1
    val expectedMessageHash = hash(message)
    val hashes: NonEmpty[Set[Hash]] = messages.map(hash).toSet
    for {
      _ <- Either.cond(
        hashes.forall(_ === expectedMessageHash),
        (),
        SequencerAggregatorError.NotTheSameContentHash(hashes),
      )
    } yield {
      val potentiallyNonEmptyTraceContext = messages
        .find(_.traceContext =!= TraceContext.empty)
        .map(_.traceContext)
        .getOrElse(message.traceContext)

      SequencedEventWithTraceContext(
        SequencerAggregator.mergeSignatures(messages.map(_.signedEvent), protocolVersion)
      )(
        potentiallyNonEmptyTraceContext
      )
    }
  }

  private def addEventToQueue(event: SequencedSerializedEvent): Unit = {
    implicit val traceContext: TraceContext = event.traceContext
    logger.debug(
      show"Storing event in the event inbox.\n${event.signedEvent.content}"
    )

    updateSendTracker(Seq(event))

    latestAggregatedEventRef.set(Some(EventAndOrdinal.first(event)))
    if (!receivedEvents.offer(event)) {
      logger.info(
        s"Event inbox is full. Blocking sequenced event with timestamp ${event.timestamp}."
      )
      blocking {
        receivedEvents.put(event)
      }
      logger.info(
        s"Unblocked sequenced event with timestamp ${event.timestamp}."
      )
    }

    logger.debug("Signalling the application handler")
    postAggregationHandler.signalHandler(receivedEvents)
  }

  private def addEventToQueue(
      messages: NonEmpty[List[ConnectionSerializedEvent]]
  ): Either[SequencerAggregatorError, Unit] =
    combine(messages).map(addEventToQueue)

  @SuppressWarnings(Array("com.digitalasset.canton.SynchronizedFuture"))
  override def combineAndMergeEvent(sequencerId: SequencerId, message: ConnectionSerializedEvent)(
      implicit
      ec: ExecutionContext,
      traceContext: TraceContext,
  ): FutureUnlessShutdown[Either[SequencerAggregatorError, Unit]] =
    synchronizeWithClosing(NameOf.functionFullName)(
      try {
        lock.exclusive {
          if (cursor.forall(message.timestamp > _)) {
            val sequencerMessageData = updatedSequencerMessageData(sequencerId, message)
            sequenceData.put(message.timestamp, sequencerMessageData).discard

            val (nextMinimumTimestamp, nextData) =
              sequenceData.headOption.getOrElse(
                (message.timestamp, sequencerMessageData)
              ) // returns min message.timestamp

            pushDownstreamIfConsensusIsReached(nextMinimumTimestamp, nextData)

            sequencerMessageData.promise.futureUS.map(_.map(_ => ()))
          } else
            FutureUnlessShutdown.pure(Either.unit)
        }
      } catch {
        case t: Throwable =>
          logger.error("Error while combining and merging event", t)
          FutureUnlessShutdown.failed(t)
      }
    )

  private def pushDownstreamIfConsensusIsReached(
      nextMinimumTimestamp: CantonTimestamp,
      nextData: SequencerMessageData,
  ): Unit = {
    val expectedMessages = nextData.eventBySequencer

    if (expectedMessages.sizeCompare(sequencerTrustThreshold.unwrap) >= 0) {
      cursor = Some(nextMinimumTimestamp)
      sequenceData.remove(nextMinimumTimestamp).discard

      val nonEmptyMessages = NonEmptyUtil.fromUnsafe(expectedMessages)
      val messagesToCombine = nonEmptyMessages.map { case (_, event) => event }.toList
      val (sequencerIdToNotify, _) = nonEmptyMessages.head1

      nextData.promise
        .outcome_(
          addEventToQueue(messagesToCombine).map(_ => sequencerIdToNotify)
        )
    }
  }

  private def updatedSequencerMessageData(
      sequencerId: SequencerId,
      message: ConnectionSerializedEvent,
  ): SequencerMessageData = {
    implicit val traceContext: TraceContext = message.traceContext
    val promise = PromiseUnlessShutdown.supervised[Either[SequencerAggregatorError, SequencerId]](
      "replica-manager-sync-service",
      futureSupervisor,
    )
    val data =
      sequenceData.getOrElse(
        message.timestamp,
        SequencerMessageData(Map(), promise),
      )
    data.copy(eventBySequencer = data.eventBySequencer.updated(sequencerId, message))
  }

  override def changeMessageAggregationConfig(
      newConfig: MessageAggregationConfig
  )(implicit traceContext: TraceContext, executionContext: ExecutionContext): Unit =
    lock.exclusive {
      configRef.set(newConfig)
      sequenceData.headOption.foreach { case (nextMinimumTimestamp, nextData) =>
        pushDownstreamIfConsensusIsReached(
          nextMinimumTimestamp,
          nextData,
        )
      }
    }
}

object SequencerAggregator {

  /** Merges the signatures of the given signed contents. The content is taken from the first one,
    * so the caller must ensure that all of them sign the same content.
    */
  private[sequencing] def mergeSignatures[A <: HasCryptographicEvidence](
      signed: NonEmpty[Seq[SignedContent[A]]],
      protocolVersion: ProtocolVersion,
  ): AggregatedSignedContent[A] =
    AggregatedSignedContent(signed.head1.content, signed.map(_.signature), protocolVersion)

  /** @param maxNbOfContributions
    *   Maximum number of contributions that the aggregator can receive for a given event. Used to
    *   detect if the trust threshold can no longer be reached.
    */
  final case class MessageAggregationConfig(
      sequencerTrustThreshold: PositiveInt,
      maxNbOfContributions: PositiveInt,
  ) {
    require(maxNbOfContributions >= sequencerTrustThreshold)
  }

  object MessageAggregationConfig {
    def fromSequencerTransports(
        sequencerTransports: SequencerTransports
    ): MessageAggregationConfig =
      MessageAggregationConfig(
        sequencerTrustThreshold = sequencerTransports.sequencerTrustThreshold,
        maxNbOfContributions =
          sequencerTransports.sequencerTrustThreshold + sequencerTransports.sequencerLivenessMargin,
      )
  }

  sealed trait SequencerAggregatorError
      extends Product
      with Serializable
      with PrettyPrintingFromCompanion

  object SequencerAggregatorError {
    final case class NotTheSameContentHash(hashes: NonEmpty[Set[Hash]])
        extends SequencerAggregatorError {
      override def prettyCompanion: PrettyPrintingCompanion[NotTheSameContentHash] =
        NotTheSameContentHash
    }

    object NotTheSameContentHash extends PrettyPrintingCompanion[NotTheSameContentHash] {
      override protected val pretty: Pretty[NotTheSameContentHash] = prettyOfClass(
        param("hashes", _.hashes)
      )
    }

    /** Indicates an event rejected by the [[SequencerAggregator]], either because it was in the
      * minority when a threshold was reached for a given timestamp, or because it was provided late
      * (after successive events have already been aggregated) but does not match the accepted past
      * events.
      *
      * @param sequencerId
      *   Identifies the sequencer that provided the bogus event
      * @param event
      *   The rejected event
      */
    final case class BogusEvent(sequencerId: SequencerId, event: ConnectionSerializedEvent)
        extends SequencerAggregatorError {
      override def prettyCompanion: PrettyPrintingCompanion[BogusEvent] = BogusEvent
    }

    object BogusEvent extends PrettyPrintingCompanion[BogusEvent] {
      override protected val pretty: Pretty[BogusEvent] =
        prettyOfClass(param("sequencerId", _.sequencerId), param("event", _.event))
    }

    /** Indicates that the SequencerAggregator has determined that it cannot reach a threshold on
      * the current event given the disparate contributions received and the maximum number of
      * contributions expected.
      *
      * @param decided
      *   The number of contributions already received
      * @param undecided
      *   The number of contributions not yet received
      * @param largestGroup
      *   The largest group of agreeing contributions
      * @param threshold
      *   The trust threshold configured at the moment the error was raised
      */
    final case class ThresholdUnreachable(
        decided: Int,
        undecided: Int,
        largestGroup: Int,
        threshold: Int,
    ) extends SequencerAggregatorError {
      override def prettyCompanion: PrettyPrintingCompanion[ThresholdUnreachable] =
        ThresholdUnreachable
    }

    object ThresholdUnreachable extends PrettyPrintingCompanion[ThresholdUnreachable] {
      override protected val pretty: Pretty[ThresholdUnreachable] = prettyOfClass(
        param("decided", _.decided),
        param("undecided", _.undecided),
        param("largestGroup", _.largestGroup),
        param("threshold", _.threshold),
      )
    }
  }

  def create(
      useNewAggregator: Boolean,
      postAggregationHandler: PostAggregationHandler,
      cryptoPureApi: CryptoPureApi,
      protocolVersion: ProtocolVersion,
      eventInboxSize: PositiveInt,
      pastEventsCacheSize: PositiveInt,
      loggerFactory: NamedLoggerFactory,
      initialConfig: MessageAggregationConfig,
      updateSendTracker: Seq[SequencedEventWithTraceContext[Batch[Envelope[?]]]] => Unit,
      notifyNewEvent: EventAndOrdinal => Unit,
      timeouts: ProcessingTimeout,
      futureSupervisor: FutureSupervisor,
  )(implicit traceContext: TraceContext): SequencerAggregator =
    if (useNewAggregator) {
      loggerFactory.getTracedLogger(this.getClass).debug("Using new sequencer aggregator")
      new SequencerAggregatorXImpl(
        postAggregationHandler,
        cryptoPureApi,
        protocolVersion,
        eventInboxSize,
        pastEventsCacheSize,
        loggerFactory,
        initialConfig,
        updateSendTracker,
        notifyNewEvent,
        timeouts,
        futureSupervisor,
      )
    } else {
      loggerFactory.getTracedLogger(this.getClass).debug("Using old sequencer aggregator")
      new SequencerAggregatorImpl(
        postAggregationHandler,
        cryptoPureApi,
        protocolVersion,
        eventInboxSize,
        loggerFactory,
        initialConfig,
        updateSendTracker,
        timeouts,
        futureSupervisor,
      )
    }

  def aggregateHealthResult(
      healthResult: Map[SequencerId, ComponentHealthState],
      threshold: PositiveInt,
      associatedHasRunOnClosing: HasRunOnClosing,
  ): ComponentHealthState =
    NonEmpty.from(healthResult) match {
      case None => ComponentHealthState.NotInitializedState
      case Some(healthResultNE)
          if healthResult.sizeCompare(1) === 0 && threshold === PositiveInt.one =>
        // If only one sequencer ID is configured and threshold is one, forward the sequencer's health state unchanged
        // for backwards compatibility
        val (_, state) = healthResultNE.head1
        state
      case Some(_) =>
        // Healthy if at least `threshold` many sequencer connections are healthy, else
        // Degraded if at least `threshold` many sequencer connections are healthy or degraded, else
        // Failed

        val iter = healthResult.iterator

        @tailrec
        def go(
            healthyCount: Int,
            failed: Seq[SequencerId],
            degraded: Seq[SequencerId],
        ): ComponentHealthState =
          if (healthyCount >= threshold.value) ComponentHealthState.Ok()
          else if (!iter.hasNext) {
            val common =
              s"The sequencer client's healthy subscriptions count is under the configured BFT threshold (${threshold.value})."
            val failureMsg = Option.when(failed.nonEmpty)(
              s"Failed sequencer subscriptions for [${failed.sortBy(_.toProtoPrimitive).mkString(", ")}]."
            )
            val degradationMsg = Option.when(degraded.nonEmpty)(
              s"Degraded sequencer subscriptions for [${degraded.sortBy(_.toProtoPrimitive).mkString(", ")}]."
            )
            val message = Seq(Some(common), failureMsg, degradationMsg).flatten.mkString(" ")
            if (degraded.sizeIs >= threshold.value - healthyCount)
              ComponentHealthState.degraded(message)
            else
              ComponentHealthState.failed(
                message,
                // Don't log at WARN level if the sequencer client is closing
                logLevel = if (associatedHasRunOnClosing.isClosing) Level.INFO else Level.WARN,
              )
          } else {
            val (sequencerId, state) = iter.next()
            if (state.isOk) go(healthyCount + 1, failed, degraded)
            else if (state.isFailed) go(healthyCount, sequencerId +: failed, degraded)
            else go(healthyCount, failed, sequencerId +: degraded)
          }

        go(0, Seq.empty, Seq.empty)
    }
}
