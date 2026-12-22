// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.sequencing.traffic

import cats.Monoid
import cats.data.EitherT
import cats.syntax.functorFilter.*
import com.digitalasset.base.error.Alarm
import com.digitalasset.canton.crypto.{SynchronizerCryptoClient, SynchronizerSnapshotSyncCryptoApi}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.protocol.messages.{
  DefaultOpenEnvelope,
  ProtocolMessage,
  SetTrafficPurchasedMessage,
  SignedProtocolMessage,
}
import com.digitalasset.canton.sequencing.*
import com.digitalasset.canton.sequencing.protocol.*
import com.digitalasset.canton.sequencing.traffic.TrafficControlErrors.TrafficControlError
import com.digitalasset.canton.sequencing.traffic.TrafficControlProcessor.TrafficControlSubscriber
import com.digitalasset.canton.topology.PhysicalSynchronizerId
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.{ErrorUtil, MonadUtil}
import com.digitalasset.nonempty.NonEmpty

import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.ExecutionContext

class TrafficControlProcessor(
    cryptoApi: SynchronizerCryptoClient,
    synchronizerId: PhysicalSynchronizerId,
    maxFromStoreO: => Option[CantonTimestamp],
    override protected val loggerFactory: NamedLoggerFactory,
)(implicit
    ec: ExecutionContext
) extends UnsignedProtocolEventHandler
    with NamedLogging {

  override val name: String = s"traffic-control-processor-$synchronizerId"

  private val listeners = new AtomicReference[List[TrafficControlSubscriber]](List.empty)

  def subscribe(subscriber: TrafficControlSubscriber): Unit =
    listeners.updateAndGet(subscriber :: _).discard

  override def subscriptionStartsAt(
      start: SubscriptionStart
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Unit] = {
    import SubscriptionStart.*

    val tsStartE: Either[String, CantonTimestamp] = start match {
      case FreshSubscription =>
        // Use the max timestamp from the store. If the store is empty, use a minimum value
        Right(maxFromStoreO.getOrElse(CantonTimestamp.MinValue))

      case CleanHeadResubscriptionStart(cleanPrehead) =>
        // The first processed event will be at some ts after `cleanPrehead`
        Right(cleanPrehead)

      case ReplayResubscriptionStart(firstReplayed, _) =>
        // The first processed event will be at ts `firstReplayed`
        firstReplayed.safeImmediatePredecessor
    }

    tsStartE match {
      case Left(err) =>
        ErrorUtil.invalidStateAsyncShutdown(
          s"Cannot initialize the traffic controller handler at immediate predecessor of start=$start: $err"
        )
      case Right(tsStart) =>
        logger.debug(s"Initializing traffic controller handler at start=$start with ts=$tsStart")
        notifyListenersOfTimestamp(tsStart)
        FutureUnlessShutdown.unit
    }
  }

  override def apply(
      tracedBatch: BoxedEnvelope[UnsignedEnvelopeBox, DefaultOpenEnvelope]
  ): HandlerResult =
    MonadUtil.sequentialTraverseMonoid(tracedBatch.value) { tracedEvent =>
      implicit val tracContext: TraceContext = tracedEvent.traceContext

      tracedEvent.value match {
        case Deliver(_, ts, _, _, batch, _) =>
          logger.debug(s"Processing sequenced event with timestamp $ts")

          val synchronizerEnvelopes =
            ProtocolMessage.filterSynchronizerEnvelopes(batch.envelopes, synchronizerId) {
              wrongMessages =>
                val wrongSynchronizerIds = wrongMessages.map(_.protocolMessage.psid)
                logger.error(
                  s"Received traffic purchased entry messages with wrong synchronizer ids: $wrongSynchronizerIds"
                )
            }

          HandlerResult.synchronousUnit(
            processSetTrafficPurchasedEnvelopes(ts, synchronizerEnvelopes)
          )

        case DeliverError(
              _previousTimestamp,
              ts,
              _synchronizerId,
              _messageId,
              _status,
              _trafficReceipt,
            ) =>
          notifyListenersOfTimestamp(ts)
          HandlerResult.done
      }
    }

  private def notifyListenersOfTimestamp(ts: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): Unit = {
    logger.debug(s"Notifying listeners that timestamp $ts was observed")
    listeners.get().foreach(_.observedTimestamp(ts))
  }

  private def notifyListenersOfBalanceUpdate(
      update: SetTrafficPurchasedMessage,
      sequencingTimestamp: CantonTimestamp,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Unit] = {
    logger.debug(s"Notifying listeners that balance update $update was observed")
    // Unbounded parallelism is deliberate: the subscribers are registered by the node's own
    // components, so there are only a few.
    MonadUtil.parTraverseUnbounded_(listeners.get())(
      _.trafficPurchasedUpdate(update, sequencingTimestamp)
    )
  }

  def processSetTrafficPurchasedEnvelopes(
      ts: CantonTimestamp,
      envelopes: Seq[OpenEnvelope[ProtocolMessage]],
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Unit] = {
    val trafficEnvelopes = envelopes
      .mapFilter(ProtocolMessage.select[SignedProtocolMessage[SetTrafficPurchasedMessage]])

    val listenersNotifiedF = NonEmpty.from(trafficEnvelopes) match {
      case Some(trafficEnvelopesNE) =>
        // Used to combine the `FutureUnlessShutdown[Boolean]` below by disjunction
        implicit val disjunctionBoolean: Monoid[Boolean] = Monoid.instance(false, _ || _)

        for {
          // We use the topology snapshot at the time of event sequencing to check
          // the eligible members and signatures.
          snapshot <- cryptoApi.awaitSnapshot(ts)

          listenersNotified <- MonadUtil.sequentialTraverseMonoid(trafficEnvelopesNE) { env =>
            processSetTrafficPurchased(env, snapshot, ts)
          }
        } yield listenersNotified

      case None =>
        FutureUnlessShutdown.pure(false)
    }

    for {
      listenersNotified <- listenersNotifiedF
      _ = if (!listenersNotified) notifyListenersOfTimestamp(ts)
    } yield ()
  }

  /** @return
    *   `true` if the message was a valid update and the listeners have been notified, `false`
    *   otherwise
    */
  private def processSetTrafficPurchased(
      envelope: OpenEnvelope[SignedProtocolMessage[SetTrafficPurchasedMessage]],
      snapshot: SynchronizerSnapshotSyncCryptoApi,
      sequencingTimestamp: CantonTimestamp,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Boolean] = {
    val result = for {
      _ <- validateSetTrafficPurchased(envelope, snapshot)

      signedMessage = envelope.protocolMessage
      message = signedMessage.message
      _ <- EitherT
        .liftF[FutureUnlessShutdown, TrafficControlError, Unit](
          notifyListenersOfBalanceUpdate(message, sequencingTimestamp)
        )
    } yield true

    result.valueOr { err =>
      err match {
        case _: Alarm => // already logged
        case err => logger.warn(s"Error during processing of traffic purchased entry message: $err")
      }
      false
    }
  }

  private def validateSetTrafficPurchased(
      envelope: OpenEnvelope[SignedProtocolMessage[SetTrafficPurchasedMessage]],
      snapshot: SynchronizerSnapshotSyncCryptoApi,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficControlError, Unit] = {
    val signedMessage = envelope.protocolMessage
    val signatures = signedMessage.signatures

    logger.debug(
      s"Validating message ${signedMessage.message} with ${signatures.size}" +
        s" signature${if (signatures.sizeIs > 1) "s" else ""}"
    )

    val expectedRecipients = Set(SequencersOfSynchronizer: Recipient)
    val actualRecipients = envelope.recipients.allRecipients

    for {
      // Check that the recipients contain the synchronizer sequencers
      _ <- EitherT.cond[FutureUnlessShutdown](
        expectedRecipients.subsetOf(actualRecipients),
        (),
        TrafficControlErrors.InvalidTrafficPurchasedMessage.Error(
          s"""A SetTrafficPurchased message should be addressed to all the sequencers of a synchronizer.
           |Instead, it was addressed to: $actualRecipients. Skipping it.""".stripMargin
        ): TrafficControlError,
      )

      // Check that within `signatures` we have at least `threshold` valid signatures from `sequencers`
      _ <- signedMessage
        .verifySequencerSignatures(snapshot)
        .leftMap(err =>
          TrafficControlErrors.InvalidTrafficPurchasedMessage
            .Error(err.show): TrafficControlError
        )
    } yield ()
  }
}

object TrafficControlProcessor {
  trait TrafficControlSubscriber {
    def observedTimestamp(timestamp: CantonTimestamp)(implicit
        traceContext: TraceContext
    ): Unit

    def trafficPurchasedUpdate(
        update: SetTrafficPurchasedMessage,
        sequencingTimestamp: CantonTimestamp,
    )(implicit
        traceContext: TraceContext
    ): FutureUnlessShutdown[Unit]
  }
}
