// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer

import cats.syntax.functorFilter.*
import cats.syntax.option.*
import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.crypto.SynchronizerCryptoClient
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.discard.Implicits.*
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.protocol.messages.{
  DefaultOpenEnvelope,
  LsuSequencingTestMessage,
  ProtocolMessage,
}
import com.digitalasset.canton.sequencing.*
import com.digitalasset.canton.sequencing.protocol.{Deliver, DeliverError, OpenEnvelope}
import com.digitalasset.canton.synchronizer.metrics.MediatorMetrics
import com.digitalasset.canton.synchronizer.sequencer.errors.SequencerError.InvalidLsuSequencingTestSignature
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.MonadUtil
import com.digitalasset.nonempty.NonEmpty

import scala.concurrent.ExecutionContext

/** Handle [[com.digitalasset.canton.protocol.messages.LsuSequencingTestMessage]]
  */
final class LsuSequencingTestMessageHandler(
    metrics: MediatorMetrics,
    cryptoApi: SynchronizerCryptoClient,
    override protected val loggerFactory: NamedLoggerFactory,
)(implicit
    ec: ExecutionContext
) extends UnsignedProtocolEventHandler
    with NamedLogging {
  override def name: String = "LsuTestSequencingMessagesHandler"

  private val psid = cryptoApi.psid

  override def subscriptionStartsAt(
      start: SubscriptionStart
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = FutureUnlessShutdown.unit

  override def apply(
      tracedBatch: BoxedEnvelope[UnsignedEnvelopeBox, DefaultOpenEnvelope]
  ): HandlerResult =
    MonadUtil.sequentialTraverseMonoid(tracedBatch.value) { tracedEvent =>
      implicit val tracContext: TraceContext = tracedEvent.traceContext

      tracedEvent.value match {
        case Deliver(_, ts, _, _, batch, _) =>
          logger.debug(s"Processing sequenced event with timestamp $ts")

          val lsuSequencingTestMessages = batch.envelopes.mapFilter(
            ProtocolMessage.select[LsuSequencingTestMessage]
          )

          val withCorrectPsid: Seq[OpenEnvelope[LsuSequencingTestMessage]] = ProtocolMessage
            .filterSynchronizerEnvelopes(
              lsuSequencingTestMessages,
              psid,
            ) { wrongMessages =>
              val wrongPsids = wrongMessages.map(_.protocolMessage.psid)
              logger.error(
                s"Received test lsu sequencing messages with wrong synchronizer ids: $wrongPsids"
              )
            }

          val resF = NonEmpty
            .from(withCorrectPsid)
            .fold(FutureUnlessShutdown.unit)(handleInternal(ts, _))

          // This can be processed asynchronously
          HandlerResult.asynchronousUnit(resF)

        case _: DeliverError => HandlerResult.done
      }
    }

  /** @param ts
    *   Sequencing timestamps
    * @param withCorrectPsid
    *   Open envelopes, with psid checked.
    */
  private def handleInternal(
      ts: CantonTimestamp,
      withCorrectPsid: NonEmpty[Seq[OpenEnvelope[LsuSequencingTestMessage]]],
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = for {
    snapshot <- cryptoApi.ips.awaitSnapshot(ts)
    // One signature check per envelope of the event. The number of envelopes is not capped here, so
    // the parallelism is limited, as for the other signature verifications.
    withCorrectPsidAndSignature: Seq[LsuSequencingTestMessage] <- MonadUtil
      .parTraverseFilterWithLimit(cryptoApi.pureCrypto.signatureVerificationParallelism)(
        withCorrectPsid.forgetNE
      ) { msg =>
        LsuSequencingTestMessage
          .verifySignature(cryptoApi.syncCryptoVerifier, snapshot)(msg.protocolMessage)
          .value
          .map {
            case Left(err) =>
              // This is logged on creation
              InvalidLsuSequencingTestSignature.Error(msg.protocolMessage, err).discard
              Option.empty[LsuSequencingTestMessage]
            case Right(()) => msg.protocolMessage.some
          }
      }

    // We just count the number of such messages.
    _ = withCorrectPsidAndSignature.foreach { msg =>
      val sender = msg.content.sender
      logger.info(
        s"Received LsuSequencingTest message from $sender with sequencing time $ts"
      )

      metrics.receivedTestingLsuSequencingMessages.mark()(
        MetricsContext("sender" -> msg.content.sender.toProtoPrimitive)
      )
    }
  } yield ()
}
