// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.mempool

import cats.syntax.eq.*
import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.logging.NamedLoggerFactory
import com.digitalasset.canton.synchronizer.metrics.BftOrderingMetrics
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.admin.SequencerBftAdminData.WriteReadiness
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.shortType
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.OrderingRequest
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.OrderingTopology
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.{
  Availability,
  Mempool,
  SequencerNode,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.{Env, ModuleRef}
import com.digitalasset.canton.tracing.{TraceContext, Traced}
import io.opentelemetry.api.trace.{StatusCode, Tracer}

import java.time.Instant

import MempoolModuleMetrics.{emitRequestStats, emitStateStats}

/** Simple, non-crash-fault-tolerant in-memory mempool implementation.
  *
  * Crash fault-tolerance is not strictly needed because the sequencer client will re-send the
  * requests if they are lost before being ordered.
  */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
class MempoolModule[E <: Env[E]](
    config: MempoolModuleConfig,
    initialOrderingTopology: OrderingTopology,
    mempoolState: MempoolState,
    metrics: BftOrderingMetrics,
    override val availability: ModuleRef[Availability.Message[E]],
    override val loggerFactory: NamedLoggerFactory,
    override val timeouts: ProcessingTimeout,
)(implicit mc: MetricsContext, tracer: Tracer)
    extends Mempool[E] {

  private type IngressLabelOutcome = metrics.ingress.labels.outcome.values.OutcomeValue

  private var currentOrderingTopology: OrderingTopology = initialOrderingTopology

  override def receiveInternal(message: Mempool.Message)(implicit
      context: E#ActorContextT[Mempool.Message],
      traceContext: TraceContext,
  ): Unit = {
    import mempoolState.*

    lazy val messageType = shortType(message)

    message match {

      case Mempool.Start =>
        scheduleMempoolBatchCreationClockTick()

      // From clients
      case r @ Mempool.OrderRequest(tracedTx, from, sender, _) =>
        val orderingRequest = tracedTx.value
        val span = startSpan("BFTOrderer.Mempool")._1

        // Rejections based on topology and connectivity information are not 100% accurate due
        //  to the fact that the mempool module receives those updates asynchronously,
        //  but that's good enough for actual use cases (see comments below).
        val outcome: IngressLabelOutcome = // Help type inference
          if (!canDisseminate) {
            // Reject in order to avoid dissemination failing due to insufficient quorum, which
            //  shortens the client retry cycle and leverages sequencer client amplification.
            //  This is especially convenient for automation of topology change submissions.
            val reason = SequencerNode.RequestRejected.P2PNotReady(authenticatedCount, weakQuorum)
            logger.info(reason.rejectionMessage)
            from.foreach(_.asyncSend(SequencerNode.RequestRejected(reason)))
            span.setStatus(StatusCode.ERROR, "p2p_not_ready"); span.end()
            metrics.ingress.labels.outcome.values.P2PNotReady
          } else if (isBlacklisted) {
            // Reject in order to let the sequencer client know that this sequencer cannot propose
            //  received submissions yet, due to it being blacklisted, which leverages sequencer
            //  client amplification and avoids that submitters are stuck on submitting to
            //  sequencers currently unable to propose.
            val reason = SequencerNode.RequestRejected.Blacklisted
            logger.info(reason.rejectionMessage)
            from.foreach(_.asyncSend(SequencerNode.RequestRejected(reason)))
            span.setStatus(StatusCode.ERROR, "blacklisted"); span.end()
            metrics.ingress.labels.outcome.values.BlackListed
          } else if (mempoolState.queueSize === config.maxQueueSize) {
            val reason = SequencerNode.RequestRejected.QueueFull(config.maxQueueSize)
            logger.info(reason.rejectionMessage)
            from.foreach(_.asyncSend(SequencerNode.RequestRejected(reason)))
            span.setStatus(StatusCode.ERROR, "queue_full"); span.end()
            metrics.ingress.labels.outcome.values.QueueFull
          } else if (config.checkTags && !orderingRequest.isTagValid) {
            val reason = SequencerNode.RequestRejected.InvalidTag(orderingRequest.tag)
            logger.warn(reason.rejectionMessage)
            from.foreach(_.asyncSend(SequencerNode.RequestRejected(reason)))
            span.setStatus(StatusCode.ERROR, "invalid_tag"); span.end()
            metrics.ingress.labels.outcome.values.InvalidTag
          } else {
            val payloadSize = orderingRequest.payload.size()
            if (payloadSize > currentOrderingTopology.maxRequestPayloadBytes.value) {
              val reason = SequencerNode.RequestRejected.MaxRequestSizeExceeded(
                payloadSize,
                currentOrderingTopology.maxRequestPayloadBytes.value,
              )
              logger.warn(reason.rejectionMessage)
              from.foreach(_.asyncSend(SequencerNode.RequestRejected(reason)))
              span.setStatus(StatusCode.ERROR, "max_request_size_exceeded"); span.end()
              metrics.ingress.labels.outcome.values.RequestTooBig
            } else if (!mempoolState.enqueueRequest(r, span)) {
              val reason = SequencerNode.RequestRejected.QueueBytesFull(
                mempoolState.queuedBytes,
                payloadSize,
                config.maxQueueBytes.value,
              )
              logger.info(reason.rejectionMessage)
              from.foreach(_.asyncSend(SequencerNode.RequestRejected(reason)))
              span.setStatus(StatusCode.ERROR, "queue_full"); span.end()
              metrics.ingress.labels.outcome.values.QueueFull
            } else {
              logger.debug(
                s"Mempool accepting client request with tag '${orderingRequest.tag}' of size $payloadSize"
              )
              from.foreach(_.asyncSend(SequencerNode.RequestAccepted))
              if (mempoolState.queueSize >= config.minRequestsInBatch.toInt) {
                // every time we receive a new transaction we only try to create new batches if we've reached
                // the configured minimum batch size. alternatively batches are also attempted creation on the configured
                // interval or when explicitly requested by availability
                createAndSendBatches()
              }
              metrics.ingress.labels.outcome.values.Success
            }
          }
        emitRequestStats(metrics)(orderingRequest, sender, outcome, config.checkTags)

      // From local availability
      case Mempool.CreateLocalBatches(atMost) =>
        logger.debug(
          s"$messageType: mempool received batch request from local availability " +
            s"(maxRequestsInBatch: ${currentOrderingTopology.sequencingParameters.maxRequestsInBatch})"
        )

        // whenever availability asks for a specific amount of batches,
        // we deliberately forget what's still pending from the last request
        // and we just care about what it is asking this time around.
        mempoolState.toBeProvidedToAvailability = atMost.toInt

        createAndSendBatches()

      // From the local output module
      case Mempool.LatestKnownSequencingTimeUpdate(latestKnownSequencingTime) =>
        mempoolState.updateLatestKnownSequencingTime(latestKnownSequencingTime)

      // From P2P output module
      case upd @ Mempool.P2PConnectivityUpdate(membership, authenticatedCountIncludingSelf) =>
        logger.debug(s"$messageType: mempool received a topology and/or connectivity update $upd")
        weakQuorum = membership.orderingTopology.weakQuorum
        currentOrderingTopology = membership.orderingTopology
        authenticatedCount = authenticatedCountIncludingSelf
        isBlacklisted = membership.blacklistedNodes.contains(membership.myId)

      // Admin
      case Mempool.Admin.GetWriteReadiness(reply) =>
        val p2p = WriteReadiness.P2P(authenticatedCount, weakQuorum)
        val readiness =
          if (canDisseminate)
            WriteReadiness.Ready(p2p)
          else
            WriteReadiness.P2PNotReady(p2p)
        reply(readiness)

      // Internal
      case Mempool.MempoolBatchCreationClockTick =>
        logger.trace(
          s"Mempool received batch creation clock tick (maxRequestsInBatch: ${currentOrderingTopology.sequencingParameters.maxRequestsInBatch})"
        )
        createAndSendBatches()
        scheduleMempoolBatchCreationClockTick()
    }
  }

  private def scheduleMempoolBatchCreationClockTick()(implicit
      context: E#ActorContextT[Mempool.Message],
      traceContext: TraceContext,
  ): Unit = {
    val interval = config.maxBatchCreationInterval
    logger.trace(s"Scheduling mempool batch creation clock tick in $interval")
    val _ = context.delayedEvent(interval, Mempool.MempoolBatchCreationClockTick)
  }

  @SuppressWarnings(Array("org.wartremover.warts.While"))
  private def createAndSendBatches()(implicit context: E#ActorContextT[Mempool.Message]): Unit = {
    while (!mempoolState.isQueueEmpty && mempoolState.toBeProvidedToAvailability > 0) {
      mempoolState.toBeProvidedToAvailability -= 1
      createAndSendBatch()
    }
    emitStateStats(metrics, mempoolState)
  }

  private def createAndSendBatch()(implicit context: E#ActorContextT[Mempool.Message]): Unit = {
    val queuedRequests =
      mempoolState.dequeueForBatch(
        currentOrderingTopology.sequencingParameters.maxRequestsInBatch.toInt,
        currentOrderingTopology.maxRequestPayloadBytes,
      )
    if (queuedRequests.nonEmpty) {
      val batchCreationInstant = Instant.now
      locally {
        val requests = queuedRequests.map(_.orderRequest.tx)
        implicit val tc: TraceContext = context.traceContextOfBatch(requests)
        emitRequestsQueuedForBatchInclusionLatencies(requests, batchCreationInstant)
        availability.asyncSend(Availability.LocalDissemination.LocalBatchCreated(requests))
      }
      queuedRequests.foreach(_.span.end())
    }
  }

  private def emitRequestsQueuedForBatchInclusionLatencies(
      requests: Seq[Traced[OrderingRequest]],
      batchCreationInstant: Instant,
  ): Unit = {
    import metrics.performance.orderingStageLatency.*
    requests.foreach(r =>
      emitOrderingStageLatency(
        labels.stage.values.mempool.RequestQueuedForBatchInclusion,
        r.value.orderingStartInstant,
        batchCreationInstant,
      )
    )
  }
}
