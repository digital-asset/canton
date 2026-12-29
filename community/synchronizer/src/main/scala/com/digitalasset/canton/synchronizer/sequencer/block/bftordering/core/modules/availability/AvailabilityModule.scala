// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.availability

import cats.syntax.eq.*
import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.logging.NamedLoggerFactory
import com.digitalasset.canton.protocol.BftOrdererLimitsView
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.synchronizer.metrics.BftOrderingMetrics
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.canton.crypto.FingerprintKeyId
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.BftBlockOrdererConfig
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.crypto.CryptoProvider
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.crypto.CryptoProvider.AuthenticatedMessageType
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.availability.AvailabilityModuleMetrics.{
  emitDisseminationStateStats,
  emitInvalidMessage,
  emitOutputFetchLatency,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.availability.data.AvailabilityStore
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.availability.data.AvailabilityStore.BatchIdAndEpochNumber
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.data.Bootstrap
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.{
  HasDelayedInit,
  shortType,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.{
  BftNodeId,
  BlockNumber,
  EpochNumber,
  WorkflowId,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.OrderingRequestBatch.BatchValidityDurationEpochs
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.availability.DisseminationStatus.PatienceAndCurrentTime
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.availability.{
  AvailabilityAck,
  BatchId,
  DisseminationStatus,
  OrderingBlock,
  ProofOfAvailability,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.OrderingMode
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.{
  Membership,
  MessageAuthorizer,
  OrderingTopology,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.{
  CompleteBlockData,
  OrderingRequest,
  OrderingRequestBatch,
  SignedMessage,
  SignedMessageContentParser,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.Availability.RemoteDissemination.AvailabilityDeserializationContext
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.Availability.{
  LocalDissemination,
  LocalOutputFetch,
  RemoteProtocolMessage,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.dependencies.AvailabilityModuleDependencies
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.{
  Availability,
  Consensus,
  Mempool,
  Output,
  P2PNetworkOut,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.{
  CancellableEvent,
  Env,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.{
  JitterGenerator,
  RecentKeySuppressor,
}
import com.digitalasset.canton.synchronizer.sequencing.sequencer.bftordering.v30
import com.digitalasset.canton.time.Clock
import com.digitalasset.canton.tracing.{TraceContext, Traced}
import com.digitalasset.canton.version.{ProtocolVersion, ProtocolVersionValidation}
import com.google.common.annotations.VisibleForTesting
import io.opentelemetry.api.trace.Tracer

import java.time.{Duration, Instant}
import scala.collection.mutable
import scala.concurrent.duration.*
import scala.jdk.DurationConverters.*
import scala.util.{Failure, Random, Success, Try}

/** Trantor-inspired availability implementation.
  *
  * @param random
  *   the random source used to select what node to download batches from
  */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
final class AvailabilityModule[E <: Env[E]](
    initialMembership: Membership,
    initialEpochNumber: EpochNumber,
    initialCryptoProvider: CryptoProvider[E],
    availabilityStore: data.AvailabilityStore[E],
    clock: Clock,
    random: Random,
    metrics: BftOrderingMetrics,
    override val dependencies: AvailabilityModuleDependencies[E],
    override val loggerFactory: NamedLoggerFactory,
    override val timeouts: ProcessingTimeout,
    disseminationProtocolState: DisseminationProtocolState = new DisseminationProtocolState(),
    outputFetchProtocolState: MainOutputFetchProtocolState = new MainOutputFetchProtocolState(),
    checkTags: Boolean = true,
    rateLimiterNanoTime: () => Long = () => System.nanoTime(),
)(
    // Only passed in tests
    private var messageAuthorizer: MessageAuthorizer = initialMembership.orderingTopology,
    private val jitterConstructor: (BftBlockOrdererConfig, Random) => JitterGenerator =
      OutputFetchProtocolState.createJitterGenerator,
)(implicit
    override val config: BftBlockOrdererConfig,
    synchronizerProtocolVersion: ProtocolVersion,
    mc: MetricsContext,
    tracer: Tracer,
) extends Availability[E]
    with HasDelayedInit[Availability.Message[E]] {

  import AvailabilityModule.*

  private val thisNode = initialMembership.myId

  private lazy val disseminationPatienceO: Option[Duration] =
    config.availabilityDisseminationPatience.map(_.toJava)

  private var lastKnownEpochNumber = initialEpochNumber
  private var activeMembership = initialMembership
  private var activeCryptoProvider = initialCryptoProvider

  private var topologyChangedSinceLastProposalRequest = false

  private var waitingForBatchSince: Option[Instant] = None

  private val spanManager = new AvailabilityModuleSpanManager()

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private var proposeResponseCancellableEvent: Option[CancellableEvent] = None

  disseminationProtocolState.lastProposalTime = Some(clock.now)

  @VisibleForTesting
  private[availability] def getActiveMembership = activeMembership
  @VisibleForTesting
  private[availability] def getLastKnownEpochNumber = lastKnownEpochNumber
  @VisibleForTesting
  private[availability] def getActiveCryptoProvider = activeCryptoProvider
  @VisibleForTesting
  private[availability] def getMessageAuthorizer = messageAuthorizer

  private val outputFetchRecentlyServedRequests =
    new RecentKeySuppressor[(BftNodeId, BatchId)](
      config.availabilityOutputFetchTimeBetweenAnotherNodeCanReRequestSameBatch,
      config.outputFetchServedRequestsCleanupEvery,
      keyValid = { case (requester, _) =>
        activeMembership.orderingTopology.contains(requester)
      },
      currentTimeInNanon = rateLimiterNanoTime,
    )

  override def receiveInternal(
      message: Availability.Message[E]
  )(implicit
      context: E#ActorContextT[Availability.Message[E]],
      traceContext: TraceContext,
  ): Unit =
    message match {
      case Availability.Start =>
        initiateMempoolPull(shortType(message))
        initCompleted(receiveInternal)

      case _ =>
        ifInitCompleted(message) {
          case Availability.Start =>

          case Availability.NoOp =>

          case message: Availability.LocalProtocolMessage[E] =>
            handleLocalProtocolMessage(message)

          case Availability.DelayedProposalResponse =>
            delayedProposalResponse(shortType(message))

          case message: Availability.RemoteProtocolMessage =>
            handleRemoteProtocolMessage(message)

          case Availability.UnverifiedProtocolMessage(signedMessage, sentBy) =>
            if (!activeMembership.orderingTopology.contains(sentBy)) {
              logger.info(
                s"Received a message from '$sentBy' but it is not part of the currently known " +
                  s"dissemination topology ${activeMembership.orderingTopology.nodesTopologyInfo}, dropping it"
              )
              emitInvalidMessage(metrics, sentBy)
            } else if (signedMessage.from =!= sentBy) {
              // Availability does not currently require retransmissions
              logger.warn(
                s"Received a message from '$sentBy' but it was signed by '${signedMessage.from}', dropping it"
              )
              emitInvalidMessage(metrics, sentBy)
            } else {
              handleUnverifiedProtocolMessage(signedMessage)
            }
        }
    }

  @SuppressWarnings(Array("org.wartremover.warts.Return"))
  private def handleUnverifiedProtocolMessage(
      signedMessage: SignedMessage[RemoteProtocolMessage]
  )(implicit
      context: E#ActorContextT[Availability.Message[E]],
      traceContext: TraceContext,
  ): Unit = signedMessage.message match {

    case message: Availability.RemoteOutputFetch.RemoteBatchDataFetched =>
      // We have a special case for RemoteBatchDataFetched where we don't check the signature. This is because we
      // might be behind and have not seen the new keys being used. By checking that the batch correspond to the batchId
      // we know we still got the correct data (a malicious node can't fake the batchId since it is an hash of the content).
      val from = signedMessage.from
      val keyId = FingerprintKeyId.toBftKeyId(signedMessage.signature.authorizingLongTermKey)

      if (!activeMembership.orderingTopology.contains(from)) {
        // if the node sending is not part of the topology, this is malicious behavior. Since RemoteBatchDataFetched is
        // a response. And if we don't know who is responding it is a warning.
        logger.warn(
          s"Received a message from '$from' signed with '$keyId' " +
            "but it cannot be verified in the currently known " +
            s"dissemination topology ${activeMembership.orderingTopology.nodesTopologyInfo}, dropping it"
        )
        emitInvalidMessage(metrics, from)
        return
      }

      handleRemoteBatchDataFetched(message)

    case _ =>
      // default case
      val from = signedMessage.from
      val keyId = FingerprintKeyId.toBftKeyId(signedMessage.signature.authorizingLongTermKey)
      if (messageAuthorizer.isAuthorized(from, keyId)) {
        logger.debug(s"Start to verify message from '$from'")
        pipeToSelf(
          activeCryptoProvider.verifySignedMessage(
            signedMessage,
            AuthenticatedMessageType.BftSignedAvailabilityMessage,
          )
        ) {
          case Failure(exception) =>
            abort(
              s"Can't verify signature for ${signedMessage.message} (signature ${signedMessage.signature})",
              exception,
            )
          case Success(Left(exception)) =>
            // Info because it can also happen at epoch boundaries
            logger.info(
              s"Skipping message since we can't verify signature for ${signedMessage.message} (signature ${signedMessage.signature}) reason=$exception"
            )
            emitInvalidMessage(metrics, from)
            Availability.NoOp
          case Success(Right(())) =>
            logger.debug(s"Verified message is from '$from''")
            signedMessage.message
        }
      } else {
        logger.info(
          s"Received a message from '$from' signed with '$keyId' " +
            "but it cannot be verified in the currently known " +
            s"dissemination topology ${activeMembership.orderingTopology.nodesTopologyInfo}, dropping it"
        )
      }
  }

  private def handleLocalProtocolMessage(
      message: Availability.LocalProtocolMessage[E]
  )(implicit context: E#ActorContextT[Availability.Message[E]], traceContext: TraceContext): Unit =
    message match {
      case message: Availability.LocalDissemination =>
        handleLocalDisseminationMessage(message)

      case message: Availability.Consensus[E] =>
        handleConsensusMessage(message)

      case message: Availability.LocalOutputFetch =>
        handleLocalOutputFetchMessage(message)
    }

  private def handleRemoteProtocolMessage(
      message: Availability.RemoteProtocolMessage
  )(implicit
      context: E#ActorContextT[Availability.Message[E]],
      traceContext: TraceContext,
  ): Unit =
    message match {
      case message: Availability.RemoteDissemination =>
        handleRemoteDisseminationMessage(message)

      case message: Availability.RemoteOutputFetch =>
        handleRemoteOutputFetchMessage(message)
    }

  private def handleLocalDisseminationMessage(
      disseminationMessage: Availability.LocalDissemination
  )(implicit
      context: E#ActorContextT[Availability.Message[E]],
      traceContext: TraceContext,
  ): Unit = {
    lazy val actingOnMessageType = shortType(disseminationMessage)

    disseminationMessage match {
      case Availability.LocalDissemination.LocalBatchCreated(requests) =>
        emitBatchWaitLatency()
        val batch = OrderingRequestBatch.create(requests, lastKnownEpochNumber)
        val batchId = emitLocalBatchIdComputationLatency(BatchId.from(batch, logger))
        spanManager.trackSpansForBatch(
          batchId,
          spans = requests.map { t =>
            startSpan("BFTOrderer.Availability")(t.traceContext, tracer)._1
          },
        )

        logger.debug(
          s"$actingOnMessageType: created batch ID $batchId " +
            s"with reference epoch $lastKnownEpochNumber for batch " +
            s"received from local mempool containing ${requests.size} " +
            s"requests ${requests
                .map(_.value.headerString)
                .mkString(", ")}; " +
            "storing it locally"
        )
        disseminationProtocolState.beingFirstSaved
          .put(batchId, InitialSaveInProgress(availabilityEnterInstant = Some(Instant.now)))
          .discard
        pipeToSelf(availabilityStore.addBatch(batchId, batch)) {
          case Failure(exception) =>
            spanManager.endSpansWithError(batchId, "Failed to add batch")
            abort(s"Failed to add batch $batchId", exception)
          case Success(_) =>
            spanManager.addEventToBatchSpans(batchId, "Batch stored")
            Availability.LocalDissemination.LocalBatchesStored(Seq(Traced(batchId) -> batch))
        }

      case Availability.LocalDissemination.LocalBatchesStored(batches) =>
        logger.debug(
          s"$actingOnMessageType: persisted local batches ${batches.map(_._1)}, now signing"
        )
        // TODO(#31102): currently we preserve the invariant that the disseminator signs (i.e., adds its own ack)
        //  before disseminating further, even though this is not necessary for correctness, so dissemination
        //  latency could be further optimized by dropping this invariant.
        signLocalBatchesAndContinue(batches)

      case Availability.LocalDissemination.RemoteBatchStored(
            batchId,
            epochNumber,
            from,
            addedToStore,
          ) =>
        outputFetchProtocolState.pendingRemoteBatchIdsToStore.remove(batchId).discard
        outputFetchProtocolState.localOutputMissingBatches.remove(batchId).discard
        updateOutputFetchStatus(batchId)
        logger.debug(
          s"$actingOnMessageType: local store persisted $batchId from $from (actually added = $addedToStore), signing"
        )
        if (addedToStore) {
          disseminationProtocolState.disseminationQuotas.addBatch(from, batchId, epochNumber)
        }
        signRemoteBatchAndContinue(batchId, epochNumber, from)

      case LocalDissemination.LocalBatchesStoredSigned(batches) =>
        processJustSignedBatches(actingOnMessageType, batches)

      case LocalDissemination.RemoteBatchStoredSigned(batchId, from, signature) =>
        logger.debug(s"$actingOnMessageType: signed $batchId from $from, sending ACK")
        send(
          Availability.RemoteDissemination.RemoteBatchAcknowledged
            .create(
              batchId,
              from = thisNode,
              signature,
            ),
          to = from,
        )

      case LocalDissemination.RemoteBatchAcknowledgeVerified(batchId, from, signature) =>
        logger.debug(
          s"$actingOnMessageType: $from sent valid ACK for batch $batchId " +
            s"(long-term key ${signature.authorizingLongTermKey.unwrap}), " +
            "updating batches ready for ordering"
        )
        disseminationProtocolState.disseminationProgress.get(batchId).foreach { progress =>
          setProgress(
            actingOnMessageType,
            batchId,
            // The active topology could have changed while the signature was being verified, so we need to
            //  review the progress to make sure we don't add stale ACKs
            progress.addAck(AvailabilityAck(from, signature)).changeMembership(activeMembership),
          )
        }
        attemptSatisfyingProposalRequestIfNotWaitingForDelayedResponse(actingOnMessageType)
    }
  }

  private def signRemoteBatchAndContinue(
      batchId: BatchId,
      epochNumber: EpochNumber,
      from: BftNodeId,
  )(implicit
      context: E#ActorContextT[Availability.Message[E]],
      traceContext: TraceContext,
  ): Unit =
    pipeToSelf(
      activeCryptoProvider.signHash(
        AvailabilityAck.hashFor(
          batchId,
          epochNumber,
          activeMembership.myId,
          metrics,
          activeCryptoProvider.psid,
          synchronizerProtocolVersion,
        ),
        "availability-sign-remote-batchId",
      )
    )(handleFailure(s"Failed to sign $batchId") { signature =>
      LocalDissemination.RemoteBatchStoredSigned(batchId, from, signature)
    })

  private def signLocalBatchesAndContinue(batches: Seq[(Traced[BatchId], OrderingRequestBatch)])(
      implicit
      context: E#ActorContextT[Availability.Message[E]],
      traceContext: TraceContext,
  ): Unit = {
    val signingMembership = activeMembership
    pipeToSelf(
      context.sequenceFuture(
        batches.map { case (batchId, batch) =>
          activeCryptoProvider.signHash(
            AvailabilityAck
              .hashFor(
                batchId.value,
                batch.epochNumber,
                activeMembership.myId,
                metrics,
                activeCryptoProvider.psid,
                synchronizerProtocolVersion,
              ),
            "availability-sign-local-batchId",
          )
        },
        orderingStage = Some("availability-sign-local-batches"),
      )
    ) {
      case Failure(exception) =>
        batches.foreach(b => spanManager.endSpansWithError(b._1.value, "Failed to sign batch"))
        abort("Failed to sign local batches", exception)
      case Success(results) =>
        val (errors, signatures) = results.partitionMap(identity)
        if (errors.nonEmpty) {
          batches.foreach(b => spanManager.endSpansWithError(b._1.value, "Failed to sign batch"))
          abort(s"Failed to sign local batches: ${errors.map(_.toString)}")
        } else {
          Availability.LocalDissemination.LocalBatchesStoredSigned(
            batches.zip(signatures).map { case ((batchId, batch), signature) =>
              spanManager.addEventToBatchSpans(batchId.value, "Batch signed")
              Availability.LocalDissemination
                .LocalBatchStoredSigned(batchId, batch, signingMembership, Some(signature))
            }
          )
        }
    }
  }

  private def processJustSignedBatches(
      actingOnMessageType: => String,
      batches: Seq[Availability.LocalDissemination.LocalBatchStoredSigned],
  )(implicit
      context: E#ActorContextT[Availability.Message[E]],
      traceContext: TraceContext,
  ): Unit = {
    logger.debug(
      s"$actingOnMessageType: local batches ${batches.map(_.batchId)} signed"
    )

    batches.foreach {
      case Availability.LocalDissemination.LocalBatchStoredSigned(
            tracedBatchId,
            batch,
            signingMembership,
            maybeSignature,
          ) =>
        val batchId = tracedBatchId.value
        maybeSignature.foreach { signature =>
          // Batch first signed or re-signed
          val progress =
            disseminationProtocolState.disseminationProgress
              .get(batchId)
              .fold[DisseminationStatus](
                DisseminationStatus
                  .InProgress(
                    signingMembership,
                    tracedBatchId,
                    acks = Set(AvailabilityAck(thisNode, signature)),
                    epochNumber = batch.epochNumber,
                    stats = batch.stats,
                    availabilityEnterInstant = disseminationProtocolState.beingFirstSaved
                      .remove(batchId)
                      .flatMap(_.availabilityEnterInstant),
                  )
              )(
                // The local ack is missing if we check dissemination after re-signing, so we need to add it
                _.addAck(AvailabilityAck(thisNode, signature))
              )
          val (reviewedProgress, changedMembership, needsReSigning) =
            // When freshly (re-)signed, review the progress again by taking into account
            //  the most recent membership (which could have changed during the signing process,
            //  potentially even requiring re-signing).
            //  Also, a freshly signed batch could be already complete, and in particular
            //  this happens with F == 0, as the local node's `AvailabilityAck` already
            //  constitutes a weak quorum (F + 1) by itself.
            if (signingMembership =!= activeMembership) {
              val newProgress = progress.changeMembership(activeMembership)
              val needsReSigning = newProgress.needsSigning
              if (needsReSigning)
                fetchBatchesAndThenSelfSend(
                  Seq(
                    tracedBatchId.map(batchId => BatchIdAndEpochNumber(batchId, batch.epochNumber))
                  )
                )(
                  // Will trigger signing and then further dissemination
                  Availability.LocalDissemination.LocalBatchesStored(_)
                )
              (newProgress, true, needsReSigning)
            } else {
              (progress.update(), true, false)
            }
          logger.debug(
            s"$actingOnMessageType: progress of stored and signed $batchId is $reviewedProgress " +
              s"(changed membership = $changedMembership, needs re-signing = $needsReSigning)"
          )
          setProgress(actingOnMessageType, batchId, reviewedProgress)
        }
        // Disseminate [further] if needed
        disseminationProtocolState.disseminationProgress
          .get(batchId)
          .foreach { progress =>
            if (progress.needsSigning) {
              // TODO(#31102): currently we preserve the invariant that the disseminator signs (i.e., adds its own ack)
              //  before disseminating further, even though this is not necessary for correctness, so dissemination
              //  latency could be further optimized by dropping this invariant.
              logger.debug(
                s"$actingOnMessageType: will complete re-signing before being disseminated further as needed"
              )
            } else {
              val now = clock.now.toInstant
              val nodesToBeSentBatch =
                progress.sendBatchTo(disseminationPatienceO.map(PatienceAndCurrentTime(_, now))).all
              if (nodesToBeSentBatch.isEmpty) {
                logger.debug(
                  s"$actingOnMessageType: $batchId has already been sent to all nodes that should receive it for now," +
                    "not disseminating further"
                )
              } else {
                logger.debug(
                  s"$actingOnMessageType: disseminating $batchId to ${nodesToBeSentBatch.mkString(", ")}"
                )
                locally {
                  implicit val traceContext: TraceContext = tracedBatchId.traceContext
                  multicast(
                    message = Availability.RemoteDissemination.RemoteBatch
                      .create(batchId, batch, from = thisNode),
                    nodes = nodesToBeSentBatch,
                  )
                }
                setProgress(
                  actingOnMessageType,
                  batchId,
                  progress.addSends(now, nodesToBeSentBatch),
                )
              }
            }
          }
        // Storing and signing a batch can make it ready for ordering if F == 0
        attemptSatisfyingProposalRequestIfNotWaitingForDelayedResponse(actingOnMessageType)
    }
  }

  private def traceCompletion(
      actingOnMessageType: => String,
      batchId: BatchId,
      completed: DisseminationStatus.Complete,
  )(implicit traceContext: TraceContext): Unit = {
    logger.debug(
      s"$actingOnMessageType: $batchId has completed dissemination in ${completed.membership}"
    )
    spanManager.addEventToBatchSpans(batchId, "Batch completed dissemination")
    emitBatchDisseminationLatency(completed)
  }

  private def updateLastKnownEpochNumberAndForgetExpiredBatches(
      actingOnMessageType: => String,
      currentEpoch: EpochNumber,
  )(implicit
      traceContext: TraceContext,
      context: E#ActorContextT[Availability.Message[E]],
  ): Map[EpochNumber, Set[BatchId]] =
    if (currentEpoch < lastKnownEpochNumber) {
      abort(
        s"Trying to update lastKnownEpochNumber in Availability module to $currentEpoch which is lower than the current value $lastKnownEpochNumber"
      )
    } else if (lastKnownEpochNumber =!= currentEpoch) {
      lastKnownEpochNumber = currentEpoch
      val batchValidityDuration = OrderingRequestBatch.BatchValidityDurationEpochs
      val expiredEpoch = EpochNumber(lastKnownEpochNumber - batchValidityDuration)

      def isBatchExpired(batchEpochNumber: EpochNumber) = batchEpochNumber <= expiredEpoch

      val expiredBatchIds =
        disseminationProtocolState
          .disseminationStatusView(s => Option.when(isBatchExpired(s.epochNumber))(s))
          .map(_._1)

      if (expiredBatchIds.nonEmpty) {
        logger.info(s"$actingOnMessageType: discarding expired batches: ${expiredBatchIds.toSeq}")
        disseminationProtocolState.disseminationProgress --= expiredBatchIds
      }

      disseminationProtocolState.disseminationQuotas.expireEpoch(initialEpochNumber, expiredEpoch)
      val evictionEpoch = EpochNumber(expiredEpoch - batchValidityDuration)
      disseminationProtocolState.disseminationQuotas.evictBatches(evictionEpoch)
    } else Map.empty

  private def updateLastKnownEpochNumberAndEvictExpiredBatches(
      messageType: => String,
      currentEpochNumber: EpochNumber,
  )(implicit
      traceContext: TraceContext,
      context: E#ActorContextT[Availability.Message[E]],
  ): Unit = {
    val batchesToBeEvicted =
      updateLastKnownEpochNumberAndForgetExpiredBatches(messageType, currentEpochNumber)
    if (batchesToBeEvicted.nonEmpty)
      context.pipeToSelf(availabilityStore.gc(batchesToBeEvicted)) {
        case Failure(error) =>
          logger.error("Failed to remove batches", error)
          None
        case Success(_) =>
          logger.debug(s"Evicted ${batchesToBeEvicted.size} batches")
          None
      }
  }

  private def handleConsensusMessage(
      consensusMessage: Availability.Consensus[E]
  )(implicit
      context: E#ActorContextT[Availability.Message[E]],
      traceContext: TraceContext,
  ): Unit = {
    lazy val messageType = shortType(consensusMessage)

    consensusMessage match {
      case Availability.Consensus.Ordered(batchIds) =>
        logger.debug(
          s"Consensus acknowledged ordered batches $batchIds without requesting a block proposal"
        )
        removeOrderedBatchesAndPullFromMempool(messageType, batchIds)
        spanManager.finishBlockSpan(batchIds)

      case Availability.Consensus.CreateProposal(
            forBlock,
            currentEpochNumber,
            currentMembership,
            currentCryptoProvider: CryptoProvider[E],
            ordered,
          ) =>
        spanManager.finishBlockSpan(ordered)

        updateLastKnownEpochNumberAndEvictExpiredBatches(messageType, currentEpochNumber)

        handleProposalRequest(
          messageType,
          forBlock,
          currentMembership,
          currentCryptoProvider,
          ordered,
        )

      case Availability.Consensus.UpdateTopology(
            currentMembership,
            currentEpochNumber,
            currentCryptoProvider: CryptoProvider[E],
          ) =>
        updateLastKnownEpochNumberAndEvictExpiredBatches(messageType, currentEpochNumber)
        // During state transfer we only try to keep the topology up-to-date to increase the chance that
        //  the output module can fetch, but we don't trigger a review of the dissemination progress
        //  because we won't receive proposal requests until state transfer is complete, at which point
        //  we will update the topology again and review the dissemination progress.
        //  We also don't try to satisfy consensus requests because consensus is inactive during state transfer.
        updateActiveMembership(messageType, currentMembership, currentCryptoProvider)
    }
  }

  private def handleProposalRequest(
      actingOnMessageType: => String,
      forBlock: BlockNumber,
      currentMembership: Membership,
      currentCryptoProvider: CryptoProvider[E],
      orderedBatchIds: Seq[BatchId],
  )(implicit
      context: E#ActorContextT[Availability.Message[E]],
      traceContext: TraceContext,
  ): Unit = {
    val maxBatchesPerBlockProposal =
      activeMembership.orderingTopology.sequencingParameters.maxBatchesPerBlockProposal
    val newNextToBeProvidedToConsensus =
      NextToBeProvidedToConsensus(forBlock, Some(maxBatchesPerBlockProposal))
    val currentOrExpectedProposalRequestBlockNumber =
      disseminationProtocolState.nextToBeProvidedToConsensus.forBlock

    disseminationProtocolState.nextToBeProvidedToConsensus.maxBatchesPerProposal match {
      case Some(maxBatches) => // Current proposal request
        if (forBlock <= currentOrExpectedProposalRequestBlockNumber)
          abort(
            s"$actingOnMessageType: got proposal request from local consensus for block $forBlock " +
              s"but there is an existing one for the same or a higher block number $currentOrExpectedProposalRequestBlockNumber"
          )

      case None => // Expected proposal request
        if (forBlock < currentOrExpectedProposalRequestBlockNumber)
          abort(
            s"$actingOnMessageType: got proposal request from local consensus for block $forBlock " +
              s"but we are expecting one for at least block number $currentOrExpectedProposalRequestBlockNumber"
          )
    }

    logger.debug(
      s"$actingOnMessageType: recording proposal request $newNextToBeProvidedToConsensus from local consensus " +
        s"(existing one = ${disseminationProtocolState.nextToBeProvidedToConsensus}) and reviewing progress"
    )
    disseminationProtocolState.nextToBeProvidedToConsensus = newNextToBeProvidedToConsensus

    removeOrderedBatchesAndPullFromMempool(actingOnMessageType, orderedBatchIds)

    updateActiveMembership(actingOnMessageType, currentMembership, currentCryptoProvider)

    updateAndAdvanceAllDisseminationProgressBasedOnActiveMembership(actingOnMessageType)
    emitDisseminationStateStats(metrics, disseminationProtocolState)

    // if we have enough batches ready to reach the max batches per proposal, we just respond
    // otherwise we delay the response a bit to allow more batches to become ready
    val maxBatcherPerProposal = newNextToBeProvidedToConsensus.maxBatchesPerProposal
    val numberOfAvailableBatches = disseminationProtocolState.disseminationCompleteView.size
    val reachedMaxBatchesPerProposal = maxBatcherPerProposal.exists(_ <= numberOfAvailableBatches)
    val minProposalCreationDelay = config.availabilityMinProposalCreationDelay
    val currentTime = clock.now
    val lastBlockDurationO =
      disseminationProtocolState.lastProposalRequestTime.map(previousTime =>
        (currentTime - previousTime).toScala
      )
    lastBlockDurationO match {
      case Some(lastBlockDuration)
          if (lastBlockDuration < minProposalCreationDelay) && !reachedMaxBatchesPerProposal =>
        // but we only delay the response if the time to complete the last block was below
        // the configured max proposal creation delay.
        // And the delay will be the difference between the two durations.
        logger.debug(
          s"$actingOnMessageType: delaying attempt to satisfy proposal request " +
            s"(last block duration = $lastBlockDuration < $minProposalCreationDelay)"
        )
        proposeResponseCancellableEvent = Some(
          context.delayedEvent(
            delay = minProposalCreationDelay - lastBlockDuration,
            Availability.DelayedProposalResponse,
          )
        )
      case _ =>
        logger.debug(
          s"$actingOnMessageType: attempting to satisfy proposal request immediately " +
            s"(last block duration = $lastBlockDurationO, " +
            s"minimum proposal creation delay = $minProposalCreationDelay, " +
            s"maximum batches per proposal = $maxBatcherPerProposal, " +
            s"number of available batches = $numberOfAvailableBatches)"
        )
        attemptSatisfyingProposalRequest(
          actingOnMessageType,
          notifyConsensusIfNoReadyBatches = true,
        )
    }
    // We start counting the new delay from the time of the current request, but alternatively we could take
    // the maximum between this timestamp and the previous (lastProposalRequestTime + availabilityMaxProposalCreationDelay).
    // That would guarantee no overlapping intervals.
    // TODO(#27806): consider alternative interval implementation
    logger.debug(s"$actingOnMessageType: recording last proposal request time as $currentTime")
    disseminationProtocolState.lastProposalRequestTime = Some(currentTime)
  }

  private def delayedProposalResponse(message: String)(implicit
      context: E#ActorContextT[Availability.Message[E]],
      traceContext: TraceContext,
  ): Unit = {
    proposeResponseCancellableEvent.foreach(_.cancel())
    proposeResponseCancellableEvent = None
    // When we receive a proposal request, we notify consensus if there is nothing to propose yet
    attemptSatisfyingProposalRequest(message, notifyConsensusIfNoReadyBatches = true)
  }

  private def updateActiveMembership(
      actingOnMessageType: => String,
      newMembership: Membership,
      newCryptoProvider: CryptoProvider[E],
  )(implicit traceContext: TraceContext): Unit = {
    val activeTopologyActivationTime = activeMembership.orderingTopology.activationTime.value
    val newTopologyActivationTime = newMembership.orderingTopology.activationTime.value
    if (activeTopologyActivationTime > newTopologyActivationTime) {
      logger.warn(
        s"$actingOnMessageType: tried to overwrite topology with activation time $activeTopologyActivationTime " +
          s"using outdated topology with activation time $newTopologyActivationTime, dropping"
      )
    } else {
      if (newMembership.orderingTopology =!= activeMembership.orderingTopology) {
        logger.debug(s"$actingOnMessageType: updating active ordering topology to $newMembership")
        topologyChangedSinceLastProposalRequest = true
      } else {
        logger.debug(s"$actingOnMessageType: active ordering topology unchanged ($newMembership)")
      }
      activeMembership = newMembership
      activeCryptoProvider = newCryptoProvider
      messageAuthorizer = newMembership.orderingTopology
    }
  }

  private def removeOrderedBatchesAndPullFromMempool(
      actingOnMessageType: => String,
      orderedBatchIds: Seq[BatchId],
  )(implicit traceContext: TraceContext): Unit = {
    logger.debug(
      s"$actingOnMessageType: batches $orderedBatchIds have been acked from consensus as ordered"
    )
    orderedBatchIds.foreach { orderedBatchId =>
      val removed = disseminationProtocolState.disseminationProgress.remove(orderedBatchId)
      val now = Instant.now
      removed
        .flatMap(_.asComplete.map(_.readyForOrderingInstant))
        .fold {
          logger.info(
            s"$actingOnMessageType: batch $orderedBatchId has been acked from consensus as ordered " +
              s"but its dissemination progress is untracked; this can happen if the node has been restarted"
          )
        } { readyForOrderingInstant =>
          emitBatchAvailabilityTotalLatency(readyForOrderingInstant, end = now)
          logger.debug(
            s"$actingOnMessageType: batch $orderedBatchId is now ordered, removed from dissemination progress"
          )
        }
    }
    initiateMempoolPull(actingOnMessageType)
    emitDisseminationStateStats(metrics, disseminationProtocolState)
  }

  private def updateAndAdvanceAllDisseminationProgressBasedOnActiveMembership(
      actingOnMessageType: => String
  )(implicit
      context: E#ActorContextT[Availability.Message[E]],
      traceContext: TraceContext,
  ): Unit = {

    def updateAllDisseminationProgressBasedOnActiveMembership[X <: DisseminationStatus](
        actingOnMessageType: => String
    )(implicit traceContext: TraceContext): Unit = {
      val reviewResult =
        disseminationProtocolState.disseminationProgress
          .map { case (_, disseminationStatus) =>
            disseminationStatus -> disseminationStatus.changeMembership(activeMembership)
          }
      reviewResult.foreach { case (previousStatus, newStatus) =>
        val batchId = newStatus.tracedBatchId.value
        val previousAcks = previousStatus.acks
        val updatedAcks = newStatus.acks
        if (previousAcks =!= updatedAcks) {
          logger.debug(
            s"$actingOnMessageType: updated dissemination acks for batch $batchId " +
              s"from $previousAcks to $updatedAcks " +
              s"due to the new topology ${activeMembership.orderingTopology}"
          )
        }
        setProgress(actingOnMessageType, batchId, newStatus)
      }
    }

    if (topologyChangedSinceLastProposalRequest)
      updateAllDisseminationProgressBasedOnActiveMembership(actingOnMessageType)

    val now = clock.now.toInstant
    val batchesThatNeedSigningBuffer = mutable.ListBuffer[Traced[BatchIdAndEpochNumber]]()
    val batchesThatNeedMoreDisseminationBuffer =
      mutable.ListBuffer[(Traced[BatchIdAndEpochNumber], DisseminationStatus)]()

    // Continue all disseminations
    disseminationProtocolState.disseminationProgress.values
      .foreach { disseminationProgress =>
        lazy val tracedBatchInfo =
          disseminationProgress.tracedBatchId
            .map(batchId => BatchIdAndEpochNumber(batchId, disseminationProgress.epochNumber))
        if (topologyChangedSinceLastProposalRequest && disseminationProgress.needsSigning)
          batchesThatNeedSigningBuffer.addOne(tracedBatchInfo)
        else if (
          disseminationProgress
            .sendBatchTo(disseminationPatienceO.map(PatienceAndCurrentTime(_, now)))
            .all
            .nonEmpty
        )
          batchesThatNeedMoreDisseminationBuffer
            .addOne(tracedBatchInfo -> disseminationProgress)
            .discard
      }

    val batchesThatNeedSigning = batchesThatNeedSigningBuffer.result()
    if (batchesThatNeedSigning.sizeIs > 0)
      fetchBatchesAndThenSelfSend(batchesThatNeedSigning)(
        // Will trigger signing and then further dissemination
        Availability.LocalDissemination.LocalBatchesStored(_)
      )

    val batchesThatNeedMoreDissemination = batchesThatNeedMoreDisseminationBuffer.result()
    if (batchesThatNeedMoreDissemination.sizeIs > 0) {
      val currentMembership = activeMembership
      fetchBatchesAndThenSelfSend(batchesThatNeedMoreDissemination.map(_._1)) { batches =>
        Availability.LocalDissemination.LocalBatchesStoredSigned(
          batches.zip(batchesThatNeedMoreDissemination.map(_._2)).map {
            case ((batchId, batch), _) =>
              // "signature = None" will trigger further dissemination without resigning
              Availability.LocalDissemination
                .LocalBatchStoredSigned(batchId, batch, currentMembership, signature = None)
          }
        )
      }
    }

    topologyChangedSinceLastProposalRequest = false
  }

  private def setProgress(
      actingOnMessageType: => String,
      batchId: BatchId,
      newStatus: DisseminationStatus,
  )(implicit traceContext: TraceContext): Unit = {
    val prevStatus = disseminationProtocolState.disseminationProgress.put(batchId, newStatus)
    (prevStatus, newStatus) match {
      case (Some(_: DisseminationStatus.InProgress), c: DisseminationStatus.Complete) =>
        traceCompletion(actingOnMessageType, batchId, c)
      case _ => ()
    }
  }

  private def fetchBatchesAndThenSelfSend(
      batchInfos: Seq[Traced[BatchIdAndEpochNumber]]
  )(f: Seq[(Traced[BatchId], OrderingRequestBatch)] => LocalDissemination)(implicit
      context: E#ActorContextT[Availability.Message[E]],
      traceContext: TraceContext,
  ): Unit =
    pipeToSelf(availabilityStore.fetchBatches(batchInfos.map(_.value).toSeq)) {
      case Failure(error) =>
        abort("Failed to fetch batches", error)
      case Success(AvailabilityStore.MissingBatches(missingBatchIds)) =>
        abort(s"Some batches couldn't be fetched: $missingBatchIds")
      case Success(AvailabilityStore.AllBatches(batches)) =>
        val batchIdToTracedMap = batchInfos.view.map(x => x.value -> x).toMap
        val batchesWithTraced = batches.map { case (batchId, batch) =>
          val batchInfo = BatchIdAndEpochNumber(batchId, batch.epochNumber)
          val tracedBatchId =
            batchIdToTracedMap.getOrElse(batchInfo, Traced(batchInfo))
          tracedBatchId.map(_.batchId) -> batch
        }
        f(batchesWithTraced)
    }

  private def attemptSatisfyingProposalRequestIfNotWaitingForDelayedResponse(
      actingOnMessageType: => String
  )(implicit
      context: E#ActorContextT[Availability.Message[E]],
      traceContext: TraceContext,
  ): Unit =
    proposeResponseCancellableEvent match {
      case None =>
        logger.debug(
          s"$actingOnMessageType: proposal delay not running, attempting to satisfy a proposal request immediately"
        )
        attemptSatisfyingProposalRequest(actingOnMessageType)
      case Some(cancellable) =>
        val maxBatchesPerProposal =
          disseminationProtocolState.nextToBeProvidedToConsensus.maxBatchesPerProposal
        val batchesReadyToPropose = disseminationProtocolState.disseminationCompleteView.size
        val reachedMaxBatchesReady = maxBatchesPerProposal.exists(_ <= batchesReadyToPropose)
        if (reachedMaxBatchesReady) {
          logger.debug(
            s"$actingOnMessageType: the proposal delay is running but reached maximum batches per proposal " +
              s"($maxBatchesPerProposal), so cancelling it attempting to satisfy a proposal request immediately"
          )
          cancellable.cancel().discard
          proposeResponseCancellableEvent = None
          attemptSatisfyingProposalRequest(actingOnMessageType)
        } else {
          logger.debug(
            s"$actingOnMessageType: the proposal delay is not running and haven't reached maximum batches per proposal " +
              s"(ready: $batchesReadyToPropose, max: $maxBatchesPerProposal), " +
              "so not attempting to satisfy a proposal request yet"
          )
        }
    }

  private def attemptSatisfyingProposalRequest(
      actingOnMessageType: => String,
      notifyConsensusIfNoReadyBatches: Boolean = false,
  )(implicit
      context: E#ActorContextT[Availability.Message[E]],
      traceContext: TraceContext,
  ): Unit = {
    val currentForBlock = disseminationProtocolState.nextToBeProvidedToConsensus.forBlock
    val disseminationComplete = disseminationProtocolState.disseminationCompleteView
    val areThereReadyBatches = disseminationComplete.nonEmpty
    disseminationProtocolState.nextToBeProvidedToConsensus.maxBatchesPerProposal.foreach {
      maxBatchesPerProposal => // Actual request from consensus present
        if (areThereReadyBatches) {
          val batchesToBeProposed = disseminationComplete.take(maxBatchesPerProposal.toInt)
          emitBatchesQueuedForBlockInclusionLatencies(batchesToBeProposed)
          locally {
            val tracedProofOfAvailabilities =
              batchesToBeProposed.view.map(_._2.tracedProofOfAvailability)
            val proposal =
              Consensus.LocalAvailability.ProposalCreated(
                currentForBlock,
                OrderingBlock(tracedProofOfAvailabilities.map(_.value).toSeq),
              )
            val (span, newContext) = startSpan(s"BFTOrderer.Availability.ProposeBlock")(
              context.traceContextOfBatch(tracedProofOfAvailabilities),
              tracer,
            )
            spanManager.trackSpanForBlock(
              span.setAttribute("poas", tracedProofOfAvailabilities.size.toLong),
              proposal.orderingBlock,
            )
            logger.debug(
              s"$actingOnMessageType: providing proposal with batch IDs " +
                s"${proposal.orderingBlock.proofs.map(_.batchId)} to local consensus"
            )(newContext)
            dependencies.consensus.asyncSend(proposal)(newContext, mc)
          }
          disseminationProtocolState.lastProposalTime = Some(clock.now)
          emitDisseminationStateStats(metrics, disseminationProtocolState)

          disseminationProtocolState.nextToBeProvidedToConsensus =
            disseminationProtocolState.nextToBeProvidedToConsensus.copy(
              forBlock = BlockNumber(
                currentForBlock + 1
              ), // We expect the next proposal request to be for a higher block number
              maxBatchesPerProposal = None,
            )
        } else if (notifyConsensusIfNoReadyBatches) {
          logger.debug(
            s"$actingOnMessageType: no proposals available yet to provide to local consensus, notifying it"
          )
          // We signal to consensus that we don't have proposals available immediately at the time it was requested.
          // However, a proposal will still be sent out when one is available.
          dependencies.consensus.asyncSend(Consensus.LocalAvailability.NoProposalAvailableYet)
        }
    }
  }

  private def handleRemoteDisseminationMessage(
      disseminationMessage: Availability.RemoteDissemination
  )(implicit
      context: E#ActorContextT[Availability.Message[E]],
      traceContext: TraceContext,
  ): Unit = {
    lazy val messageType = shortType(disseminationMessage)

    disseminationMessage match {

      case Availability.RemoteDissemination.RemoteBatch(batchId, batch, from) =>
        logger.debug(s"$messageType: received request from $from to store batch $batchId")
        val validationStart = Instant.now
        (for {
          _ <- validateRemotelyDisseminatedBatch(batchId, batch, from)
          _ <- validateDisseminationQuota(batchId, from)
        } yield batch).fold(
          _(), // Call log action if validation fails
          batch => {
            emitBatchValidationLatency(validationStart)
            outputFetchProtocolState.pendingRemoteBatchIdsToStore.add(batchId).discard
            pipeToSelf(availabilityStore.addBatch(batchId, batch)) {
              case Failure(exception) =>
                abort(s"Failed to add batch $batchId", exception)

              case Success(addedToStore) =>
                Availability.LocalDissemination
                  .RemoteBatchStored(batchId, batch.epochNumber, from, addedToStore)
            }
          },
        )

      case Availability.RemoteDissemination.RemoteBatchAcknowledged(batchId, from, signature) =>
        disseminationProtocolState.disseminationProgress
          .get(batchId)
          .fold {
            logger.debug(
              s"$messageType: got a remote ack for batch $batchId from $from " +
                "but the batch is unknown (potentially already proposed), ignoring"
            )
          } { disseminationProgress =>
            // Best-effort deduplication: if a node receives an AvailabilityAck from a peer
            // for a batchId that already exists, we can drop that Ack immediately, without
            // bothering to check the signature using the active crypto provider.
            // However, a duplicate ack may be received while the first Ack's signature is
            // being verified (which means it's not in `disseminationProtocolState` yet), so we
            // also need (and have) a duplicate check later in the post-verify message processing.
            if (disseminationProgress.ackOf(from).isDefined)
              logger.debug(
                s"$messageType: duplicate remote ack for batch $batchId from $from, ignoring"
              )
            else {
              val epochNumber = disseminationProgress.epochNumber
              pipeToSelf(
                activeCryptoProvider
                  .verifySignature(
                    AvailabilityAck.hashFor(
                      batchId,
                      epochNumber,
                      from,
                      metrics,
                      activeCryptoProvider.psid,
                      synchronizerProtocolVersion,
                    ),
                    from,
                    signature,
                    "availability-signature-verify-ack",
                  )
              ) {
                case Failure(exception) =>
                  abort(s"Failed to verify $batchId from $from signature: $signature", exception)
                case Success(Left(exception)) =>
                  emitInvalidMessage(metrics, from)
                  logger.warn(
                    s"$messageType: $from sent invalid ACK for batch $batchId " +
                      s"(signature $signature doesn't match), ignoring",
                    exception,
                  )
                  Availability.NoOp
                case Success(Right(())) =>
                  LocalDissemination.RemoteBatchAcknowledgeVerified(batchId, from, signature)
              }
            }
          }
    }
  }

  @SuppressWarnings(Array("org.wartremover.warts.Return"))
  private def handleLocalOutputFetchMessage(
      outputFetchMessage: Availability.LocalOutputFetch
  )(implicit
      context: E#ActorContextT[Availability.Message[E]],
      traceContext: TraceContext,
  ): Unit = {
    lazy val messageType = shortType(outputFetchMessage)

    outputFetchMessage match {

      case Availability.LocalOutputFetch.FetchBlockData(blockForOutput) =>
        val request = new OrderedBlockBatchesRequest(blockForOutput, traceContext)
        outputFetchProtocolState.pendingBatchesRequests.append(request)
        fetchBatchesForOutputRequest(request)
      case Availability.LocalOutputFetch.EarlyFetchBlockData(blockNumber, originalLeader, block) =>
        val request =
          new UnorderedBlockBatchesRequest(blockNumber, originalLeader, block.proofs, traceContext)
        outputFetchProtocolState.pendingBatchesRequests.append(request)
        fetchBatchesForOutputRequest(request)

      case Availability.LocalOutputFetch.FetchedBlockDataFromStorage(request, result) =>
        result match {
          case AvailabilityStore.MissingBatches(missingBatches) =>
            request.missingBatches.filterInPlace(missingBatches.map(_.batchId).contains)
            if (request.missingBatches.isEmpty) {
              // this case can happen if:
              // * we stored a missing batch after the fetch request
              // * but the response of the stored occur before the fetch
              fetchBatchesForOutputRequest(request)
            } else {
              val (requestsMissingThatArePending, requestMissingThatAreNotPending) =
                request.missingBatches.toSeq.partition(
                  outputFetchProtocolState.pendingRemoteBatchIdsToStore.contains
                )
              if (requestsMissingThatArePending.nonEmpty) {
                logger.debug(
                  s"Missing batches $requestsMissingThatArePending are actually in the process of being stored"
                )
              }
              if (requestMissingThatAreNotPending.nonEmpty) {
                MetricsContext.withExtraMetricLabels(
                  metrics.availability.outputFetch.labels.Leader -> request.originalLeader
                ) { implicit mc =>
                  metrics.availability.outputFetch.missingBatchesNeedOutputFetch
                    .mark(requestMissingThatAreNotPending.size.toLong)
                }
                requestMissingThatAreNotPending.foreach { missingBatchId =>
                  // we are missing batches, so for each batch we are missing we will request
                  // it from another node until we get all of them again.
                  outputFetchProtocolState
                    .findProofOfAvailabilityForMissingBatchId(missingBatchId)
                    .fold {
                      logger.warn(
                        s"we are missing proof of availability for $missingBatchId, so we don't know nodes to ask."
                      )
                    } { proofOfAvailability =>
                      fetchBatchDataFromNodes(
                        messageType,
                        proofOfAvailability,
                        request.orderingMode,
                      )
                    }
                }
              }
            }
          case AvailabilityStore.AllBatches(batches) =>
            // We received all the batches that the output module requested
            // so we can send them to output module
            request.missingBatches.clear()
            batches.foreach { case (batchId, _) =>
              disseminationProtocolState.disseminationQuotas.removeOrderedBatch(batchId)
            }
            locally {
              implicit val traceContext: TraceContext = request.traceContext
              val response: Output.Message[Nothing] = request match {
                case req: OrderedBlockBatchesRequest =>
                  Output.BlockDataFetched(CompleteBlockData(req.blockForOutput, batches))
                case req: UnorderedBlockBatchesRequest =>
                  Output.EarlyBlockDataFetched(req.blockNumber, batches)
              }
              dependencies.output.asyncSend(response)
            }
        }
        outputFetchProtocolState.removeRequestsWithNoMissingBatches()

      case Availability.LocalOutputFetch.AttemptedBatchDataLoadForNode(batchId, maybeBatch) =>
        maybeBatch match {
          case Some(batch) =>
            logger.debug(
              s"$messageType: $batchId provided by local store"
            )
            outputFetchProtocolState.incomingBatchRequests
              .get(batchId)
              .toList
              .flatMap(_.toSeq)
              .foreach { nodeId =>
                outputFetchRecentlyServedRequests.markKeyAsUsed((nodeId, batchId))
                logger.debug(
                  s"$messageType: node '$nodeId' had requested $batchId, sending it"
                )
                send(
                  Availability.RemoteOutputFetch.RemoteBatchDataFetched
                    .create(thisNode, batchId, batch),
                  nodeId,
                )
              }
          case None =>
            logger.debug(s"$messageType: $batchId not found in local store")
        }
        logger.debug(s"$messageType: removing $batchId from incoming batch requests")
        outputFetchProtocolState.incomingBatchRequests.remove(batchId).discard

      case validated: Availability.LocalOutputFetch.LocalFetchedBatchValidated =>
        handleLocalFetchedBatchValidated(messageType, validated)

      case Availability.LocalOutputFetch.FetchedBatchStored(batchId) =>
        outputFetchProtocolState.pendingRemoteBatchIdsToStore.remove(batchId).discard
        outputFetchProtocolState.localOutputMissingBatches.get(batchId) match {
          case Some(_) =>
            logger.debug(s"$messageType: $batchId was missing and is now persisted")
            outputFetchProtocolState.localOutputMissingBatches.remove(batchId).discard
            updateOutputFetchStatus(batchId)
          case None =>
            logger.info(s"$messageType: $batchId was not missing")
        }

      case Availability.LocalOutputFetch.FetchRemoteBatchDataTimeout(
            nodesThatTimedOut,
            batchId,
            epochNumber,
            timeout,
          ) =>
        if (outputFetchProtocolState.pendingRemoteBatchIdsToStore.contains(batchId)) {
          logger.info(s"Won't retry fetching remote batch $batchId, because it is being stored")
          return
        }
        if (outputFetchProtocolState.pendingRemoteBatchIdsToValidate.contains(batchId)) {
          // A response already arrived and its payload is being (re)hashed and validated off the
          //  actor thread. Starting another download now would duplicate the fetch and hashing work
          //  (and could later trigger a duplicate store), so instead we reschedule the timeout to keep
          //  a single retry chain alive: if validation turns out invalid, clearing the phase lets this
          //  rescheduled timeout resume retrying.
          logger.info(
            s"Won't retry fetching remote batch $batchId yet, because it is being validated; rescheduling timeout"
          )
          context
            .delayedEvent(
              timeout,
              Availability.LocalOutputFetch
                .FetchRemoteBatchDataTimeout(nodesThatTimedOut, batchId, epochNumber, timeout),
            )
            .discard
          return
        }
        val status = outputFetchProtocolState.localOutputMissingBatches.get(batchId) match {
          case Some(value) => value
          case None =>
            logger.debug(
              s"$messageType: got timeout for batch $batchId that is not missing anymore, ignoring"
            )
            return
        }
        nodesThatTimedOut.foreach { nodeThatTimedOut =>
          MetricsContext.withExtraMetricLabels(
            metrics.availability.outputFetch.labels.From -> nodeThatTimedOut
          ) { implicit mc =>
            metrics.availability.outputFetch.timeouts.mark()
          }
        }
        val (firstChoiceRecipientsPool, secondChoiceRecipientsPool) =
          computePossibleFetchRequestRecipients(status.orderingMode, status.originalProof.acks)
        val logMessage =
          s"$messageType: got fetch timeout after $timeout while trying to fetch $batchId in epoch $epochNumber " +
            s"from $nodesThatTimedOut, possible candidate recipients for retry $firstChoiceRecipientsPool, " +
            s"second-choice candidate recipients $secondChoiceRecipientsPool"
        if (
          status.numberOfAttempts % config.availabilityNumberOfAttemptsOfDownloadingOutputFetchBeforeWarning === 0
        ) {
          logger.warn(logMessage)
        } else {
          logger.info(logMessage)
        }

        val missingBatchStatus = status.copy(numberOfAttempts = status.numberOfAttempts + 1)
        outputFetchProtocolState.localOutputMissingBatches.update(
          batchId,
          missingBatchStatus,
        )
        startDownload(
          batchId,
          firstChoiceRecipientsPool,
          secondChoiceRecipientsPool,
          epochNumber,
          missingBatchStatus.calculateTimeout(),
          nodesThatTimedOut,
        )

      case LocalOutputFetch.PickedRecipientsForFetch(
            chosenRecipients,
            batchId,
            instantWhenDidRequest,
          ) =>
        val status = outputFetchProtocolState.localOutputMissingBatches.get(batchId) match {
          case Some(value) => value
          case None =>
            logger.debug(
              s"$messageType: picked recipients to send request for batch $batchId that is not missing anymore, ignoring"
            )
            return
        }
        // we only add each node once, so if we already requested we keep the older time
        val newEntries = chosenRecipients
          .filter(!status.firstTimeWeMadeRequest.contains(_))
          .map(_ -> instantWhenDidRequest)
          .toMap
        outputFetchProtocolState.localOutputMissingBatches.update(
          batchId,
          status.copy(
            firstTimeWeMadeRequest = status.firstTimeWeMadeRequest ++ newEntries
          ),
        )

      // This message is only used for tests
      case Availability.LocalOutputFetch.FetchBatchDataFromNodes(proofOfAvailability, mode) =>
        fetchBatchDataFromNodes(messageType, proofOfAvailability, mode)
    }
  }

  private def handleRemoteOutputFetchMessage(
      outputFetchMessage: Availability.RemoteOutputFetch
  )(implicit
      context: E#ActorContextT[Availability.Message[E]],
      traceContext: TraceContext,
  ): Unit = {
    lazy val messageType = shortType(outputFetchMessage)

    outputFetchMessage match {
      case Availability.RemoteOutputFetch.FetchRemoteBatchData(batchId, batchEpochNumber, from) =>
        if (outputFetchRecentlyServedRequests.isSuppressed((from, batchId))) {
          logger.info(
            s"$messageType: dropping recently-served duplicate fetch request for batch $batchId from $from"
          )
        } else
          outputFetchProtocolState.incomingBatchRequests
            .updateWith(batchId) {
              case Some(value) =>
                logger.debug(
                  s"$messageType: $from also requested batch $batchId (already fetching), noting"
                )
                Some(value.+(from))
              case None =>
                logger.debug(
                  s"$messageType received from $from first request for batch $batchId, loading it"
                )
                // It's safe to run the fetch before setting the `incomingBatchRequests` entry
                //  because modules are single-threaded and the completion message will be
                //  processed afterward.
                pipeToSelf(
                  availabilityStore.fetchBatches(
                    Seq(BatchIdAndEpochNumber(batchId, batchEpochNumber))
                  )
                ) {
                  case Failure(exception) =>
                    abort(s"failed to fetch batch $batchId", exception)
                  case Success(result) =>
                    result match {
                      case AvailabilityStore.MissingBatches(_) =>
                        Availability.LocalOutputFetch.AttemptedBatchDataLoadForNode(batchId, None)
                      case AvailabilityStore.AllBatches(Seq((_, result))) =>
                        Availability.LocalOutputFetch.AttemptedBatchDataLoadForNode(
                          batchId,
                          Some(result),
                        )
                      case AvailabilityStore.AllBatches(batches) =>
                        abort(s"Wrong batches fetched. Requested only $batchId, got $batches")
                    }
                }
                Some(Set(from))
            }
            .discard

      case message: Availability.RemoteOutputFetch.RemoteBatchDataFetched =>
        handleRemoteBatchDataFetched(message)
    }
  }

  private def handleRemoteBatchDataFetched(
      message: Availability.RemoteOutputFetch.RemoteBatchDataFetched
  )(implicit
      context: E#ActorContextT[Availability.Message[E]],
      traceContext: TraceContext,
  ): Unit = {
    lazy val messageType = shortType(message)
    val signedBatchId = message.batchId

    outputFetchProtocolState.localOutputMissingBatches.get(signedBatchId) match {
      case Some(_)
          if outputFetchProtocolState.pendingRemoteBatchIdsToValidate.contains(signedBatchId) ||
            outputFetchProtocolState.pendingRemoteBatchIdsToStore.contains(signedBatchId) =>
        // A response for this batch is already being validated or stored. Validating (i.e. hashing)
        //  it again would duplicate the expensive hashing work and could later trigger a duplicate
        //  store, so we suppress it.
        logger.debug(
          s"$messageType: received batch with ID $signedBatchId " +
            "but it is already being validated or stored, ignoring"
        )
      case Some(_) =>
        val batch = message.batch
        val from = message.from
        val timeWeReceivedResponse = Instant.now()
        // Remotely fetched batches only need to be validated for their hash, to make sure we are getting
        //  the right payload, i.e., the one that matches the batch id. Otherwise, the payload being right,
        //  all the other validations have already been previously performed in a way
        //  that generated the quorum and proof-of-availability.
        //
        //  However, recomputing the batch ID hashes the whole batch payload, which can be expensive and, during
        //  state transfer, happens for many batches in quick succession. We therefore perform it off
        //  the actor thread and continue handling (which mutates state) once the result is piped back.
        //  Validation is tracked as an in-flight phase before it is scheduled, so that a fetch timeout
        //  firing while hashing is still in progress does not start a duplicate download.
        outputFetchProtocolState.pendingRemoteBatchIdsToValidate.add(signedBatchId).discard
        val fetchedBatchIdValidationStage =
          metrics.performance.orderingStageLatency.labels.stage.values.availability.hashing.FetchedBatchIdValidation
        pipeToSelf(
          context.runAsync(
            fetchedBatchIdValidationStage,
            () => BatchId.from(batch, logger),
            orderingStage = Some(fetchedBatchIdValidationStage),
          )
        ) {
          case Failure(exception) =>
            abort(s"Failed to validate fetched batch with signed ID $signedBatchId", exception)
          case Success(computedBatchId) =>
            Availability.LocalOutputFetch.LocalFetchedBatchValidated(
              signedBatchId,
              batch,
              from,
              computedBatchId,
              isValid = computedBatchId === signedBatchId,
              timeWeReceivedResponse,
            )
        }
      case None =>
        logger.debug(
          s"$messageType: received batch with signed ID $signedBatchId " +
            "but nobody needs it, ignoring"
        )
    }
  }

  private def handleLocalFetchedBatchValidated(
      messageType: => String,
      validated: Availability.LocalOutputFetch.LocalFetchedBatchValidated,
  )(implicit
      context: E#ActorContextT[Availability.Message[E]],
      traceContext: TraceContext,
  ): Unit = {
    val Availability.LocalOutputFetch.LocalFetchedBatchValidated(
      signedBatchId,
      batch,
      from,
      computedBatchId,
      isValid,
      timeWeReceivedResponse,
    ) = validated
    // Validation has completed, so it is no longer in flight. Clearing the phase here (for both the
    //  valid and the invalid case) is what lets a pending fetch timeout resume retrying if the result
    //  turned out to be invalid.
    outputFetchProtocolState.pendingRemoteBatchIdsToValidate.remove(signedBatchId).discard
    outputFetchProtocolState.localOutputMissingBatches.get(signedBatchId) match {
      case Some(missingBatchStatus) =>
        if (!isValid) {
          emitInvalidMessage(metrics, from)
          logBatchIdDoesntMatchBatchHashWarning(
            stage = "output fetch",
            from,
            signedBatchId,
            computedBatchId,
          )
          // The validation phase has been cleared above, so the pending (or rescheduled) fetch
          //  timeout for this batch will resume retrying from another node.
        } else {
          logger.debug(s"$messageType: received $signedBatchId, persisting it")
          outputFetchProtocolState.pendingRemoteBatchIdsToStore.add(signedBatchId).discard
          missingBatchStatus.firstTimeWeMadeRequest.get(from).foreach {
            timeWeMadeRequestToThisNode =>
              emitOutputFetchLatency(
                metrics,
                from,
                timeWeMadeRequestToThisNode,
                timeWeReceivedResponse,
              )
          }
          pipeToSelf(availabilityStore.addBatch(signedBatchId, batch)) {
            case Failure(exception) =>
              abort(s"Failed to add batch $signedBatchId", exception)
            case Success(_) =>
              Availability.LocalOutputFetch.FetchedBatchStored(signedBatchId)
          }
        }
      case None =>
        logger.debug(
          s"$messageType: validated $signedBatchId but nobody needs it anymore, ignoring"
        )
    }
  }

  @SuppressWarnings(Array("org.wartremover.warts.Return"))
  private def fetchBatchDataFromNodes(
      actingOnMessageType: => String,
      proofOfAvailability: ProofOfAvailability,
      orderingMode: OrderingMode,
  )(implicit
      context: E#ActorContextT[Availability.Message[E]],
      traceContext: TraceContext,
  ): Unit = {
    if (outputFetchProtocolState.localOutputMissingBatches.contains(proofOfAvailability.batchId)) {
      logger.debug(
        s"$actingOnMessageType: already trying to download ${proofOfAvailability.batchId}, ignoring"
      )
      return
    }
    if (proofOfAvailability.acks.isEmpty) {
      logger.error(s"$actingOnMessageType: proof of availability is missing, ignoring")
      return
    }
    val (firstChoiceRecipientsPool, secondChoiceRecipientsPool) =
      computePossibleFetchRequestRecipients(orderingMode, proofOfAvailability.acks)
    logger.debug(
      s"$actingOnMessageType: fetching ${proofOfAvailability.batchId} through remote nodes"
    )
    val missingBatchStatus = MissingBatchStatus(
      proofOfAvailability.batchId,
      proofOfAvailability,
      numberOfAttempts = 1,
      jitterStream = jitterConstructor(config, random),
      orderingMode,
      firstTimeWeMadeRequest = Map.empty,
    )
    outputFetchProtocolState.localOutputMissingBatches.update(
      proofOfAvailability.batchId,
      missingBatchStatus,
    )
    startDownload(
      proofOfAvailability.batchId,
      firstChoiceRecipientsPool,
      secondChoiceRecipientsPool,
      proofOfAvailability.epochNumber,
      missingBatchStatus.calculateTimeout(),
      nodesThatTimedOut = Seq.empty,
    )
  }

  private def updateOutputFetchStatus(
      newlyReceivedBatchId: BatchId
  )(implicit
      context: E#ActorContextT[Availability.Message[E]],
      traceContext: TraceContext,
  ): Unit = {
    outputFetchProtocolState.pendingBatchesRequests.foreach { request =>
      request.missingBatches.remove(newlyReceivedBatchId).discard
      if (request.missingBatches.isEmpty) {
        // we got the last batch needed from an output-module request,
        // but we don't have the data for the batches in memory so we ask the availability store
        fetchBatchesForOutputRequest(request)
      }
    }
    outputFetchProtocolState.removeRequestsWithNoMissingBatches()
  }

  private def fetchBatchesForOutputRequest(
      request: BatchesRequest
  )(implicit
      context: E#ActorContextT[Availability.Message[E]],
      traceContext: TraceContext,
  ): Unit =
    pipeToSelf(
      availabilityStore.fetchBatches(
        request.proofs.map(poa => BatchIdAndEpochNumber(poa.batchId, poa.epochNumber))
      )
    ) {
      case Failure(exception) =>
        abort(s"Failed to load batches ${request.proofs.map(_.batchId)}", exception)
      case Success(result) =>
        Availability.LocalOutputFetch.FetchedBlockDataFromStorage(request, result)
    }

  @SuppressWarnings(Array("org.wartremover.warts.Return"))
  private def startDownload(
      batchId: BatchId,
      firstChoiceRecipientsPool: Seq[BftNodeId],
      secondChoiceRecipientsPool: Option[Seq[BftNodeId]],
      epochNumber: EpochNumber,
      timeout: FiniteDuration,
      nodesThatTimedOut: Seq[BftNodeId],
  )(implicit
      context: E#ActorContextT[Availability.Message[E]],
      traceContext: TraceContext,
  ): Unit = {

    def sendToRandomAuthenticatedWithWorkflowBlacklisting(
        message: RemoteProtocolMessage,
        firstChoiceRecipientsPool: Seq[BftNodeId],
        secondChoiceRecipientsPool: Option[Seq[BftNodeId]],
        nodesThatTimedOut: Seq[BftNodeId],
        onRecipientsDecision: Option[Seq[BftNodeId] => Unit],
        howManyRecipients: PositiveInt,
    )(implicit
        context: E#ActorContextT[Availability.Message[E]],
        traceContext: TraceContext,
    ): Unit =
      pipeToSelf(
        activeCryptoProvider.signMessage(
          message,
          AuthenticatedMessageType.BftSignedAvailabilityMessage,
        )
      )(
        handleFailure(s"Can't sign message $message") { signedMessage =>
          dependencies.p2pNetworkOut.asyncSend(
            P2PNetworkOut.SendToRandomAuthenticated(
              P2PNetworkOut.BftOrderingNetworkMessage.AvailabilityMessage(signedMessage),
              firstChoiceRecipientsPool,
              secondChoiceRecipientsPool,
              Some(FetchBatchesSingleWorkflowId),
              nodesThatTimedOut,
              onRecipientsDecision,
              howManyRecipients,
            )
          )
          Availability.NoOp
        }
      )

    if (
      firstChoiceRecipientsPool.isEmpty && secondChoiceRecipientsPool.getOrElse(Seq.empty).isEmpty
    ) {
      logger.warn(
        s"Can't fetch batch $batchId, no possible recipients available to request it from"
      )
      return
    }

    val timeWhenDoingRequest = Instant.now()
    sendToRandomAuthenticatedWithWorkflowBlacklisting(
      Availability.RemoteOutputFetch.FetchRemoteBatchData
        .create(batchId, epochNumber, from = thisNode),
      firstChoiceRecipientsPool,
      secondChoiceRecipientsPool,
      nodesThatTimedOut,
      onRecipientsDecision = Some { chosenRecipients =>
        context.self.asyncSend(
          Availability.LocalOutputFetch
            .PickedRecipientsForFetch(chosenRecipients, batchId, timeWhenDoingRequest)
        )
        context
          .delayedEvent(
            timeout,
            Availability.LocalOutputFetch
              .FetchRemoteBatchDataTimeout(chosenRecipients, batchId, epochNumber, timeout),
          )
          .discard
      },
      howManyRecipients = config.outputFetchHowManyRecipients,
    )
  }

  // Computes a first-choice and second-choice pool of recipients for a batch request,
  //  based on the ordering mode and the acks received for that batch.
  private def computePossibleFetchRequestRecipients(
      orderingMode: OrderingMode,
      acks: Seq[AvailabilityAck],
  ): (Seq[BftNodeId], Option[Seq[BftNodeId]]) =
    if (orderingMode.isStateTransfer) {
      extractNodes(acksO = None) -> None // Already considering all nodes in the relevant topology
    } else {
      val nodesFromPoA = extractNodes(Some(acks))
      // During consensus, consider asking a node not in the PoA if nodes in the PoA are unreachable or blacklisted,
      //  as other nodes may have been able to fetch the batch and could provide it to us.
      val secondChoiceFetchRequestRecipientsPool = extractNodes(acksO = None).diff(nodesFromPoA)
      nodesFromPoA -> Option.when(secondChoiceFetchRequestRecipientsPool.nonEmpty)(
        secondChoiceFetchRequestRecipientsPool
      )
    }

  private def extractNodes(acksO: Option[Seq[AvailabilityAck]]): Seq[BftNodeId] =
    acksO.fold {
      activeMembership.otherNodes.toSeq
    } { acks =>
      acks.map(_.from)
    }

  private def initiateMempoolPull(
      actingOnMessageType: => String
  )(implicit traceContext: TraceContext): Unit = {
    recordStartWaitIfIdle()
    val maxBatchesPerBlockProposal =
      activeMembership.orderingTopology.sequencingParameters.maxBatchesPerBlockProposal
    // we tell mempool we want enough batches to fill up a proposal in order to make up for the one we just created
    // times the multiplier in order to try to disseminate-ahead batches for a following proposal
    val atMost = maxBatchesPerBlockProposal * DisseminateAheadMultiplier -
      // if we have pending batches for ordering we subtract them in order for this buffer to not grow indefinitely
      disseminationProtocolState.disseminationProgress.size
    if (atMost > 0) {
      logger.debug(s"$actingOnMessageType: requesting at most $atMost batches from local mempool")
      dependencies.mempool.asyncSend(Mempool.CreateLocalBatches(atMost.toShort))
    }
  }

  private def recordStartWaitIfIdle(): Unit = {
    import disseminationProtocolState.*
    if (
      nextToBeProvidedToConsensus.maxBatchesPerProposal.nonEmpty &&
      disseminationProtocolState.disseminationCompleteView.isEmpty &&
      disseminationProgress.isEmpty
    )
      waitingForBatchSince = Some(Instant.now)
  }

  private def handleFailure[ErrorType, Result](
      errorString: => String
  )(handle: Result => Availability.Message[E])(implicit
      context: E#ActorContextT[Availability.Message[E]],
      traceContext: TraceContext,
  ): Try[Either[ErrorType, Result]] => Availability.Message[E] = {
    case Failure(exception) =>
      abort(errorString, exception)
    case Success(Left(exception)) =>
      abort(errorString ++ s": $exception")
    case Success(Right(value)) =>
      handle(value)
  }

  private def send(message: RemoteProtocolMessage, to: BftNodeId)(implicit
      context: E#ActorContextT[Availability.Message[E]],
      traceContext: TraceContext,
  ): Unit =
    pipeToSelf(
      activeCryptoProvider.signMessage(
        message,
        AuthenticatedMessageType.BftSignedAvailabilityMessage,
      )
    )(
      handleFailure(s"Can't sign message $message") { signedMessage =>
        dependencies.p2pNetworkOut.asyncSend(
          P2PNetworkOut.send(
            P2PNetworkOut.BftOrderingNetworkMessage.AvailabilityMessage(signedMessage),
            to,
          )
        )
        Availability.NoOp
      }
    )

  private def multicast(message: RemoteProtocolMessage, nodes: Set[BftNodeId])(implicit
      context: E#ActorContextT[Availability.Message[E]],
      traceContext: TraceContext,
  ): Unit =
    pipeToSelf(
      activeCryptoProvider.signMessage(
        message,
        AuthenticatedMessageType.BftSignedAvailabilityMessage,
      )
    )(
      handleFailure(s"Can't sign message $message") { signedMessage =>
        dependencies.p2pNetworkOut.asyncSend(
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.AvailabilityMessage(signedMessage),
            nodes,
          )
        )
        Availability.NoOp
      }
    )

  /** Validates a batch received from a remote node, returning a log action if the batch is invalid.
    */
  private def validateRemotelyDisseminatedBatch(
      batchId: BatchId,
      batch: OrderingRequestBatch,
      from: BftNodeId,
  )(implicit traceContext: TraceContext): Either[() => Unit, Unit] =
    (for {
      _ <- validateBatchId(batchId, batch, from)

      // We use this node's current topology to infer maxRequestsInBatch and maxRequestPayloadBytes used for
      // validating batches being disseminated, instead of the topology based on the batch's epoch number, for a few reasons:
      //  1. Keeping track of a history of ordering topology by epoch is overly complex and in some cases impossible
      //  2. We support batches with future epoch numbers, in which case there is no available ordering topology yet
      //  3. Gathering a quorum of validated batches that form a proof-of-availability such that each node used its most
      //    recent topology is a good enough proof and much simpler.
      //  4. Fetched batches do not run this validation again, so there is no risk of a changing topology between dissemination and fetching
      //    causing a node to reject a fetched batch and get stuck.
      topology = activeMembership.orderingTopology

      maxRequestsInBatch = topology.sequencingParameters.maxRequestsInBatch
      _ <- Either.cond(
        batch.requests.sizeIs <= maxRequestsInBatch.toInt,
        (), {
          emitInvalidMessage(metrics, from)
          () =>
            logger.warn(
              s"Batch $batchId from '$from' contains more requests (${batch.requests.size}) than allowed " +
                s"($maxRequestsInBatch), skipping"
            )
        },
      )

      maxRequestPayloadBytes = topology.maxRequestPayloadBytes.value
      _ <- {
        Either.cond(
          batch.requests.map(_.value.payload).forall(_.size() <= maxRequestPayloadBytes),
          (), {
            emitInvalidMessage(metrics, from)
            () =>
              logger.warn(
                s"Batch $batchId from '$from' contains one or more batches that exceed the maximum " +
                  s"allowed request size bytes ($maxRequestPayloadBytes), skipping"
              )
          },
        )
      }

      _ <- Either.cond(
        !checkTags || batch.requests.map(_.value).forall(_.isTagValid),
        (), {
          emitInvalidMessage(metrics, from)
          () =>
            logger.warn(
              s"Batch $batchId from '$from' contains requests with invalid tags, valid tags are: (${OrderingRequest.ValidTags
                  .mkString(", ")}); skipping"
            )
        },
      )

      // Defense in depth: parsing already rejects such batches, but this keeps the bound next to the
      //  validity window checks below and covers batches that are not parsed (e.g., in simulation tests).
      _ <- Either.cond(
        Bootstrap.isValidEpochNumber(batch.epochNumber),
        (), {
          emitInvalidMessage(metrics, from)
          () =>
            logger.warn(
              s"Batch $batchId from '$from' has epoch number ${batch.epochNumber} below the bootstrap " +
                s"epoch number ${Bootstrap.BootstrapEpochNumber}, skipping"
            )
        },
      )

      _ <- Either.cond(
        batch.epochNumber > lastKnownEpochNumber - BatchValidityDurationEpochs,
        (), {
          emitInvalidMessage(metrics, from)
          () =>
            logger.info(
              s"Batch $batchId from '$from' contains an expired batch at epoch number ${batch.epochNumber} " +
                s"which is $BatchValidityDurationEpochs " +
                s"epochs or more older than last known epoch $lastKnownEpochNumber, skipping"
            )
        },
      )

      _ <- Either.cond(
        batch.epochNumber < lastKnownEpochNumber + OrderingRequestBatch.BatchValidityDurationEpochs * 2,
        (), {
          emitInvalidMessage(metrics, from)
          () =>
            logger.info(
              s"Batch $batchId from '$from' contains a batch whose epoch number ${batch.epochNumber} is too far in the future " +
                s"compared to last known epoch $lastKnownEpochNumber, skipping"
            )
        },
      )
    } yield ())

  private def logBatchIdDoesntMatchBatchHashWarning(
      stage: String,
      from: BftNodeId,
      signedBatchId: BatchId,
      computedBatchId: BatchId,
  )(implicit
      traceContext: TraceContext
  ): Unit =
    logger.warn(
      s"$stage: signed batch ID $signedBatchId doesn't match " +
        s"computed batch ID $computedBatchId for remote batch from $from, skipping"
    )

  private def validateBatchId(
      receivedBatchId: BatchId,
      batch: OrderingRequestBatch,
      from: BftNodeId,
  )(implicit traceContext: TraceContext): Either[() => Unit, Unit] = {
    val computedBatchId = BatchId.from(batch, logger)
    Either.cond(
      computedBatchId === receivedBatchId,
      (), {
        emitInvalidMessage(metrics, from)
        () =>
          logBatchIdDoesntMatchBatchHashWarning(
            stage = "dissemination",
            from,
            receivedBatchId,
            computedBatchId,
          )
      },
    )
  }

  /** Validates whether a batch received from a remote node exceeds the dissemination quota for that
    * node, returning a log action if the batch is invalid.
    */
  private def validateDisseminationQuota(
      batchId: BatchId,
      from: BftNodeId,
  )(implicit traceContext: TraceContext): Either[() => Unit, Unit] = Either
    .cond(
      disseminationProtocolState.disseminationQuotas
        .canAcceptForNode(from, batchId, config.availabilityMaxNonOrderedBatchesPerNode.toInt),
      (), {
        emitInvalidMessage(metrics, from)
        () =>
          logger.info(
            s"Batch $batchId from '$from' cannot be taken because we have reached the limit of ${config.availabilityMaxNonOrderedBatchesPerNode} unordered and unexpired batches from " +
              s"this node that we can hold on to, skipping"
          )
      },
    )

  private def emitBatchWaitLatency(): Unit = {
    import metrics.performance.orderingStageLatency.*
    val now = Instant.now()
    emitOrderingStageLatency(
      labels.stage.values.availability.BatchWait,
      // Always emit batch wait latency for dashboard clarity, even if 0
      startInstant = waitingForBatchSince.orElse(Some(now)),
      endInstant = now,
      cleanup = () => waitingForBatchSince = None,
    )
  }

  private def emitBatchAvailabilityTotalLatency(
      readyForOrderingInstant: Option[Instant],
      end: Instant,
  ): Unit = {
    import metrics.performance.orderingStageLatency.*
    emitOrderingStageLatency(
      labels.stage.values.BatchAvailabilityTotal,
      readyForOrderingInstant,
      end,
    )
  }

  private def emitBatchDisseminationLatency(
      disseminationProgress: DisseminationStatus
  ): Unit = {
    import metrics.performance.orderingStageLatency.*
    emitOrderingStageLatency(
      labels.stage.values.availability.BatchDissemination,
      disseminationProgress.availabilityEnterInstant,
    )
  }

  private def emitBatchesQueuedForBlockInclusionLatencies(
      batchesToBeProposed: Iterable[(BatchId, DisseminationStatus.Complete)]
  ): Unit = {
    val now = Instant.now
    import metrics.performance.orderingStageLatency.*
    batchesToBeProposed
      .map(_._2.readyForOrderingInstant)
      .foreach(
        emitOrderingStageLatency(
          labels.stage.values.availability.dissemination.BatchQueuedForBlockInclusion,
          _,
          now,
        )
      )
  }

  private def emitBatchValidationLatency(validationStart: Instant): Unit = {
    import metrics.performance.orderingStageLatency.*
    emitOrderingStageLatency(
      labels.stage.values.availability.dissemination.BatchValidation,
      Some(validationStart),
    )
  }

  private def emitLocalBatchIdComputationLatency(computeBatchId: => BatchId): BatchId = {
    import metrics.performance.orderingStageLatency.*
    emitOrderingStageLatency(
      labels.stage.values.availability.hashing.LocalBatchIdComputation,
      () => computeBatchId,
    )
  }

  @VisibleForTesting
  def getOutputFetchRecentlyServedRequests: Map[(BftNodeId, BatchId), Long] =
    outputFetchRecentlyServedRequests.toMap
}

object AvailabilityModule {

  private[bftordering] def hasDisseminationQuorum(
      orderingTopology: OrderingTopology,
      votes: Int,
  ): Boolean =
    orderingTopology.hasWeakQuorum(votes)

  private[bftordering] def quorum(numberOfNodes: Int): Int =
    OrderingTopology.weakQuorumSize(numberOfNodes)

  def parseNetworkMessage(
      pvv: ProtocolVersionValidation,
      limits: BftOrdererLimitsView,
      protoSignedMessage: v30.SignedMessage,
      sentBy: BftNodeId,
  ): ParsingResult[Availability.UnverifiedProtocolMessage] =
    SignedMessage
      .fromProtoV30(
        pvv,
        SignedMessageContentParser.fromCompanion(RemoteProtocolMessage)(claimedOriginator =>
          AvailabilityDeserializationContext(claimedOriginator, limits)
        ),
      )(protoSignedMessage)
      .map(Availability.UnverifiedProtocolMessage(_, sentBy))

  @VisibleForTesting
  private[availability] val DisseminateAheadMultiplier = 2

  @VisibleForTesting
  private[availability] val FetchBatchesSingleWorkflowId =
    WorkflowId("FetchBatchesSingleWorkflowId")
}
