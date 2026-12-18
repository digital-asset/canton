// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.statetransfer

import cats.syntax.eq.*
import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.synchronizer.metrics.BftOrderingMetrics
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.BftBlockOrdererConfig
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.crypto.CryptoProvider
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.TimeoutManager
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.TimeoutManager.ConstantTimeout
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.data.EpochStore
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.Env
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.{
  BftNodeId,
  EpochNumber,
  WorkflowId,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.SignedMessage
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.availability.OrderingBlock
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.CommitCertificate
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.iss.EpochInfo
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.{
  Membership,
  OrderingTopologyInfo,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.Consensus.StateTransferMessage
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.Consensus.StateTransferMessage.{
  BlockTransferResponse,
  StateTransferTimeout,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.dependencies.ConsensusModuleDependencies
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.{
  Consensus,
  Output,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.FairBoundedQueue
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.FairBoundedQueue.BudgetProvider
import com.digitalasset.canton.tracing.{TraceContext, Traced}
import com.digitalasset.canton.util.SingleUseCell
import com.digitalasset.canton.util.collection.BoundedQueue.DropStrategy
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.nonempty.NonEmpty
import com.google.common.annotations.VisibleForTesting

import java.time.Instant
import scala.util.{Failure, Success}

/** Manages a single state transfer instance in a client role and multiple state transfer instances
  * in a server role.
  *
  * It is meant to be used by Consensus behaviors only and is not thread-safe.
  *
  * Design document: https://docs.google.com/document/d/1oB1KtnpM7OiNDWQoRUL0NuoEFJYUjg58ECYIjSi4sIM
  */
class StateTransferManager[E <: Env[E]](
    thisNode: BftNodeId,
    dependencies: ConsensusModuleDependencies[E],
    epochStore: EpochStore[E],
    workflowId: WorkflowId,
    metrics: BftOrderingMetrics,
    override val loggerFactory: NamedLoggerFactory,
)(
    private val maybeCustomTimeoutManager: Option[
      TimeoutManager[E, Consensus.Message[E], StateTransferTimeout, String]
    ] = None
)(implicit
    synchronizerProtocolVersion: ProtocolVersion,
    config: BftBlockOrdererConfig,
    mc: MetricsContext,
) extends NamedLogging {

  private val stateTransferStartEpoch = new SingleUseCell[EpochNumber]

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private var waitingForEpochTransfer: Option[Instant] = None

  // `StateTransferBehavior` ensures that we only transfer one epoch at a time, but tracking the blocks to verify
  //  per epoch makes the completion detection robust against stale or duplicate messages and reduces coupling
  //  to invariants offered by `StateTransferBehavior`.
  //  Supporting true concurrent multi-epoch transfers would also require per-epoch timeouts and latency tracking.
  private val epochToBlockNumbersToVerify =
    scala.collection.mutable.Map.empty[EpochNumber, scala.collection.mutable.Set[Long]]

  private val validator = new StateTransferMessageValidator[E](metrics, loggerFactory)

  private val messageSender = new StateTransferMessageSender[E](
    thisNode,
    dependencies,
    epochStore,
    workflowId,
    loggerFactory,
  )

  private val timeoutManager = maybeCustomTimeoutManager.getOrElse(
    new TimeoutManager[E, Consensus.Message[E], StateTransferTimeout, String](
      loggerFactory,
      ConstantTimeout(config.epochStateTransferRetryTimeout),
      timeoutId = "state transfer",
      timeoutMetric = None,
    )
  )

  private case class DelayedStateTransferMessage(
      forEpoch: EpochNumber,
      message: StateTransferMessage.UnverifiedStateTransferMessage,
  )
  private val postponedResponses = new FairBoundedQueue[DelayedStateTransferMessage](
    config.epochStateTransferFutureEpochQueueMaxSize,
    config.epochStateTransferFutureEpochQueuePerNodeQuota,
    DropStrategy.DropNewest,
    budgetProvider =
      BudgetProvider(config.epochStateTransferFutureEpochQueueMaxTotalItemSizePerNodeQuota),
    itemSizeOf =
      if (config.epochStateTransferFutureEpochQueueMaxTotalItemSizePerNodeQuota.isDefined) { x =>
        x.message.signedMessage.toProtoV30.serializedSize
      } else { _ => 0 },
  )
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private var highestEpochWeSpeculativelyRequestedBlocksOf: Option[EpochNumber] = None

  def inStateTransfer: Boolean = stateTransferStartEpoch.isDefined

  def startCatchUp(
      membership: Membership,
      cryptoProvider: CryptoProvider[E],
      latestCompletedEpoch: EpochStore.Epoch,
      startEpoch: EpochNumber,
  )(abort: String => Nothing)(implicit
      context: E#ActorContextT[Consensus.Message[E]],
      traceContext: TraceContext,
  ): Unit =
    if (inStateTransfer) {
      logger.info("State transfer already in progress")
    } else {
      val latestCompletedEpochNumber = latestCompletedEpoch.info.number
      logger.info(
        s"Starting catch-up from epoch $startEpoch, latest completed epoch is $latestCompletedEpochNumber"
      )
      initStateTransfer(startEpoch)(abort)

      initiateSendBlockTransferRequest(
        startEpoch,
        membership,
        cryptoProvider,
        abort,
        nodesThatTimedOut = Seq.empty,
      )
    }

  def stateTransferNewEpoch(
      newEpochNumber: EpochNumber,
      membership: Membership,
      cryptoProvider: CryptoProvider[E],
      nodesThatTimedOut: Seq[BftNodeId],
      targetEpochO: Option[EpochNumber],
  )(
      abort: String => Nothing
  )(implicit context: E#ActorContextT[Consensus.Message[E]], traceContext: TraceContext): Unit = {
    if (inStateTransfer) {
      logger.info(s"State transfer requesting new epoch $newEpochNumber")
    } else {
      logger.info(s"Starting state transfer from epoch $newEpochNumber")
      initStateTransfer(newEpochNumber)(abort)
    }

    val responsesForNewEpoch =
      postponedResponses
        .dequeueAll(_.forEpoch <= newEpochNumber)
        .filter(_.forEpoch === newEpochNumber)

    responsesForNewEpoch
      .foreach(delayedMessage => context.self.asyncSend(delayedMessage.message))

    val distinctBlocksCount =
      responsesForNewEpoch
        .collect {
          case DelayedStateTransferMessage(
                _,
                StateTransferMessage.UnverifiedStateTransferMessage(
                  SignedMessage(message: BlockTransferResponse, _)
                ),
              ) =>
            message.commitCertificates.view
              // A queued (possibly invalid) response may carry certificates from other epochs; only
              //  certificates for the epoch being transferred count towards its completion, otherwise a peer
              //  could suppress the immediate request with foreign-epoch blocks and force a timeout wait.
              .filter(_.prePrepare.message.blockMetadata.epochNumber === newEpochNumber)
              .map(_.prePrepare.message.blockMetadata.blockNumber)
        }
        .flatten
        .toSet
        .size
        .toLong

    if (distinctBlocksCount >= membership.orderingTopology.epochLength) {
      // Speculative block transfer may have already completed all blocks for the epoch:
      //  allow for some time to complete processing postponed messages and transition to consensus,
      //  before sending a new request, in order to avoid unnecessary network traffic.
      logger.info(
        s"All necessary blocks ($distinctBlocksCount) " +
          s"for the new epoch $newEpochNumber may be already available, " +
          s"waiting ${config.epochStateTransferTimeoutForFutureEpoch} before sending a block transfer request"
      )
      val reason =
        s"we had ${responsesForNewEpoch.size} requests saved locally, but local timeout reached so we make new request"
      timeoutManager.scheduleTimeout(
        StateTransferMessage
          .InitiateSendBlockTransferRequest(newEpochNumber, nodesThatTimedOut, reason),
        overrideTimeout = Some(config.epochStateTransferTimeoutForFutureEpoch),
      )
    } else {
      // We don't have everything, so make a new request
      initiateSendBlockTransferRequest(
        newEpochNumber,
        membership,
        cryptoProvider,
        abort,
        nodesThatTimedOut,
      )
    }

    targetEpochO.foreach { targetEpoch =>
      // speculatively send for the next epoch
      (0L until config.epochStateTransferHowManyFutureEpochsToDownloadInParallel.value)
        .map(extra => EpochNumber(newEpochNumber + 1 + extra))
        .filter(epochToTransferFrom =>
          highestEpochWeSpeculativelyRequestedBlocksOf.forall(_ < epochToTransferFrom)
        )
        .filter(_ <= targetEpoch)
        .foreach { epochToTransfer =>
          highestEpochWeSpeculativelyRequestedBlocksOf = Some(
            highestEpochWeSpeculativelyRequestedBlocksOf.fold(
              epochToTransfer
            )(highestSoFar => EpochNumber(highestSoFar.max(epochToTransfer)))
          )
          initiateSendBlockTransferRequest(
            epochToTransfer,
            membership, // Assume it is similar enough
            cryptoProvider,
            abort,
            Seq.empty,
            shouldScheduleTimeout = false,
          )
        }
    }
  }

  private def initiateSendBlockTransferRequest(
      newEpochNumber: EpochNumber,
      membership: Membership,
      cryptoProvider: CryptoProvider[E],
      abort: String => Nothing,
      nodesThatTimedOut: Seq[BftNodeId],
      shouldScheduleTimeout: Boolean = true,
  )(implicit context: E#ActorContextT[Consensus.Message[E]]): Unit = context.withNewTraceContext {
    implicit traceContext =>
      waitingForEpochTransfer = Some(Instant.now)
      val blockTransferRequest =
        StateTransferMessage.BlockTransferRequest.create(newEpochNumber, membership.myId)
      messageSender.signMessage(cryptoProvider, blockTransferRequest) { signedMessage =>
        sendBlockTransferRequest(
          signedMessage,
          membership,
          nodesThatTimedOut,
          shouldScheduleTimeout,
        )(abort)
      }
  }

  private def initStateTransfer(startEpoch: EpochNumber)(abort: String => Nothing): Unit =
    stateTransferStartEpoch
      .putIfAbsent(startEpoch)
      .foreach(_ =>
        abort(
          "Internal inconsistency: state transfer manager in a client role should not be reused"
        )
      )

  private def extractCommitCertificates(
      message: StateTransferMessage.StateTransferNetworkMessage
  ): Option[(StateTransferMessage.BlockTransferResponse, NonEmpty[Seq[CommitCertificate]])] =
    message match {
      case _: StateTransferMessage.BlockTransferRequest => None
      case response: StateTransferMessage.BlockTransferResponse =>
        NonEmpty.from(response.commitCertificates).map(response -> _)
    }

  private def isStrictlyWithinFutureWindow(
      commitCertificate: CommitCertificate,
      latestCompletedEpoch: EpochNumber,
  ): Boolean = {
    val epochOfCommitCertificate = commitCertificate.prePrepare.message.blockMetadata.epochNumber
    val epochWeAreCurrentlyTransferring = latestCompletedEpoch + 1
    val windowSize = config.epochStateTransferHowManyFutureEpochsToDownloadInParallel.value

    inStateTransfer && // We should only accept future epoch blocks if we are in state transfer
    epochWeAreCurrentlyTransferring < epochOfCommitCertificate &&
    epochOfCommitCertificate <= epochWeAreCurrentlyTransferring + windowSize
  }

  /** Handles a state transfer message; if it's a response, it's handled in the context of the epoch
    * being currently state transferred by [[StateTransferBehavior]], which transfers epochs in
    * number sequence one at a time. Non-compliant attempts to send us responses for blocks that are
    * not in the current epoch will be caught by the validator.
    *
    * @return
    *   a [[StateTransferMessageResult]] indicating the result of handling the message
    */
  def handleStateTransferMessage(
      message: Consensus.StateTransferMessage,
      topologyInfo: OrderingTopologyInfo[E],
      latestCompletedEpoch: EpochStore.Epoch,
      currentEpochInfo: EpochInfo,
  )(abort: String => Nothing)(implicit
      context: E#ActorContextT[Consensus.Message[E]],
      traceContext: TraceContext,
  ): StateTransferMessageResult =
    message match {
      case msg @ StateTransferMessage.UnverifiedStateTransferMessage(unverifiedMessage) =>
        extractCommitCertificates(unverifiedMessage.message) match {
          // All commit certificates in a single correct response share the same epoch
          //  (one epoch is transferred at a time), so it's enough to check the first one against the future window.
          case Some((response, commitCerts))
              if isStrictlyWithinFutureWindow(
                commitCerts.head1,
                latestCompletedEpoch.info.number,
              ) =>
            val epochNumber =
              commitCerts.head1.prePrepare.message.blockMetadata.epochNumber
            validator.validateBlockTransferResponse(
              response = response,
              latestLocallyCompletedEpoch = EpochNumber(epochNumber - 1), //
              membership = topologyInfo.currentMembership,
            ) match {
              case Left(_) =>
              // if the commit certificates don't validate we will not early fetch them (but they might validate later
              // due to topology change so we still add them to the postponed queue).

              case Right(()) =>
                // verify the CCs in the current epoch if this succeeds we will send BlockConsensusStarted to Output
                commitCerts.foreach { cc =>
                  validator.verifyCommitCertificateSignatures(
                    cc,
                    msg.signedMessage.from,
                    topologyInfo,
                    currentEpochInfo,
                    isForFutureEpoch = true,
                  )
                }
            }

            postponedResponses
              .enqueue(
                unverifiedMessage.from,
                DelayedStateTransferMessage(
                  epochNumber,
                  msg,
                ),
              )
              .discard
            StateTransferMessageResult.Continue

          case _ =>
            validator.validateUnverifiedStateTransferNetworkMessage(
              unverifiedMessage,
              latestCompletedEpoch.info.number,
              topologyInfo,
            )
        }

      case StateTransferMessage.VerifiedStateTransferMessage(message) =>
        handleStateTransferNetworkMessage(
          message,
          topologyInfo,
          latestCompletedEpoch,
          currentEpochInfo,
        )

      case StateTransferMessage.RetryBlockTransferRequest(request, nodeThatTimedOutO) =>
        logger.info(s"Retrying block transfer request for epoch ${request.message.epoch}")
        sendBlockTransferRequest(request, topologyInfo.currentMembership, nodeThatTimedOutO.toList)(
          abort
        )
        StateTransferMessageResult.Continue

      case StateTransferMessage.InitiateSendBlockTransferRequest(
            newEpochNumber,
            nodesThatTimedOut,
            reason,
          ) =>
        logger.info(
          s"Initiating state transfer for $newEpochNumber (nodesThatTimedOut: $nodesThatTimedOut): $reason"
        )
        initiateSendBlockTransferRequest(
          newEpochNumber,
          topologyInfo.currentMembership,
          topologyInfo.currentCryptoProvider,
          abort,
          nodesThatTimedOut,
        )
        StateTransferMessageResult.Continue

      case StateTransferMessage.BlockVerified(
            commitCert,
            currentEpochInfo,
            from,
            isForFutureEpoch,
          ) =>
        if (isForFutureEpoch) {
          // A future block verified in current epoch, we can instruct Output module to start pre-fetch the batches.
          // The block have not yet been verified in the future epoch, so we do not store it yet.
          val prePrepare = commitCert.prePrepare.message
          dependencies.output.asyncSend(
            Output.BlockConsensusStarted(
              prePrepare.blockMetadata.blockNumber,
              prePrepare.from,
              OrderingBlock(
                prePrepare.block.proofs
              ),
            )
          )
          StateTransferMessageResult.Continue
        } else {
          val currentEpochNumber = currentEpochInfo.number
          // Ensure we track the blocks to verify for the current epoch
          val blockNumbersToVerify = epochToBlockNumbersToVerify.getOrElseUpdate(
            currentEpochNumber,
            scala.collection.mutable.Set.from(
              currentEpochInfo.startBlockNumber to currentEpochInfo.lastBlockNumber
            ),
          )
          val prePrepare = commitCert.prePrepare.message
          val blockMetadata = prePrepare.blockMetadata
          val blockNumber = blockMetadata.blockNumber
          blockNumbersToVerify -= blockNumber
          if (blockNumbersToVerify.isEmpty) {
            // Epoch blocks transfer complete, cancel the timeout and clean up the state
            cancelTimeoutForEpoch(currentEpochNumber)
            epochToBlockNumbersToVerify.remove(currentEpochNumber).discard
          }
          storeBlock(commitCert, currentEpochInfo, from)
        }

      case StateTransferMessage.BlockStored(commitCert, currentEpochInfo, from) =>
        if (inStateTransfer) {
          handleStoredBlock(commitCert, currentEpochInfo)
        } else {
          logger.info(
            s"Stored block ${commitCert.prePrepare.message.blockMetadata} from '$from' while not in state transfer"
          )
        }
        StateTransferMessageResult.Continue
    }

  def cancelTimeoutForEpoch(epochNumber: EpochNumber)(implicit
      traceContext: TraceContext
  ): Unit = {
    logger.debug(s"State transfer cancelling a timeout for epoch $epochNumber")
    timeoutManager.cancelTimeoutIf { timeout =>
      // it is possible we moved to a new epoch while asynchronously verifying a redundant old block. That could cause
      // confusion, and we would cancel the timeout for the new epoch rather than the old. So we check that the current
      // timeout is not for an epoch higher than we cancel.
      timeout.timeoutIsForEpoch <= epochNumber
    }
  }

  def emitEpochTransferLatency(epochNumber: EpochNumber)(implicit
      traceContext: TraceContext
  ): Unit = {
    logger.debug(s"Epoch $epochNumber has been fully transferred")
    import metrics.performance.orderingStageLatency.*
    val now = Instant.now()
    emitOrderingStageLatency(
      labels.stage.values.consensus.stateTransfer.TotalEpochTransferLatency,
      // Always emit batch wait latency for dashboard clarity, even if 0
      startInstant = waitingForEpochTransfer.orElse(Some(now)),
      endInstant = now,
      cleanup = () => waitingForEpochTransfer = None,
    )
  }

  private def handleStateTransferNetworkMessage(
      message: Consensus.StateTransferMessage.StateTransferNetworkMessage,
      orderingTopologyInfo: OrderingTopologyInfo[E],
      latestCompletedEpoch: EpochStore.Epoch,
      currentEpochInfo: EpochInfo,
  )(implicit
      context: E#ActorContextT[Consensus.Message[E]],
      traceContext: TraceContext,
  ): StateTransferMessageResult =
    message match {
      case request @ StateTransferMessage.BlockTransferRequest(epoch, from) =>
        logger.info(s"'$from' is requesting block transfer for epoch $epoch")
        messageSender.sendBlockTransferResponses(
          orderingTopologyInfo.currentCryptoProvider,
          to = from,
          request.epoch,
          latestCompletedEpoch,
        )
        StateTransferMessageResult.Continue

      case response: StateTransferMessage.BlockTransferResponse =>
        if (inStateTransfer) {
          handleBlockTransferResponse(
            response,
            orderingTopologyInfo,
            currentEpochInfo,
          )
        } else {
          val blockMetadata =
            response.commitCertificates.map(_.prePrepare.message.blockMetadata)
          logger.info(
            s"Received block transfer response for block(s) $blockMetadata " +
              s"from ${response.from} while not in state transfer; ignoring unneeded response"
          )
          StateTransferMessageResult.Continue
        }
    }

  private def sendBlockTransferRequest(
      request: SignedMessage[StateTransferMessage.BlockTransferRequest],
      membership: Membership,
      nodesThatTimedOut: Seq[BftNodeId],
      shouldScheduleTimeout: Boolean = true,
  )(abort: String => Nothing)(implicit
      context: E#ActorContextT[Consensus.Message[E]],
      traceContext: TraceContext,
  ): Unit =
    if (inStateTransfer) {
      val possibleRecipients = membership.otherNodes.toSeq
      if (possibleRecipients.isEmpty)
        abort(
          "Internal inconsistency: there should be at least one serving node to send a block transfer request to"
        )
      logger.debug(
        s"Sending a block transfer request for epoch ${request.message.epoch} to a random " +
          s"authenticated peer among $possibleRecipients (retry interval = ${config.epochStateTransferRetryTimeout})"
      )
      messageSender.sendBlockTransferRequest(
        request,
        possibleRecipients,
        nodesThatTimedOut, // There should always be just one
        Some(chosenRecipients => // There should always be just one
          if (shouldScheduleTimeout) {
            timeoutManager
              .scheduleTimeout(
                StateTransferMessage.RetryBlockTransferRequest(request, chosenRecipients.headOption)
              )
          }
        ),
      )
    } else {
      logger.info("Not sending a block transfer request when not in state transfer (likely a race)")
    }

  private def handleBlockTransferResponse(
      response: StateTransferMessage.BlockTransferResponse,
      orderingTopologyInfo: OrderingTopologyInfo[E],
      currentEpochInfo: EpochInfo,
  )(implicit
      context: E#ActorContextT[Consensus.Message[E]],
      traceContext: TraceContext,
  ): StateTransferMessageResult = {
    val from = response.from
    response.commitCertificates match {
      case Seq() =>
        StateTransferMessageResult.NothingToStateTransfer(from)
      case commitCerts =>
        commitCerts.foreach { commitCert =>
          validator.verifyCommitCertificateSignatures(
            commitCert,
            from,
            orderingTopologyInfo,
            currentEpochInfo,
            isForFutureEpoch = false,
          )
        }
        StateTransferMessageResult.Continue
    }
  }

  private def storeBlock(
      commitCert: CommitCertificate,
      currentEpochInfo: EpochInfo,
      from: BftNodeId,
  )(implicit
      context: E#ActorContextT[Consensus.Message[E]],
      traceContext: TraceContext,
  ): StateTransferMessageResult = {
    context.pipeToSelf(
      epochStore.addOrderedBlockAtomically(commitCert.prePrepare, commitCert.commits.map(Traced(_)))
    ) {
      case Success(_) =>
        Some(StateTransferMessage.BlockStored(commitCert, currentEpochInfo, from))
      case Failure(exception) =>
        Some(Consensus.ConsensusMessage.AsyncException(exception))
    }
    StateTransferMessageResult.Continue
  }

  private def handleStoredBlock(
      commitCert: CommitCertificate,
      currentEpochInfo: EpochInfo,
  )(implicit traceContext: TraceContext): Unit = {
    val prePrepare = commitCert.prePrepare.message
    val blockMetadata = prePrepare.blockMetadata
    val isBlockLastInEpoch = blockMetadata.blockNumber === currentEpochInfo.lastBlockNumber

    // Blocks within an epoch can be received and stored out of order, but that's fine because the Output module
    //  orders them (has a Peano queue).
    logger.debug(s"State transfer sending block $blockMetadata to Output")
    messageSender.sendBlockToOutput(prePrepare, isBlockLastInEpoch)
  }

  @VisibleForTesting
  private[statetransfer] def startStateTransferForTesting(startEpoch: EpochNumber)(
      abort: String => Nothing
  ): Unit =
    initStateTransfer(startEpoch)(abort)

  @VisibleForTesting
  private[statetransfer] def getPostponedResponsesForTesting
      : Seq[StateTransferMessage.UnverifiedStateTransferMessage] =
    postponedResponses.dump.map(_.message)
}

sealed trait StateTransferMessageResult extends Product with Serializable
object StateTransferMessageResult {
  // Signals that state transfer is in progress
  case object Continue extends StateTransferMessageResult
  final case class NothingToStateTransfer(from: BftNodeId) extends StateTransferMessageResult
}
