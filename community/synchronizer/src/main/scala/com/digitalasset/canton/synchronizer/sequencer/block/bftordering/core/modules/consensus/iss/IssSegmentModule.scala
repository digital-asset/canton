// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss

import cats.syntax.eq.*
import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.crypto.SyncCryptoError
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.synchronizer.metrics.BftOrderingMetrics
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.crypto.CryptoProvider
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.crypto.CryptoProvider.AuthenticatedMessageType
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.EpochState.Epoch
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.IssSegmentModule.{
  RelativeSegmentLatencyMetric,
  ViewChangeMetric,
  ViewChangeTimeoutCalculator,
  reasonForNotAcceptingProposalsString,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.PbftBlockState.*
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.TimeoutManager.{
  ConstantTimeout,
  TimeoutCalculator,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.data.EpochStore
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.data.EpochStore.EpochInProgress
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.retransmissions.RetransmissionsManager
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.shortType
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.{
  BftNodeId,
  BlockNumber,
  EpochNumber,
  FutureId,
  ViewNumber,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.SignedMessage
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.availability.{
  BatchId,
  OrderingBlock,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.CommitCertificate
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.iss.BlockMetadata
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.SequencingParameters
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.ConsensusSegment.ConsensusMessage.*
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.ConsensusStatus.{
  BlockStatus,
  SegmentStatus,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.{
  Availability,
  Consensus,
  ConsensusSegment,
  ConsensusStatus,
  P2PNetworkOut,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.{
  Env,
  Module,
  ModuleRef,
}
import com.digitalasset.canton.tracing.{TraceContext, Traced}
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.nonempty.NonEmpty
import com.google.common.annotations.VisibleForTesting
import io.opentelemetry.api.trace.{Span, Tracer}

import java.time.{Duration, Instant}
import scala.collection.mutable
import scala.concurrent.duration.FiniteDuration
import scala.util.{Failure, Random, Success, Try}

/** Handles the PBFT consensus process for one segment of an epoch, either as a leader or as a
  * follower.
  */
class IssSegmentModule[E <: Env[E]](
    epoch: Epoch,
    segmentState: SegmentState,
    metricsAccumulator: EpochMetricsAccumulator,
    storePbftMessages: Boolean,
    epochStore: EpochStore[E],
    cryptoProvider: CryptoProvider[E],
    latestCompletedEpochLastCommits: Seq[SignedMessage[Commit]],
    epochInProgress: EpochInProgress,
    parent: ModuleRef[Consensus.Message[E]],
    availability: ModuleRef[Availability.Message[E]],
    p2pNetworkOut: ModuleRef[P2PNetworkOut.Message],
    emptyBlockCreationTimeout: FiniteDuration,
    consensusEnableFlushingSegment: Boolean,
    consensusFlushingMinBlocks: Int,
    windowSizeForRetransmissionOfCommitCertificates: Option[PositiveInt],
    viewChangeTimeoutOverride: Option[FiniteDuration] = None,
    metrics: BftOrderingMetrics,
    override val timeouts: ProcessingTimeout,
    override val loggerFactory: NamedLoggerFactory,
    initTraceContext: TraceContext,
)(implicit
    synchronizerProtocolVersion: ProtocolVersion,
    metricsContext: MetricsContext,
    tracer: Tracer,
) extends Module[E, ConsensusSegment.Message]
    with NamedLogging {

  private val thisNode = epoch.currentMembership.myId

  private val segmentLatencyMetric = RelativeSegmentLatencyMetric(segmentState.leader, metrics)

  private val baseViewChangeTimeout: TimeoutCalculator[PbftTimeout] =
    ViewChangeTimeoutCalculator(
      viewChangeTimeoutOverride,
      segmentState.epoch.currentMembership.orderingTopology.sequencingParameters,
    )

  private val viewChangeTimeoutManager =
    new TimeoutManager[E, ConsensusSegment.Message, PbftTimeout, BlockNumber](
      loggerFactory,
      baseViewChangeTimeout,
      segmentState.segment.firstBlockNumber,
      Some(ViewChangeMetric(segmentState.leader, metrics)),
    )

  private val blockStartTimeoutManager =
    new TimeoutManager[E, ConsensusSegment.Message, ConsensusSegment.Message, BlockNumber](
      loggerFactory,
      ConstantTimeout(emptyBlockCreationTimeout),
      segmentState.segment.firstBlockNumber,
      None,
    )

  private val rehydrationMessages =
    SegmentInProgress.rehydrationMessages(segmentState.segment, epochInProgress)

  private val maybeOriginalLeaderSegmentState: Option[OriginalLeaderSegmentState] =
    Option.when(thisNode === segmentState.segment.originalLeader)(
      new OriginalLeaderSegmentState(
        segmentState,
        epoch,
        epochInProgress.completedBlocks,
        initialCurrentViewPrePrepareBlockNumbers = rehydrationMessages.currentViewMessages
          .map(_.message)
          .collect { case m: PrePrepare => m }
          .map(_.blockMetadata.blockNumber),
        loggerFactory,
        initTraceContext,
      )
    )

  private val segmentBlockMetadata =
    BlockMetadata(epoch.info.number, segmentState.segment.firstBlockNumber)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private var nextFutureId = FutureId.First
  private val waitingForFutureIds = mutable.Set.empty[FutureId]

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private var waitingForProposalSince: Option[Instant] = None

  private val runningBlocks = mutable.Map[BlockNumber, Instant]()
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private var lastProposedBlockCommitInstant = Option.empty[Instant]

  private val blockSpanMap: mutable.Map[BlockNumber, Span] = mutable.Map()

  override protected def receiveInternal(consensusMessage: ConsensusSegment.Message)(implicit
      context: E#ActorContextT[ConsensusSegment.Message],
      traceContext: TraceContext,
  ): Unit = {
    lazy val messageType = shortType(consensusMessage)

    consensusMessage match {
      case ConsensusSegment.StartModuleClosingBehaviour =>
      case ConsensusSegment.Start =>
        def processOldViewEvent(event: ConsensusSegment.ConsensusMessage.PbftEvent): Unit =
          // we don't want to send or store any messages as part of rehydrating old views
          // the main purpose here is simply to populate prepare certificates that may be used in future view changes
          segmentState.processEvent(event, rehydrated = true).discard

        def processCurrentViewMessages(
            pbftEvent: ConsensusSegment.ConsensusMessage.PbftEvent
        ): Unit =
          // for the latest view, we don't want to store again messages as part of rehydration,
          // but we do want to make sure we send (this could potentially resend but that's OK)
          processPbftEvent(pbftEvent, storeMessages = false, rehydrated = true)

        def rehydrateMessages(
            messages: Seq[SignedMessage[ConsensusSegment.ConsensusMessage.PbftNetworkMessage]],
            process: ConsensusSegment.ConsensusMessage.PbftEvent => Unit,
        ): Unit =
          messages.foreach { msg =>
            process(PbftSignedNetworkMessage(msg))

            // Replay storage events to restore in-memory state. SegmentState.processMessagesStored
            //  applies the same view-change advancement gate as for live completions.
            msg match {
              case SignedMessage(pp: ConsensusSegment.ConsensusMessage.PrePrepare, _) =>
                process(pp.stored)
                rehydrationMessages
                  .preparesStoredForBlockAtViewNumber(pp.blockMetadata, pp.viewNumber)
                  .foreach(process)
              case SignedMessage(nv: ConsensusSegment.ConsensusMessage.NewView, _) =>
                process(nv.stored)
                rehydrationMessages
                  .preparesStoredForViewNumber(nv.viewNumber)
                  .foreach(process)
              case _ => ()
            }
          }

        rehydrateMessages(rehydrationMessages.prepares, processOldViewEvent)
        rehydrateMessages(rehydrationMessages.oldViewsMessages, processOldViewEvent)
        rehydrateMessages(rehydrationMessages.currentViewMessages, processCurrentViewMessages)

        logger.info(
          s"Received `Start` message, segment ${segmentState.segment} is complete = ${segmentState.isSegmentComplete}, " +
            s"view change in progress = ${segmentState.isViewChangeInProgress} view number = ${segmentState.currentView}"
        )
        if (!segmentState.isSegmentComplete && !segmentState.isViewChangeInProgress)
          viewChangeTimeoutManager.scheduleTimeout(
            PbftNormalTimeout(segmentBlockMetadata, segmentState.currentView)
          )

        maybeOriginalLeaderSegmentState.fold {
          logger.debug(
            s"$messageType: not the original leader for this segment, not ordering a new block."
          )
        } { mySegmentState =>
          if (mySegmentState.canReceiveProposals) {
            if (epoch.info.number === EpochNumber.First && mySegmentState.isNextSlotFirst) {
              // Order an empty block to populate the canonical commit set for the BFT time calculation.
              context.withNewTraceContext { implicit traceContext =>
                orderBlock(
                  OrderingBlock.empty,
                  mySegmentState,
                  logPrefix = "Ordering an empty block for the first epoch",
                )
              }
            } else {
              // Ask availability for batches to be ordered if we have slots available.
              val currentBlockBeingOrdered = mySegmentState.nextBlockToPropose
              logger
                .debug(
                  s"Initiating pull for block $currentBlockBeingOrdered following segment Start signal"
                )
              initiatePull(currentBlockBeingOrdered)
            }
          } else {
            logger.debug(
              s"$messageType: cannot receive proposals " +
                s"(reason: ${reasonForNotAcceptingProposalsString(mySegmentState)}), not ordering a new block."
            )
          }
        }

      case ConsensusSegment.ConsensusMessage.LocalAvailability(localAvailabilityMessage) =>
        localAvailabilityMessage match {
          case Consensus.LocalAvailability.NoProposalAvailableYet =>
            // If Availability signals not to have a proposal available after Consensus requests one,
            // then Consensus will either choose to order an empty block immediately, if this leader
            // is blocking progress for other segments. Otherwise, it won't do anything for the moment.
            val logPrefix =
              s"$messageType: received message from local availability that no proposals are available yet"
            maybeOriginalLeaderSegmentState.fold {
              logger.debug(
                s"$logPrefix. Not the original leader for this segment, not ordering a new block."
              )
            } { segmentState =>
              segmentState.receivedResponseFromAvailability()
              if (segmentState.canReceiveProposals) {
                if (segmentState.isProgressBlocked) {
                  context.withNewTraceContext { implicit traceContext =>
                    orderBlock(OrderingBlock.empty, segmentState, logPrefix)
                  }
                } else {
                  logger.debug(
                    s"$logPrefix. Since we are not blocking progress, nothing to do at the moment."
                  )
                }
              } else {
                logger.debug(
                  s"$logPrefix. The segment cannot receive proposals " +
                    s"(reason: ${reasonForNotAcceptingProposalsString(segmentState)})."
                )
              }
            }
          case Consensus.LocalAvailability.ProposalCreated(
                forBlock,
                orderingBlock,
              ) =>
            val logPrefix =
              s"$messageType: received proposal for block $forBlock from local availability with batch IDs: " +
                s"${orderingBlock.proofs.map(_.batchId)}"

            maybeOriginalLeaderSegmentState.fold {
              abort(
                s"$logPrefix. Not the original leader for this segment, should not receive a proposal from availability."
              )
            } { segmentState =>
              if (segmentState.segmentIsInProgress && forBlock === segmentState.nextBlockToPropose)
                segmentState.receivedResponseFromAvailability()
              // Depending on the timing of events, it is possible that Consensus has an outstanding
              // proposal request to Availability when a view change occurs. A completed view change often
              // leads to completed blocks, and even a completed epoch. As a result, Consensus may receive
              // a proposal (in response to a prior request) that it can no longer assign to
              // a slot in the local segment.
              //
              // It is also possible that Consensus orders an empty block before receiving a proposal from Availability,
              // either to unblock other leaders' progress or to avoid a view change from happening.
              //
              // `canReceiveProposals` is designed to detect such scenarios.
              // The proposal will be in this case ignored, which means that Availability will never get an ack
              // for it, so when we start a new epoch and make a new proposal request, we should get the same
              // proposal again.
              if (segmentState.canReceiveProposals) {
                // An outstanding proposal, requested before a view change, could end up coming after the epoch changes.
                // In that case we also want to discard it by detecting that this request was not made
                // during the current epoch.
                if (forBlock =!= segmentState.nextBlockToPropose) {
                  resetWaitingForProposal()
                  logger.info(
                    s"$logPrefix. Ignoring it because it is for block number $forBlock " +
                      s"but the next block to order is ${segmentState.nextBlockToPropose}."
                  )
                } else {
                  emitProposalWaitLatency()
                  logger.debug(
                    s"$logPrefix. Expected proposal for block number $forBlock. ordering a new block."
                  )
                  orderBlock(orderingBlock, segmentState, logPrefix)
                }
              } else {
                resetWaitingForProposal()
                logger.info(
                  s"$logPrefix. Ignoring proposal because we cannot assign more slots at the moment " +
                    s"(reason: ${reasonForNotAcceptingProposalsString(segmentState)})."
                )
              }
            }
        }

      case ConsensusSegment.ConsensusMessage
            .CompletedLedSegment(epochNumber, timeWhenItCompleted) =>
        if (epoch.info.number === epochNumber) {
          segmentLatencyMetric.recordSegmentLedByThisNodeCompleted(timeWhenItCompleted)
        }

      case ConsensusSegment.ConsensusMessage.BlockOrdered(metadata, isEmpty) =>
        maybeOriginalLeaderSegmentState.fold(
          logger.debug(
            s"$messageType: not the original leader for this segment, not ordering a new block."
          )
        ) { mySegmentState =>
          mySegmentState.confirmCompleteBlockStored(metadata.blockNumber, isEmpty)
          // If this leader is waiting to start ordering a new block and, after confirming completion of this block,
          // it considers itself to be blocking progress for other segments, then it will start ordering an empty block
          if (mySegmentState.canReceiveProposals && mySegmentState.isProgressBlocked) {
            val logPrefix =
              s"$messageType: new block completed and we are blocking progress"
            context.withNewTraceContext { implicit traceContext =>
              orderBlock(OrderingBlock.empty, mySegmentState, logPrefix)
            }
          }
        }

      case ConsensusSegment.Internal.BlockInactivityTimeout =>
        maybeOriginalLeaderSegmentState.fold {
          abort(
            s"$messageType: not the original leader for this segment, should not receive a block inactivity timeout."
          )
        } { mySegmentState =>
          if (mySegmentState.canReceiveProposals) {
            val logPrefix =
              s"$messageType: block timeout reached so ordering an empty block"
            context.withNewTraceContext { implicit traceContext =>
              orderBlock(OrderingBlock.empty, mySegmentState, logPrefix)
            }
          } else if (mySegmentState.waitingResponseFromAvailability) {
            logger.debug(
              s"$messageType: block timeout reached but still waiting for availability to reply, " +
                "re-scheduling the block inactivity timeout"
            )
            // Else we can get stuck if we're not blocking progress and there is no traffic.
            //  In adherence to the "don't order before Availability has a chance to reply to a proposal request"
            //  principle, we wait a bit more. Since this can only happen if the empty block creation timeout
            //  is very short and availability can reply after it expires (e.g., in tests in CI), we just
            //  reschedule it as it is.
            blockStartTimeoutManager.scheduleTimeout(
              ConsensusSegment.Internal.BlockInactivityTimeout
            )
          } else {
            logger.debug(
              s"$messageType: block timeout reached but the segment cannot receive proposals at the moment " +
                s"(reason: ${reasonForNotAcceptingProposalsString(mySegmentState)}). Nothing to do."
            )
          }
        }

      case ConsensusSegment.ConsensusMessage.MessageFromPipeToSelf(event, futureId) =>
        waitingForFutureIds.remove(futureId).discard
        event.foreach(receiveInternal(_))

      case ConsensusSegment.Internal.PreparesStoredSendCommit(commit) =>
        val message = commit.message
        processPbftEvent(PreparesStored(message.blockMetadata, message.viewNumber))
        // A view change may have started before the actor processed the prepare write completion,
        //  so its ViewChange may lack the prepare certificate for this block. Sending the old commit
        //  could then let another node commit a block that the new view does not preserve.
        if (segmentState.currentView === message.viewNumber && !segmentState.isViewChangeInProgress)
          sendPbftMessage(commit)

      case pbftEvent: ConsensusSegment.ConsensusMessage.PbftEvent =>
        processPbftEvent(pbftEvent)

      case ConsensusSegment.RetransmissionsMessage.StatusRequest(segmentIndex) =>
        parent.asyncSend(
          Consensus.RetransmissionsMessage
            .SegmentStatus(epoch.info.number, segmentIndex, segmentState.status)
        )
      case ConsensusSegment.RetransmissionsMessage.RetransmissionRequest(from, fromStatus) =>
        val toRetransmit = segmentState.messagesToRetransmit(from, fromStatus)
        toRetransmit.messages.foreach { msg =>
          p2pNetworkOut.asyncSend(
            P2PNetworkOut.send(
              P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(msg),
              destinationBftNodeId = from,
            )
          )
        }
        if (toRetransmit.commitCerts.nonEmpty) {
          RetransmissionsManager.sendRetransmissionResponse(
            p2pNetworkOut,
            epoch.currentMembership.myId,
            from,
            toRetransmit.commitCerts,
            windowSizeForRetransmissionOfCommitCertificates,
          )
        }

      case blockStored @ ConsensusSegment.Internal.OrderedBlockStored(
            commitCertificate
          ) =>
        val orderedBlock = blockStored.orderedBlock
        val blockNumber = orderedBlock.metadata.blockNumber
        val orderedBatchIds = orderedBlock.batchRefs.map(_.batchId)
        val viewNumber = commitCertificate.commits.headOption
          .map(_.message.viewNumber)
          .getOrElse(ViewNumber.Invalid)

        blockSpanMap.remove(blockNumber).foreach(_.end())
        emitSegmentBlockCommitLatency(blockNumber)

        val logPrefix = s"$messageType: DB stored block w/ ${orderedBlock.metadata}, "
        viewNumber match {
          case ViewNumber.Invalid =>
            logger.error(
              logPrefix + s"but empty Seq[Commit] was found in the commit certificate! " +
                s"This is unexpected: the certificate should already be validated before reaching " +
                s"this point. Continuing progress nonetheless. Batches: $orderedBatchIds"
            )
          case _ =>
            logger.debug(logPrefix + s"view number $viewNumber. Batches: $orderedBatchIds")
        }

        segmentState.confirmCompleteBlockStored(orderedBlock.metadata.blockNumber)

        // If the segment is incomplete, push the segment-specific timeout into the future
        // Consider changing timeout manipulation: stop once CompleteBlock is emitted and then
        //   reschedule once OrderedBlockStored. This avoids counting delays in async DB writes
        //   against a correct leader, albeit with some additional complexity.
        if (!segmentState.isSegmentComplete) {
          // We might be doing a view change, in that case we should not push the segment-specific timeout. A block can
          // be ordered even if we are in a view change because we might have been given a commit certificate via
          // retransmission.
          if (!segmentState.isViewChangeInProgress)
            viewChangeTimeoutManager.scheduleTimeout(
              PbftNormalTimeout(segmentBlockMetadata, segmentState.currentView)
            )
          // Else, the segment is complete; cancel timeouts for this segment and accumulate metrics
        } else {
          metricsAccumulator.accumulate(
            segmentState.currentView + 1,
            segmentState.commitVotes,
            segmentState.prepareVotes,
            segmentState.discardedMessageCount,
            segmentState.retransmittedMessages,
            segmentState.retransmittedCommitCertificates,
          )
          viewChangeTimeoutManager.cancelTimeout()
        }

        maybeOriginalLeaderSegmentStateOfBlock(blockNumber).foreach {
          originalLeaderSegmentStateOfBlock =>
            val orderedBatchIds = orderedBlock.batchRefs.map(_.batchId)
            originalLeaderSegmentStateOfBlock.observedOrderedBlock(viewNumber)

            if (originalLeaderSegmentStateOfBlock.canReceiveProposals) {
              // Ask availability for more batches to be ordered in the next block and contextually
              //  notify availability of ordered batches (if any)
              val nextBlockToOrder = originalLeaderSegmentStateOfBlock.nextBlockToPropose
              logger.debug(
                s"Initiating pull for block $nextBlockToOrder after OrderedBlockStored($blockNumber)"
              )
              initiatePull(BlockNumber(nextBlockToOrder), orderedBatchIds)
            } else if (orderedBatchIds.nonEmpty) {
              // If the segment can't receive more proposals and some batches have been ordered,
              //  just notify availability about ordered batches
              availability.asyncSend(Availability.Consensus.Ordered(orderedBatchIds))
            }
        }

        // Some block completion logic is in the parent ISS consensus module,
        //  such as sending the blocks to the output module and keeping track of global epoch progress.
        //
        //  Note that the segment leader modules notifies the parent module only after having acked
        //  the ordered batches to the availability module: this order is important, as it ensures
        //  that the parent module won't complete the epoch, which causes all segment modules to shut down,
        //  before the segment leader module had a chance to ack the batches.
        //  If the ack were lost or delayed, the segment module for the next epoch would get the same proposal again
        //  from availability, introducing duplicates that would be interpreted as malicious by the mediator
        //  (as sequencer deduplication only works through message aggregation, e.g. due to request amplification)
        //  and result in misleading warnings that would also cause test flakes.
        //
        //  We currently assume that Pekko local sends of non-priority messages are transitively causally ordered,
        //  so that the ack is guaranteed to be received by availability before the request for a new proposal
        //  by a concurrent segment leader module (which is created for the new epoch after the ack is sent).
        //  See https://pekko.apache.org/docs/pekko/current/general/message-delivery-reliability.html#ordering-of-local-message-sends
        //  for more information.
        parent.asyncSend(
          Consensus.ConsensusMessage.BlockOrdered(
            orderedBlock,
            commitCertificate,
            hasCompletedLedSegment =
              maybeOriginalLeaderSegmentState.exists(_ => segmentState.isSegmentComplete),
          )
        )
        if (segmentState.isSegmentComplete) segmentLatencyMetric.recordThisSegmentCompleted()

      case ConsensusSegment.ConsensusMessage.CompletedEpoch(epochNumber) =>
        if (epoch.info.number === epochNumber) {
          closeSegment(
            epochNumber,
            "completed",
            Consensus.ConsensusMessage
              .SegmentCompletedEpoch(segmentState.segment.firstBlockNumber, epochNumber),
          )
        } else
          logger.warn(
            s"Received a completed epoch message for epoch $epochNumber but we are in epoch ${epoch.info.number}"
          )

      case ConsensusSegment.ConsensusMessage.CancelEpoch(epochNumber) =>
        if (epoch.info.number === epochNumber) {
          closeSegment(epochNumber, "cancelled", Consensus.SegmentCancelledEpoch)
        } else {
          abort(
            s"Received a cancel epoch message for epoch $epochNumber but we are in epoch ${epoch.info.number}"
          )
        }

      case ConsensusSegment.Internal.AsyncException(e: Throwable) =>
        logAsyncException(e)
    }
  }

  private def orderBlock(
      orderingBlock: OrderingBlock,
      myOriginalLeaderSegmentState: OriginalLeaderSegmentState,
      logPrefix: String,
  )(implicit
      context: E#ActorContextT[ConsensusSegment.Message],
      traceContext: TraceContext,
  ): Unit = {
    resetWaitingForProposal()
    blockStartTimeoutManager.cancelTimeout()

    if (
      consensusEnableFlushingSegment && myOriginalLeaderSegmentState.areMostSegmentsComplete && (
        orderingBlock.proofs.isEmpty || consensusFlushingMinBlocks <= myOriginalLeaderSegmentState.pendingSlotsToPropose
      )
    )
      flushSegment(orderingBlock, myOriginalLeaderSegmentState, logPrefix)
    else
      orderSingleBlock(orderingBlock, myOriginalLeaderSegmentState, logPrefix)
  }

  private def orderSingleBlock(
      orderingBlock: OrderingBlock,
      myOriginalLeaderSegmentState: OriginalLeaderSegmentState,
      logPrefix: String,
  )(implicit
      context: E#ActorContextT[ConsensusSegment.Message],
      traceContext: TraceContext,
  ): Unit = {
    val orderedBlock =
      myOriginalLeaderSegmentState.assignToSlot(orderingBlock, latestCompletedEpochLastCommits)
    val prePrepare =
      ConsensusSegment.ConsensusMessage.PrePrepare.create(
        orderedBlock.metadata,
        ViewNumber.First,
        orderingBlock,
        orderedBlock.canonicalCommitSet,
        from = thisNode,
      )
    val blockNumber = orderedBlock.metadata.blockNumber
    val epochNumber = orderedBlock.metadata.epochNumber
    val originalLeader = myOriginalLeaderSegmentState.segment.originalLeader
    logger.info(
      s"$logPrefix. Starting consensus process for block $blockNumber in epoch $epochNumber " +
        s"with original leader $originalLeader"
    )
    startTracingBlock(blockNumber, orderingBlock)
    signMessage(prePrepare)(context, traceContext)
  }

  // once we consider most other segments are complete but ours, we will flush our segment to stop making other leaders
  // wait for us to move on to the next epoch. we do that by ordering the block we were already about to order, together
  // with all empty blocks for the rest the segment in parallel.
  private def flushSegment(
      orderingBlock: OrderingBlock,
      myOriginalLeaderSegmentState: OriginalLeaderSegmentState,
      logPrefix: String,
  )(implicit
      context: E#ActorContextT[ConsensusSegment.Message],
      traceContext: TraceContext,
  ): Unit = {
    val orderedBlock =
      myOriginalLeaderSegmentState.assignToSlot(orderingBlock, latestCompletedEpochLastCommits)
    val epochNumber = orderedBlock.metadata.epochNumber
    val originalLeader = myOriginalLeaderSegmentState.segment.originalLeader
    val allEmptyBlocks = myOriginalLeaderSegmentState.assignAllEmptyBlocksToRestOfSegment()
    val blocks = orderedBlock +: allEmptyBlocks

    logger.info(
      s"$logPrefix. Starting consensus process on blocks ${blocks.map(_.metadata.blockNumber)} in epoch $epochNumber " +
        s"with original leader $originalLeader to flush segment."
    )
    metrics.consensus.flushedBlocks.mark(allEmptyBlocks.size.toLong)

    blocks.foreach { block =>
      val orderingBlock = OrderingBlock(block.batchRefs)
      val prePrepare =
        ConsensusSegment.ConsensusMessage.PrePrepare.create(
          block.metadata,
          ViewNumber.First,
          orderingBlock,
          block.canonicalCommitSet,
          from = thisNode,
        )
      startTracingBlock(block.metadata.blockNumber, orderingBlock)
      signMessage(prePrepare)(context, traceContext)
    }
  }

  private def startTracingBlock(blockNumber: BlockNumber, orderingBlock: OrderingBlock)(implicit
      traceContext: TraceContext
  ): Unit = if (orderingBlock.proofs.nonEmpty) // we only trace non-empty blocks
    blockSpanMap
      .put(
        blockNumber,
        startSpan(
          s"BftOrderer.Consensus"
        )._1
          .setAttribute("block.number", blockNumber)
          .setAttribute("block.size", orderingBlock.proofs.size.toLong),
      )
      .discard

  private def sendPbftMessage(pbftMessage: SignedMessage[PbftNetworkMessage])(implicit
      traceContext: TraceContext
  ): Unit = {
    val nodes = epoch.currentMembership.otherNodes
    logger.debug(s"Sending PBFT message to $nodes: $pbftMessage")
    pbftMessage.message match {
      case PrePrepare(BlockMetadata(_, blockNumber), _, _, _, _, _) =>
        runningBlocks.put(blockNumber, Instant.now()).discard
      case _ =>
    }
    p2pNetworkOut.asyncSend(
      P2PNetworkOut.Multicast(
        P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(pbftMessage),
        destinationBftNodeIds = nodes,
      )
    )
  }

  private def processPbftEvent(
      pbftEvent: ConsensusSegment.ConsensusMessage.PbftEvent,
      storeMessages: Boolean = storePbftMessages,
      rehydrated: Boolean = false,
  )(implicit
      context: E#ActorContextT[ConsensusSegment.Message],
      traceContext: TraceContext,
  ): Unit = {
    val processResults = segmentState.processEvent(pbftEvent, rehydrated)

    def handleStore(
        store: StoreResult,
        pbftMessage: Option[SignedMessage[PbftNetworkMessage]],
    ): Unit = store match {
      case StorePrePrepare(prePrepare) =>
        pipeToSelfWithFutureTracking(epochStore.addPrePrepare(prePrepare)) {
          case Failure(exception) =>
            logAsyncException(exception)
            // We can't send messages back from here as the module might be already stopped.
            None
          case Success(_) =>
            logger.debug(
              s"DB stored pre-prepare w/ ${prePrepare.message.blockMetadata} and batches ${prePrepare.message.block.proofs
                  .map(_.batchId)}"
            )
            pbftMessage.foreach(sendPbftMessage)
            Some(prePrepare.message.stored)
        }
      case StoreViewChangeMessage(vcMessage) =>
        pipeToSelfWithFutureTracking(epochStore.addViewChangeMessage(vcMessage)) {
          case Failure(exception) =>
            Some(ConsensusSegment.Internal.AsyncException(exception))
          case Success(_) =>
            pbftMessage.foreach(sendPbftMessage)
            logger.debug(
              s"DB stored ${vcMessage.message match {
                  case _: ViewChange => "view change"
                  case _: NewView => "new view"
                }} for view ${vcMessage.message.viewNumber} and segment at block ${vcMessage.message.blockMetadata.blockNumber}"
            )
            vcMessage.message match {
              case vc: NewView =>
                Some(
                  ConsensusSegment.ConsensusMessage
                    .NewViewStored(vc.blockMetadata, vc.viewNumber)
                )
              case _ => None
            }
        }
    }

    def handleProcessResult(processResult: ProcessResult): Unit = processResult match {
      case PbftBlockState.SignPrePreparesForNewView(blockMetadata, viewNumber, prePrepares) =>
        val futures
            : Seq[E#FutureUnlessShutdownT[Either[SyncCryptoError, SignedMessage[PrePrepare]]]] =
          prePrepares.map {
            case Left(message) =>
              cryptoProvider.signMessage(
                message,
                AuthenticatedMessageType.BftSignedConsensusMessage,
              )
            case Right(signedMessage) =>
              context.pureFuture(Right(signedMessage))
          }
        pipeToSelfWithFutureTracking(
          context.sequenceFuture(
            futures,
            orderingStage = Some("consensus-segment-sign-pre-prepares-for-new-view"),
          )
        ) {
          case Failure(exception) =>
            logAsyncException(exception)
            None
          case Success(maybeSignedMessages) =>
            val (errors, signedMessages) = maybeSignedMessages.partitionMap(identity)
            if (errors.nonEmpty) {
              logger.error(s"Can't sign bottom blocks: $errors")
              None
            } else {
              Some(SignedPrePrepares(blockMetadata, viewNumber, signedMessages))
            }
        }

      case PbftBlockState.SignPbftMessage(pbftMessage) =>
        signMessage(pbftMessage)

      case SendPbftMessage(pbftMessage, store, traceContextFromProcessResult) =>
        implicit val traceContext: TraceContext = traceContextFromProcessResult
        store match {
          case Some(storeResult) if storeMessages =>
            handleStore(storeResult, Some(pbftMessage))
          case _ => sendPbftMessage(pbftMessage)
        }

      case StorePreparesAndSendCommit(commit, prepares, traceContextFromProcessResult) =>
        implicit val traceContext: TraceContext = traceContextFromProcessResult
        if (storeMessages) {
          pipeToSelfWithFutureTracking(
            epochStore.addPreparesAtomically(
              NonEmpty.from(prepares.map(Traced(_))).getOrElse(abort("No prepares to store"))
            )
          ) {
            case Failure(exception) =>
              Some(ConsensusSegment.Internal.AsyncException(exception))
            case Success(_) =>
              // A view change may start while the write is in flight, so process its completion
              //  on the actor before sending.
              logger.debug(
                s"DB stored ${prepares.size} prepares w/ ${commit.message.blockMetadata}"
              )
              Some(ConsensusSegment.Internal.PreparesStoredSendCommit(commit))
          }
        } else sendPbftMessage(commit)

      case EarlyFetchPrePrepare(prePrepare) =>
        parent.asyncSend(
          Consensus.ConsensusMessage.EarlyFetchPrePrepare(prePrepare.message)
        )

      case RequestMissingPrePrepare(blockMetadata, nodesThatHavePrePrepare) =>
        // A weak quorum of prepares has been reached for this block, but no pre-prepare has been received yet.
        // Request the pre-prepare from 2 of the nodes that have it via a retransmission request.
        NonEmpty
          .from(epoch.segments)
          .filter(_ => !rehydrated)
          .foreach(segments =>
            context.pipeToSelf(
              cryptoProvider
                .signMessage(
                  prePrepareRetransmissionMessage(segments, blockMetadata.blockNumber),
                  AuthenticatedMessageType.BftSignedRetransmissionMessage,
                )
            ) {
              case Success(Right(signedMessage)) =>
                val nodesToAsk = Random.shuffle(nodesThatHavePrePrepare).take(2).toSet
                logger.info(
                  s"Reached weak quorum of prepares without a pre-prepare; requesting missing pre-prepare for block ${blockMetadata.blockNumber} from ${nodesToAsk
                      .mkString(", ")}"
                )
                p2pNetworkOut.asyncSend(
                  P2PNetworkOut.Multicast(
                    P2PNetworkOut.BftOrderingNetworkMessage.RetransmissionMessage(
                      Consensus.RetransmissionsMessage.RetransmissionRequest(signedMessage)
                    ),
                    nodesToAsk,
                  )
                )
                None
              case Success(Left(errors)) =>
                logger.error(
                  s"Can't sign retransmission message to retrieve missing pre-prepare: $errors"
                )
                None
              case Failure(exception) =>
                logAsyncException(exception)
                None
            }
          )

      case CompletedBlock(commitCertificate, traceContextFromProcessResult) =>
        implicit val traceContext: TraceContext = traceContextFromProcessResult
        logger.debug(
          s"CompletedBlock commitCertificate: View=${commitCertificate.prePrepare.message.viewNumber}, From=${commitCertificate.prePrepare.from}, Block=${commitCertificate.prePrepare.message.blockMetadata}"
        )
        storeOrderedBlock(commitCertificate)

      case ViewChangeStartNestedTimer(blockMetadata, viewNumber) =>
        logger.info(
          s"View change w/ strong quorum support; starting nested timer; metadata: $blockMetadata, view: $viewNumber"
        )
        viewChangeTimeoutManager.scheduleTimeout(
          PbftNestedViewChangeTimeout(blockMetadata, viewNumber)
        )

      case ViewChangeCompleted(blockMetadata, viewNumber, storeOption) =>
        logger.info(s"View change completed; metadata: $blockMetadata, view: $viewNumber")
        viewChangeTimeoutManager.scheduleTimeout(PbftNormalTimeout(blockMetadata, viewNumber))
        if (storeMessages)
          storeOption.foreach(storeResult => handleStore(storeResult, None))
    }

    processResults.foreach(handleProcessResult)
  }

  private def storeOrderedBlock(
      commitCertificate: CommitCertificate
  )(implicit
      context: E#ActorContextT[ConsensusSegment.Message],
      traceContext: TraceContext,
  ): Unit =
    // Persist ordered block to epochStore and then self-send ack message.
    pipeToSelfWithFutureTracking(
      epochStore.addOrderedBlockAtomically(
        commitCertificate.prePrepare,
        commitCertificate.commits.map(Traced(_)),
      )
    ) {
      case Failure(exception) => Some(ConsensusSegment.Internal.AsyncException(exception))
      case Success(_) =>
        Some(ConsensusSegment.Internal.OrderedBlockStored(commitCertificate))
    }

  private def logAsyncException(exception: Throwable)(implicit traceContext: TraceContext): Unit =
    logger.error(
      s"Exception raised from async consensus message: ${exception.toString}"
    )

  private def maybeOriginalLeaderSegmentStateOfBlock(
      blockNumber: BlockNumber
  ): Option[OriginalLeaderSegmentState] =
    Option
      .when(segmentState.segment.slotNumbers.contains(blockNumber))(maybeOriginalLeaderSegmentState)
      .flatten

  private def signMessage(pbftMessage: PbftNetworkMessage)(implicit
      context: E#ActorContextT[ConsensusSegment.Message],
      traceContext: TraceContext,
  ): Unit =
    pipeToSelfWithFutureTracking(
      cryptoProvider.signMessage(
        pbftMessage,
        AuthenticatedMessageType.BftSignedConsensusMessage,
      )
    ) {
      case Failure(exception) =>
        logAsyncException(exception)
        None
      case Success(Left(errors)) =>
        logger.error(s"Can't sign pbft message ${shortType(pbftMessage)}: $errors")
        None
      case Success(Right(signedMessage)) =>
        Some(PbftSignedNetworkMessage(signedMessage))
    }

  private def initiatePull(
      forBlock: BlockNumber,
      orderedBatchIds: Seq[BatchId] = Seq.empty,
  )(implicit
      context: E#ActorContextT[ConsensusSegment.Message]
  ): Unit = context.withNewTraceContext { implicit traceContext =>
    logger.debug(s"Consensus requesting a new proposal for block $forBlock from local availability")
    maybeOriginalLeaderSegmentState.fold(
      abort(
        "Not the original leader for this segment, should not initiate a pull from availability"
      )
    )(_.startWaitingForAvailabilityResponse())
    waitingForProposalSince = Some(Instant.now())
    blockStartTimeoutManager.scheduleTimeout(ConsensusSegment.Internal.BlockInactivityTimeout)
    availability.asyncSend(
      Availability.Consensus.CreateProposal(
        forBlock,
        epoch.info.number,
        epoch.currentMembership,
        cryptoProvider,
        orderedBatchIds,
      )
    )
  }

  private def pipeToSelfWithFutureTracking[X](
      future: E#FutureUnlessShutdownT[X]
  )(continuation: Try[X] => Option[ConsensusSegment.Message])(implicit
      context: E#ActorContextT[ConsensusSegment.Message],
      traceContext: TraceContext,
  ): Unit = {
    val futureId = generateFutureId()
    pipeToSelf(future) { response =>
      MessageFromPipeToSelf(continuation(response), futureId)
    }
  }

  private def emitProposalWaitLatency(): Unit = {
    import metrics.performance.orderingStageLatency.*
    emitOrderingStageLatency(
      labels.stage.values.consensus.BlockProposalWait,
      waitingForProposalSince,
      cleanup = () => resetWaitingForProposal(),
    )
  }

  private def resetWaitingForProposal(): Unit =
    waitingForProposalSince = None

  private def emitSegmentBlockCommitLatency(blockNumber: BlockNumber): Unit = {
    import metrics.performance.orderingStageLatency.*
    emitOrderingStageLatency(
      labels.stage.values.consensus.SegmentProposalToCommitLatency,
      runningBlocks.get(blockNumber),
      cleanup = () =>
        runningBlocks.remove(blockNumber).foreach { _ =>
          emitOrderingStageLatency(
            labels.stage.values.consensus.SegmentBlockCommitLatency,
            lastProposedBlockCommitInstant,
            cleanup = () => lastProposedBlockCommitInstant = Some(Instant.now()),
          )
        },
    )
  }

  // Build a retransmission message just to get the pre-prepare for a block that we are missing.
  // This is used when we have a weak quorum of prepares but no pre-prepare yet.
  private def prePrepareRetransmissionMessage(
      segments: NonEmpty[Seq[EpochState.Segment]],
      blockNumber: BlockNumber,
  ): ConsensusStatus.EpochStatus = {
    val numberOfNodes = epoch.currentMembership.orderingTopology.size
    val nonEmptySegments = segments.map[SegmentStatus](segment =>
      if (segment.slotNumbers.contains(blockNumber))
        SegmentStatus.InProgress(
          ViewNumber.First,
          segment.slotNumbers
            .map[BlockStatus](number =>
              if (number === blockNumber)
                BlockStatus.InProgress(
                  prePrepared = false,
                  preparesPresent = Seq.fill(numberOfNodes)(true),
                  commitsPresent = Seq.fill(numberOfNodes)(true),
                )
              else BlockStatus.Complete
            ),
        )
      else SegmentStatus.Complete
    )
    ConsensusStatus.EpochStatus.create(thisNode, epoch.info.number, nonEmptySegments)(
      synchronizerProtocolVersion
    )
  }

  @VisibleForTesting
  private[iss] def getSegmentState: SegmentState = segmentState

  @VisibleForTesting
  private[iss] def generateFutureId(): FutureId = {
    val id = nextFutureId
    waitingForFutureIds.add(id).discard
    nextFutureId = FutureId(nextFutureId + 1)
    id
  }

  @VisibleForTesting
  private[iss] def getOriginalLeaderSegmentState: Option[OriginalLeaderSegmentState] =
    maybeOriginalLeaderSegmentState

  @VisibleForTesting
  private[iss] def allFuturesHaveFinished: Boolean = waitingForFutureIds.isEmpty

  private def closeSegment(
      epochNumber: EpochNumber,
      actionName: String,
      messageToParent: Consensus.Message[E],
  )(implicit
      context: E#ActorContextT[ConsensusSegment.Message],
      traceContext: TraceContext,
  ): Unit = {
    logger.debug(
      "Cancelling timeouts and closing module for segment starting with block " +
        s"${segmentState.segment.firstBlockNumber} in epoch $epochNumber due to '$actionName''"
    )
    viewChangeTimeoutManager.cancelTimeout()
    blockStartTimeoutManager.cancelTimeout()
    context.become(
      new SegmentClosingBehaviour[E](
        waitingForFutureIds,
        actionName,
        parent,
        traceContext,
        segmentState.segment.firstBlockNumber,
        epochNumber,
        messageToParent,
        loggerFactory,
        timeouts,
      )
    )
  }
}

object IssSegmentModule {
  final case class ViewChangeTimeoutCalculator(
      viewChangeTimeoutOverride: Option[FiniteDuration],
      sequencingParameters: SequencingParameters,
  ) extends TimeoutCalculator[PbftTimeout] {
    private def applyUpperBound(
        duration: FiniteDuration,
        upperBound: FiniteDuration,
    ): FiniteDuration = duration.min(upperBound)

    override def calculateTimeoutForEvent(event: PbftTimeout): FiniteDuration =
      viewChangeTimeoutOverride.getOrElse(
        sequencingParameters.pbftViewChangeTimeout.toScala
          .plus(
            applyUpperBound(
              duration =
                sequencingParameters.pbftViewChangeTimeoutStep.underlying * event.viewNumber,
              upperBound = sequencingParameters.pbftViewChangeTimeoutUpperBound.underlying,
            )
          )
      )
  }

  private final case class ViewChangeMetric(leader: BftNodeId, metrics: BftOrderingMetrics)(implicit
      metricsContext: MetricsContext
  ) extends TimeoutManager.TimeoutMetric {
    private val metricsContextForThisSegment: MetricsContext =
      metricsContext.withExtraLabels(metrics.consensus.labels.Leader -> leader)

    override def scheduleChangedAfter(
        duration: Duration
    ): Unit =
      BftOrderingMetrics.updateTimer(
        metrics.consensus.viewChangeProgressLatency,
        duration,
      )(metricsContextForThisSegment)
  }

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private final case class RelativeSegmentLatencyMetric(
      leader: BftNodeId,
      metrics: BftOrderingMetrics,
  )(implicit
      metricsContext: MetricsContext
  ) {
    private val metricsContextForThisSegment: MetricsContext =
      metricsContext.withExtraLabels(metrics.consensus.labels.Leader -> leader)

    private var thisSegmentEndTime: Option[Instant] = None
    private var segmentLeadByThisNodeEndTime: Option[Instant] = None

    def recordThisSegmentCompleted(): Unit = if (thisSegmentEndTime.isEmpty) {
      thisSegmentEndTime = Some(Instant.now())
      recordIfReady()
    }

    def recordSegmentLedByThisNodeCompleted(timeWhenItCompleted: Instant): Unit = if (
      segmentLeadByThisNodeEndTime.isEmpty
    ) {
      segmentLeadByThisNodeEndTime = Some(timeWhenItCompleted)
      recordIfReady()
    }

    private def recordIfReady(): Unit =
      (thisSegmentEndTime, segmentLeadByThisNodeEndTime) match {
        case (Some(thisSegmentEnd), Some(segmentLeadByThisNodeEnd)) =>
          val duration = Duration.between(segmentLeadByThisNodeEnd, thisSegmentEnd)
          BftOrderingMetrics.updateTimer(
            metrics.consensus.relativeSegmentLatency,
            if (duration.isNegative) Duration.ZERO else duration,
          )(metricsContextForThisSegment)
        case _ => ()
      }
  }

  private def reasonForNotAcceptingProposalsString(
      mySegmentState: OriginalLeaderSegmentState
  ): String =
    mySegmentState.reasonForNotAcceptingProposals.getOrElse("None")
}
