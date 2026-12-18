// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss

import cats.syntax.eq.*
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.data.EpochStore.Block
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.{
  BlockNumber,
  ViewNumber,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.SignedMessage
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.availability.OrderingBlock
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.bfttime.CanonicalCommitSet
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.OrderedBlock
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.iss.BlockMetadata
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.ConsensusSegment.ConsensusMessage.Commit
import com.digitalasset.canton.tracing.TraceContext
import com.google.common.annotations.VisibleForTesting

import scala.collection.mutable

import EpochState.Epoch

/** Keeps track of progress of the segment this node is originally responsible for filling (leader)
  */
class OriginalLeaderSegmentState(
    val state: SegmentState,
    epoch: Epoch,
    initialCompletedBlocks: Seq[Block],
    initialCurrentViewPrePrepareBlockNumbers: Seq[BlockNumber],
    override val loggerFactory: NamedLoggerFactory,
    initTraceContext: TraceContext,
) extends NamedLogging {

  val segment: EpochState.Segment = state.segment

  private val completedBlockIsEmpty: mutable.Map[BlockNumber, Boolean] =
    mutable.Map(
      initialCompletedBlocks.map(b =>
        b.blockNumber -> b.commitCertificate.prePrepare.message.block.proofs.isEmpty
      )*
    )

  private val blockedProgressDetector = {
    def isBlockComplete(blockNumber: BlockNumber) = completedBlockIsEmpty.contains(
      blockNumber
    ) || (segment.slotNumbers.contains(blockNumber) && state.isBlockComplete(blockNumber))

    def isBlockEmpty(blockNumber: BlockNumber) =
      completedBlockIsEmpty.getOrElse(blockNumber, false)

    new BlockedProgressDetector(
      state.segment,
      epoch.segments
        .filterNot(_.originalLeader === state.leader)
        .map(s => s.originalLeader -> s)
        .toMap,
      isBlockComplete,
      isBlockEmpty,
    )
  }

  def confirmCompleteBlockStored(blockNumber: BlockNumber, isEmpty: Boolean): Unit =
    completedBlockIsEmpty.put(blockNumber, isEmpty).discard

  def isProgressBlocked: Boolean =
    canReceiveProposals && blockedProgressDetector.isProgressBlocked(nextRelativeBlockToPropose)

  def areMostSegmentsComplete: Boolean = blockedProgressDetector.areMostSegmentsComplete

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private var nextRelativeBlockToPropose =
    // TODO(#16761): This assumes that a node's locally-assigned slots complete in order
    // Right now, this is guaranteed since each leader only works on one block at a time.
    // However, this may change in the future as we look to improve performance.
    segment.slotNumbers.count(blockNumber =>
      initialCompletedBlocks
        .map(_.blockNumber)
        .contains(blockNumber) || initialCurrentViewPrePrepareBlockNumbers
        .contains(blockNumber)
    )

  // `true` whenever at least one ordered block's CommitCertificate has a ViewNumber > 0,
  //  indicating that this segment has undergone a view change and thus cannot accept new proposals anymore.
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  @VisibleForTesting
  private[iss] var observedOrderedBlockWithNonZeroView =
    initialCompletedBlocks.exists(
      _.commitCertificate.commits.headOption.exists(_.message.viewNumber > 0)
    )

  // When we start working on a new block, we first ask availability for a proposal, at which point
  // it can respond with either a proposal or a message saying it does not have anything to propose at the moment.
  // We want to at least wait for this message to arrive before we allow the slot to be filled with an empty block,
  // so this flag takes care of keeping track of that.
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private var waitingForAvailabilityResponse = false

  def waitingResponseFromAvailability: Boolean = waitingForAvailabilityResponse
  def receivedResponseFromAvailability(): Unit = waitingForAvailabilityResponse = false
  def startWaitingForAvailabilityResponse(): Unit = waitingForAvailabilityResponse = true

  logger.debug(
    s"At segment creation with initialCompletedBlocks = ${initialCompletedBlocks.map(_.blockNumber)}, " +
      s"next relative block to propose = $nextRelativeBlockToPropose$absoluteNextBlockToProposeLogSuffix"
  )(initTraceContext)

  def pendingSlotsToPropose: Int = segment.slotNumbers.size - nextRelativeBlockToPropose

  def segmentIsInProgress: Boolean = segment.slotNumbers.sizeIs > nextRelativeBlockToPropose

  // `canReceiveProposals` determines whether this ordering node should request a proposal
  //  (of batches of submission requests) from the Availability module to sequence within the locally-owned segment.
  //
  // `canReceiveProposals` returns `false` if and only if any of the following conditions is met:
  //   - There are no more slots left to assign in the local segment
  //   - At least one view change occurred, the original segment leader is no longer in control,
  //       and only preexisting (partially progressed) or bottom blocks are allowed for the rest of the epoch
  //   - The previous local segment slot is still in progress (not yet completed)
  //
  // It is important to return `false` in these cases to prevent multiple outstanding proposal requests
  //  from being provided simultaneously, which would potentially exceed the Consensus segment module
  //  original leader's segment size, resulting in a potential `IndexOutOfBounds` exception in `assignToSlot`.
  def canReceiveProposals: Boolean =
    segmentIsInProgress && // we haven't filled all slots
      !waitingForAvailabilityResponse && // availability has already responded
      !viewChangeOccurred && // we haven't entered a view change ever in this epoch for our segment (view = 0)
      !observedOrderedBlockWithNonZeroView &&
      (nextRelativeBlockToPropose === 0 || state.isBlockComplete(
        segment.slotNumbers(nextRelativeBlockToPropose - 1)
      )) // we finished processing the current slot

  def reasonForNotAcceptingProposals: Option[String] =
    if (!segmentIsInProgress)
      Some(
        s"End of segment reached: nextRelativeBlockToPropose $nextRelativeBlockToPropose " +
          s"is beyond segment size ${segment.slotNumbers.sizeIs}"
      )
    else if (waitingForAvailabilityResponse)
      Some(
        s"Waiting for availability proposal for relative block $nextRelativeBlockToPropose (absolute block ${segment
            .slotNumbers(nextRelativeBlockToPropose)})"
      )
    else if (viewChangeOccurred)
      Some(s"ViewChangeOccurred! view = ${state.currentView}")
    else if (observedOrderedBlockWithNonZeroView)
      Some(
        s"Observed ordered block with view > 0, indicating that a view change occurred at a quorum of peers"
      )
    else if (
      nextRelativeBlockToPropose > 0 && !state.isBlockComplete(
        segment.slotNumbers(nextRelativeBlockToPropose - 1)
      )
    )
      Some(
        s"Previous relative block ${segment.slotNumbers(nextRelativeBlockToPropose - 1)} is still in progress"
      )
    else if (!canReceiveProposals)
      Some(s"Unknown (likely a new case, please align the reason computation logic)")
    else
      None

  private def viewChangeOccurred: Boolean = state.currentView > 0

  def assignToSlot(
      blockToOrder: OrderingBlock,
      latestCompletedEpochLastCommits: Seq[SignedMessage[Commit]],
  )(implicit traceContext: TraceContext): OrderedBlock = {
    val lastStableCommits = if (nextRelativeBlockToPropose > 0) {
      val previousBlockNumberInSegment = segment.slotNumbers(nextRelativeBlockToPropose - 1)
      state.blockCommitMessages(previousBlockNumberInSegment)
    } else latestCompletedEpochLastCommits

    val blockMetadata = BlockMetadata(state.epoch.info.number, nextBlockToPropose)
    val orderedBlock =
      OrderedBlock(
        blockMetadata,
        blockToOrder.proofs,
        CanonicalCommitSet(lastStableCommits.toSet),
      )

    nextRelativeBlockToPropose += 1

    logger.debug(
      s"Next relative block to propose after assigning slot = $nextRelativeBlockToPropose$absoluteNextBlockToProposeLogSuffix"
    )

    orderedBlock
  }

  def assignAllEmptyBlocksToRestOfSegment(): Seq[OrderedBlock] = {
    val remainingSlots = segment.slotNumbers.forgetNE.drop(nextRelativeBlockToPropose)
    nextRelativeBlockToPropose = segment.slotNumbers.size
    remainingSlots.map { blockNumber =>
      OrderedBlock(
        BlockMetadata(state.epoch.info.number, blockNumber),
        Seq.empty,
        CanonicalCommitSet(Set.empty),
      )
    }
  }

  private def absoluteNextBlockToProposeLogSuffix =
    s" (segment = ${segment.slotNumbers}, " +
      (if (segmentIsInProgress)
         s"absolute = $nextBlockToPropose)"
       else s"beyond segment end at block ${segment.slotNumbers.last1})")

  def isNextSlotFirst: Boolean = nextRelativeBlockToPropose === 0

  def nextBlockToPropose: BlockNumber = segment.slotNumbers(nextRelativeBlockToPropose)

  // Determine if a commit certificate with viewNumber > 0 has been observed in this segment
  // ViewNumber.First (0L) and ViewNumber.Invalid (-1L) are the cases where the flag stays false
  def observedOrderedBlock(view: ViewNumber): Unit =
    if (view > 0)
      observedOrderedBlockWithNonZeroView = true
}
