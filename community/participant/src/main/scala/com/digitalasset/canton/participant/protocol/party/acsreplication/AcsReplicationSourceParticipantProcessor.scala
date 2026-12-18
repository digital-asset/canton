// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol.party.acsreplication

import cats.data.EitherT
import cats.syntax.either.*
import cats.syntax.eq.*
import com.digitalasset.canton.concurrent.FutureSupervisor
import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, NonNegativeLong, PositiveInt}
import com.digitalasset.canton.crypto.*
import com.digitalasset.canton.data.{CantonTimestamp, Offset}
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.ledger.participant.state.InternalIndexService
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.NamedLoggerFactory
import com.digitalasset.canton.participant.admin.data.ActiveContract
import com.digitalasset.canton.participant.admin.party.AcsReplicationTestInterceptor
import com.digitalasset.canton.participant.admin.party.acsreplication.AcsReplicationStatus
import com.digitalasset.canton.participant.config.AcsReplicationSourceConfig
import com.digitalasset.canton.participant.ledger.api.LedgerApiStore
import com.digitalasset.canton.participant.protocol.party.*
import com.digitalasset.canton.participant.store
import com.digitalasset.canton.participant.store.AcsReplicationProgress
import com.digitalasset.canton.sequencing.client.channel.SequencerChannelProtocolProcessor.SendPayloadError
import com.digitalasset.canton.topology.{ParticipantId, PartyId, PhysicalSynchronizerId}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.{EitherTUtil, MonadUtil}
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.canton.{RepairCounter, checked}
import com.digitalasset.nonempty.NonEmpty
import com.google.protobuf.ByteString
import org.apache.pekko.stream.Materializer

import scala.concurrent.ExecutionContext

import AcsReplicationSourceParticipantProcessor.{
  ContractOverheadBytes,
  IndexedAcsBatch,
  MessageOverheadBytes,
  contractOrdinalRanges,
  errorWithinLimit,
  sendBatchesOrStop,
  splitToFit,
}

/** The source participant processor exposes a party's active contracts on a specified synchronizer
  * and timestamp to a target participant as part of Online Party Replication.
  *
  * The interaction happens via the
  * [[com.digitalasset.canton.sequencing.client.channel.SequencerChannelProtocolProcessor]] API and
  * the source participant processor enforces the protocol guarantees made by a
  * [[AcsReplicationTargetParticipantProcessor]]. The following guarantees made by the source
  * participant processor are verifiable by the party replication protocol: The source participant
  *   - only sends messages after receiving [[AcsReplicationTargetParticipantMessage.Initialize]],
  *   - only sends as many contracts as requested by the target participant to honor flow control,
  *   - sends [[AcsReplicationSourceParticipantMessage.EndOfAcs]] as the last message,
  *   - and sends only deserializable payloads.
  *
  * @param psid
  *   The synchronizer id of the synchronizer to replicate active contracts within.
  * @param partyId
  *   The party whose ACS is being replicated.
  * @param effectiveAtLapiOffset
  *   The Ledger API offset at which the party is being onboarded, needed to read the correct ACS
  *   snapshot via the LAPI.
  * @param excludedStakeholders
  *   Shared contract stakeholder parties to exclude from the read ACS, for example as in the case
  *   of party replication, exclude parties already hosted by the target participants.
  * @param sourceParticipantId
  *   The source participant id to include in the ACS digest.
  * @param agreedAt
  *   The time at which it was agreed to replicate the ACS via sequencer channel.
  * @param lapiIndexService
  *   The Ledger API index service used to read the ACS.
  * @param replicationProgressState
  *   Interface for processor to read and update ACS replication progress.
  * @param onError
  *   Callback notification that the source participant has encountered an error.
  * @param onDisconnect
  *   Callback notification that the target participant has disconnected.
  * @param testOnlyInterceptor
  *   Test interceptor only alters behavior in integration tests.
  */
final class AcsReplicationSourceParticipantProcessor private (
    val psid: PhysicalSynchronizerId,
    partyId: PartyId,
    requestId: Hash,
    asOf: CantonTimestamp,
    effectiveAtLapiOffset: Offset,
    excludedStakeholders: Set[PartyId],
    sourceParticipantId: ParticipantId,
    agreedAt: CantonTimestamp,
    lapiIndexService: InternalIndexService,
    protected val replicationProgressState: AcsReplicationProgress,
    protected val onError: String => Unit,
    protected val onDisconnect: (String, TraceContext) => Unit,
    config: AcsReplicationSourceConfig,
    protected val futureSupervisor: FutureSupervisor,
    protected val exitOnFatalFailures: Boolean,
    protected val timeouts: ProcessingTimeout,
    protected val loggerFactory: NamedLoggerFactory,
    protected val testOnlyInterceptor: AcsReplicationTestInterceptor,
)(implicit override val executionContext: ExecutionContext, mat: Materializer)
    extends AcsReplicationProcessor {
  protected val processorStore: SourceParticipantStore =
    InMemoryProcessorStore.sourceParticipant(loggerFactory, timeouts)

  override def replicatedContractsCount: NonNegativeLong = processorStore.sentContractsCount

  override protected def name: String = "party-replication-source-processor"

  /** Once connected or reconnected, remember that the SP needs to be initialized by the TP.
    */
  override def onConnected()(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Unit] = execute("handle connect to TP") {
    super.onConnected().map(_ => processorStore.resetConnection())
  }

  /** Handle instructions from the target participant
    */
  override def handlePayload(payload: ByteString)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Unit] = execute("handle payload from TP") {
    notifyCounterParticipantAndAcsReplicatorOnError(for {
      messageFromTP <- EitherT.fromEither[FutureUnlessShutdown](
        AcsReplicationTargetParticipantMessage
          .fromByteString(protocolVersion, payload)
          .leftMap(_.message)
      )
      _ <- messageFromTP.instruction match {
        case AcsReplicationTargetParticipantMessage.SendAcsUpTo(maxOrdinal) =>
          handleSendAcsUpTo(maxOrdinal)
        case AcsReplicationTargetParticipantMessage.Initialize(minOrdinal) =>
          handleInitialize(minOrdinal)
        case AcsReplicationTargetParticipantMessage.Cancel(reason) =>
          logger.info(
            s"Target participant no longer needs the ACS: ${reason
                .map(c => if (c.isControl) ' ' else c)}"
          )
          EitherTUtil.unitUS[String]
      }
    } yield ())
  }

  private def handleSendAcsUpTo(maxContractOrdinalInclusive: NonNegativeLong)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Unit] = {
    logger.debug(
      s"Source participant has received instruction to send up to contract ordinal $maxContractOrdinalInclusive"
    )
    for {
      // Check that the target participant has initialized this SP.
      _ <- EitherT.cond[FutureUnlessShutdown](
        processorStore.initialContractOrdinalInclusiveO.isDefined,
        (),
        "Target participant has not initialized source participant",
      )
      contractOrdinalToSendUpToExclusive <- EitherT.fromEither[FutureUnlessShutdown](
        AcsReplicationSourceParticipantProcessor.contractOrdinalToSendUpToExclusive(
          processorStore.contractOrdinalToSendUpToExclusive,
          maxContractOrdinalInclusive,
        )
      )
      _ = processorStore.setContractOrdinalToSendUpToExclusive(contractOrdinalToSendUpToExclusive)
    } yield progressAcsReplication()
  }

  private def handleInitialize(
      initialContractOrdinalInclusive: NonNegativeLong
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Unit] = {
    logger.info(
      s"Source participant has received instruction initialize starting with contract $initialContractOrdinalInclusive"
    )
    EitherT.fromEither[FutureUnlessShutdown](
      processorStore.initializeSourceParticipantState(
        initialContractOrdinalInclusive,
        new AcsReplicationAcsReader(
          partyId,
          psid,
          asOf,
          effectiveAtLapiOffset,
          excludedStakeholders,
          sourceParticipantId,
          agreedAt,
          config.acsBatchSize,
          config.acsReaderMaxQueueSize,
          lapiIndexService,
          _,
          _,
          timeouts,
        ),
      )
    )
  }

  /** Single point of entry for progress monitoring and advancing of party replication states for
    * those states that are driven by the party replicator.
    */
  override def progressAcsReplication()(implicit traceContext: TraceContext): Unit =
    // Skip progress check if more than one other task is already queued that performs this same progress check or
    // is going to schedule a progress check.
    if (executionQueue.isAtMostOneTaskScheduled) {
      executeAsync(s"Respond to target participant if needed") {
        EitherTUtil.ifThenET(
          isChannelOpenForCommunication &&
            !hasEndOfACSBeenReached &&
            testOnlyInterceptor.onSourceParticipantProgress(
              processorStore
            ) === AcsReplicationTestInterceptor.Proceed &&
            processorStore.initialContractOrdinalInclusiveO.isDefined &&
            processorStore.sentContractsCount.unwrap < processorStore.contractOrdinalToSendUpToExclusive.unwrap
        )(
          respondToTargetParticipant()
        )
      }
    }

  private def respondToTargetParticipant()(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Unit] =
    notifyCounterParticipantAndAcsReplicatorOnError {
      val fromInclusive = processorStore.sentContractsCount
      val toInclusive: NonNegativeLong =
        processorStore.contractOrdinalToSendUpToExclusive.map(_ - 1)
      logger.debug(
        s"Source participant looking up contract ordinals [${fromInclusive.unwrap},${toInclusive.unwrap}]"
      )

      val deltaLong =
        processorStore.contractOrdinalToSendUpToExclusive.unwrap - fromInclusive.unwrap

      for {
        maxNumActiveContractsToProcess <- EitherT.cond[FutureUnlessShutdown](
          deltaLong <= Int.MaxValue.toLong,
          PositiveInt.tryCreate(deltaLong.toInt),
          s"request to send up to ${processorStore.contractOrdinalToSendUpToExclusive} too large relative to $fromInclusive",
        )
        acsReader <- EitherT.fromEither[FutureUnlessShutdown](
          processorStore.acsReaderO.toRight("ACS reader not initialized")
        )

        (haveReachedEndOfAcs, contractBatches) = acsReader.readContracts(
          maxNumActiveContractsToProcess
        )
        acsBatches = splitAcsBatches(contractBatches.flatMap(NonEmpty.from(_)), fromInclusive)
        stopped <- sendBatchesOrStop[IndexedAcsBatch](
          acsBatches,
          sendAcsBatch(_),
          sendTooLargeReason(_, _),
          () => sendCompleted("cannot send the ACS"),
        )
        _ <- EitherTUtil.ifThenET(!stopped)(
          completeAcsBatches(acsBatches, acsReader, haveReachedEndOfAcs)
        )
      } yield ()
    }

  private def completeAcsBatches(
      acsBatches: Seq[IndexedAcsBatch],
      acsReader: AcsReplicationAcsReader,
      haveReachedEndOfAcs: Boolean,
  )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, String, Unit] = {
    processorStore
      .increaseSentContractsCount(NonNegativeInt.tryCreate(acsBatches.map(_.contracts.size).sum))
      .discard
    val sentContractCount = processorStore.sentContractsCount
    for {
      // If there aren't enough contracts, send that we have reached the end of the ACS.
      _ <- EitherTUtil.ifThenET(haveReachedEndOfAcs) {
        val acsDigest = acsReader.extractAcsDigest()
        sendEndOfAcs(s"End of ACS after $sentContractCount contracts", acsDigest)
      }

      _ <- replicationProgressState.updateAcsReplicationProgress(
        requestId,
        AcsReplicationStatus.EphemeralSequencerChannelProgress(
          sentContractCount,
          RepairCounter.Genesis, // write-persistence not used by SP
          Some(acsReader.getAcsDigestHash),
          // Let the PartyReplicator know the SP is done, but let the TP, the channel owner, close the channel.
          fullyProcessedAcs = haveReachedEndOfAcs,
          Some(this),
        ),
      )
    } yield ()
  }

  /** Splits the batches whose message would exceed the channel's limit per message whatever its
    * content, and numbers their contracts.
    */
  private def splitAcsBatches(
      contractBatches: Seq[NonEmpty[Seq[ActiveContract]]],
      firstContractOrdinal: NonNegativeLong,
  ): Seq[IndexedAcsBatch] = {
    val batches = maxPayloadSize.fold(contractBatches)(limit =>
      contractBatches.flatMap(
        splitToFit(
          _,
          (contract: ActiveContract) =>
            contract.contract.serializedSize.toLong + ContractOverheadBytes,
          limit.unwrap.toLong - MessageOverheadBytes,
        )
      )
    )
    contractOrdinalRanges(firstContractOrdinal, batches.map(_.size)).zip(batches).map {
      case ((fromInclusive, toInclusive), batch) =>
        IndexedAcsBatch(batch, fromInclusive, toInclusive)
    }
  }

  /** Serializes the batch only now, so that a read's batches are not all held at once. */
  private def sendAcsBatch(batch: IndexedAcsBatch)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SendPayloadError, Unit] = {
    val acsBatch = AcsReplicationSourceParticipantMessage(
      AcsReplicationSourceParticipantMessage.AcsBatch(batch.contracts)
    )(AcsReplicationSourceParticipantMessage.protocolVersionRepresentativeFor(protocolVersion))
    sendPayloadWithinLimits(
      s"ACS batch from ${batch.fromInclusive} to ${batch.toInclusive}",
      acsBatch.toByteString,
    )
  }

  private def tooLargeCause(batch: IndexedAcsBatch, rejection: String): String = {
    val contracts = batch.contracts.forgetNE match {
      case Seq(contract) =>
        val contractId = contract.contract.createdEvent.fold("")(_.contractId)
        s"Contract $contractId (ordinal ${batch.fromInclusive})"
      case _ => s"Contract ordinals ${batch.fromInclusive} to ${batch.toInclusive}"
    }
    s"$contracts cannot be sent in one channel message: $rejection. The receiving member's limit is " +
      s"the synchronizer parameter maxRequestSize at $asOf; the sequencer applies a changed " +
      "maxRequestSize after a restart. " +
      "Alternatively, replicate the party's ACS with an ACS export and import."
  }

  /** Tells the target participant why the ACS cannot be sent, if the reason fits in a channel
    * message.
    */
  private def sendTooLargeReason(batch: IndexedAcsBatch, rejection: String)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Unit] = {
    val cause = tooLargeCause(batch, rejection)
    logger.warn(s"Cannot send the ACS: $cause")
    maxPayloadSize.flatMap(errorWithinLimit(cause, _, protocolVersion)) match {
      case Some(error) => sendPayload("error", error.toByteString)
      case None =>
        logger.info("Ending the channel without the reason, as it does not fit in a message")
        EitherTUtil.unitUS
    }
  }

  private def sendEndOfAcs(
      endOfStreamMessage: String,
      acsDigest: AcsReplicationSourceParticipantMessage.AcsDigest,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Unit] = {
    logger.info(endOfStreamMessage)
    val acsDigestByteString = acsDigest.toByteString
    for {
      signature <- signAcsDigest(acsDigestByteString)
      endOfACS = AcsReplicationSourceParticipantMessage(
        AcsReplicationSourceParticipantMessage.EndOfAcs(acsDigest, acsDigestByteString, signature)
      )(
        AcsReplicationSourceParticipantMessage.protocolVersionRepresentativeFor(protocolVersion)
      )
      _ <- sendPayload(endOfStreamMessage, endOfACS.toByteString)
    } yield {
      processorStore.setHasEndOfACSBeenReached()
      // Don't send an onComplete or close the channel yet. Let the TP as the owner of the channel close.
      // Having the target participant send the onComplete and initiate closing of the channel also avoids
      // flaky warnings in case the TP has not processed the EndOfACS message yet.
    }
  }

  private def signAcsDigest(
      acsDigestByteString: ByteString
  )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, String, Signature] =
    for {
      cryptoClient <- EitherT.fromEither[FutureUnlessShutdown](
        getCryptoClient.toRight(s"Need crypto client for signing")
      )
      // Use the signing key valid at asOf, which both participants agree on, so that a key
      // rotation during the replication does not fail it. The digest is sent only over the
      // authenticated channel, which uses the participants' current keys.
      snapshot <- EitherT.right[String](cryptoClient.snapshot(asOf))
      acsDigestHash = Hash
        .build(HashPurpose.AcsReplicationDigest, HashAlgorithm.Sha256)
        .addByteString(acsDigestByteString)
        .finish()
      signature <- snapshot
        .sign(
          acsDigestHash,
          SigningKeyUsage.ProtocolOnly,
          signingTimestampOverrides = None,
        )
        .leftMap(err => s"Failed to sign ACS digest: $err")
    } yield signature

  override protected def hasEndOfACSBeenReached: Boolean = processorStore.hasEndOfACSBeenReached

  /** SP should still reconnect after sending all ACS in case TP decides to restart the ACS
    * replication.
    */
  override protected def notifyOnDisconnectAfterEndOfAcs(status: Either[String, Unit]): Boolean =
    status.isLeft

  override def onClosed(): Unit = {
    processorStore.resetConnection()
    super.onClosed()
  }
}

object AcsReplicationSourceParticipantProcessor {

  /** Upper bound on what an ACS batch message adds to its contracts, apart from their framing. */
  private[acsreplication] val MessageOverheadBytes: Long = 64L

  /** Upper bound on the framing of one contract in an ACS batch message. */
  private[acsreplication] val ContractOverheadBytes: Long = 12L

  /** Splits a batch, keeping its order, into the fewest consecutive batches whose total size stays
    * within the limit. An element above the limit forms a batch of its own.
    */
  private[acsreplication] def splitToFit[T](
      batch: NonEmpty[Seq[T]],
      size: T => Long,
      limit: Long,
  ): Seq[NonEmpty[Seq[T]]] = {
    val (completed, current, _) =
      batch.forgetNE.foldLeft((Vector.empty[Vector[T]], Vector.empty[T], 0L)) {
        case ((completed, current, currentSize), element) =>
          val elementSize = size(element)
          if (current.nonEmpty && currentSize + elementSize > limit)
            (completed :+ current, Vector(element), elementSize)
          else (completed, current :+ element, currentSize + elementSize)
      }
    (completed :+ current).flatMap(NonEmpty.from(_))
  }

  /** Sends the batches in order. At the first batch above the channel's size limits, sends the
    * reason why it cannot be sent instead and ends the channel. This does not fail the replication
    * on the source participant: the end of the channel is handled as any disconnect, so that a
    * later attempt of the target participant can succeed, for example after the sequencer's limit
    * has been raised. Returns whether it stopped.
    */
  private[acsreplication] def sendBatchesOrStop[B](
      batches: Seq[B],
      sendBatch: B => EitherT[FutureUnlessShutdown, SendPayloadError, Unit],
      sendReason: (B, String) => EitherT[FutureUnlessShutdown, String, Unit],
      endChannel: () => EitherT[FutureUnlessShutdown, String, Unit],
  )(implicit executionContext: ExecutionContext): EitherT[FutureUnlessShutdown, String, Boolean] =
    MonadUtil.foldLeftM[EitherT[FutureUnlessShutdown, String, *], Boolean, B](false, batches) {
      case (true, _) => EitherT.rightT[FutureUnlessShutdown, String](true)
      case (false, batch) =>
        EitherT(sendBatch(batch).value.map {
          case Right(()) => Right(None)
          case Left(SendPayloadError.PayloadTooLarge(rejection)) => Right(Some(rejection))
          case Left(SendPayloadError.Failed(error)) => Left(error)
        }).flatMap {
          case None => EitherT.rightT[FutureUnlessShutdown, String](false)
          case Some(rejection) =>
            sendReason(batch, rejection).flatMap(_ => endChannel()).map(_ => true)
        }
    }

  /** The error message with the cause, shortened so that it fits in the channel's limit per
    * message, or None if not even one character of the cause fits.
    */
  private[acsreplication] def errorWithinLimit(
      cause: String,
      maxPayloadSize: NonNegativeInt,
      protocolVersion: ProtocolVersion,
  ): Option[AcsReplicationSourceParticipantMessage] = {
    def error(reason: String) = AcsReplicationSourceParticipantMessage(
      AcsReplicationSourceParticipantMessage.Error(reason),
      protocolVersion,
    )
    val reason = cause.take(AcsReplicationSourceParticipantMessage.Error.MaxReasonLength)
    // Removing a character removes at least one byte.
    val excessBytes = error(reason).toByteString.size - maxPayloadSize.unwrap
    Option
      .when(reason.length > excessBytes)(error(reason.dropRight(excessBytes.max(0))))
      .filter(_.toByteString.size <= maxPayloadSize.unwrap)
  }

  /** The inclusive contract ordinals of consecutive batches of the specified sizes. */
  private[acsreplication] def contractOrdinalRanges(
      firstContractOrdinal: NonNegativeLong,
      batchSizes: Seq[Int],
  ): Seq[(NonNegativeLong, NonNegativeLong)] =
    batchSizes.zip(batchSizes.scanLeft(firstContractOrdinal.unwrap)(_ + _)).map {
      case (batchSize, fromInclusive) =>
        (
          checked(NonNegativeLong.tryCreate(fromInclusive)),
          checked(NonNegativeLong.tryCreate(fromInclusive + batchSize - 1L)),
        )
    }

  /** An ACS batch with the ordinals of its contracts. */
  private[acsreplication] final case class IndexedAcsBatch(
      contracts: NonEmpty[Seq[ActiveContract]],
      fromInclusive: NonNegativeLong,
      toInclusive: NonNegativeLong,
  )

  /** Validates the contract ordinal requested by the target participant and converts it to the
    * exclusive upper bound that the source participant tracks. Separate function for unit testing.
    *
    * @param currentExclusive
    *   The exclusive contract ordinal up to which the source participant has been asked to send.
    * @param requestedMaxInclusive
    *   The inclusive contract ordinal requested by the untrusted target participant.
    * @return
    *   The new exclusive upper bound, or an error if the requested ordinal is not strictly
    *   increasing or is too large to have an exclusive upper bound.
    */
  private[acsreplication] def contractOrdinalToSendUpToExclusive(
      currentExclusive: NonNegativeLong,
      requestedMaxInclusive: NonNegativeLong,
  ): Either[String, NonNegativeLong] =
    for {
      // Check that the target participant is requesting higher contract ordinals.
      _ <- Either.cond(
        requestedMaxInclusive.unwrap >= currentExclusive.unwrap,
        (),
        s"Target participant requested contract ordinals that are not strictly increasing $requestedMaxInclusive compared to previous ordinal ${currentExclusive.unwrap - 1}",
      )
      value <- NonNegativeLong.create(requestedMaxInclusive.unwrap + 1L).leftMap(_.message)
    } yield value

  def initialize(
      psid: PhysicalSynchronizerId,
      partyId: PartyId,
      requestId: Hash,
      asOf: CantonTimestamp,
      sourceParticipantId: ParticipantId,
      excludedStakeholders: Set[PartyId],
      agreedAt: CantonTimestamp,
      lapiIndexService: InternalIndexService,
      replicationProgressState: store.AcsReplicationProgress,
      onError: String => Unit,
      onDisconnect: (String, TraceContext) => Unit,
      config: AcsReplicationSourceConfig,
      ledgerApiStore: LedgerApiStore,
      futureSupervisor: FutureSupervisor,
      exitOnFatalFailures: Boolean,
      timeouts: ProcessingTimeout,
      loggerFactory: NamedLoggerFactory,
      testInterceptor: AcsReplicationTestInterceptor = AcsReplicationTestInterceptor.AlwaysProceed,
  )(implicit
      executionContext: ExecutionContext,
      traceContext: TraceContext,
      mat: Materializer,
  ): EitherT[FutureUnlessShutdown, String, AcsReplicationSourceParticipantProcessor] =
    for {
      effectiveAtLapiOffset <- EitherT(
        ledgerApiStore
          .lastSynchronizerOffsetBeforeOrAtRecordTime(psid.logical, asOf)
          .map(
            _.flatMap(_.lastSynchronizerOffset.map(_.offset))
              .toRight(s"Cannot locate Ledger API offset at $asOf for $partyId")
          )
      )
    } yield new AcsReplicationSourceParticipantProcessor(
      psid,
      partyId,
      requestId,
      asOf,
      effectiveAtLapiOffset,
      excludedStakeholders,
      sourceParticipantId,
      agreedAt,
      lapiIndexService,
      replicationProgressState,
      onError,
      onDisconnect,
      config,
      futureSupervisor,
      exitOnFatalFailures,
      timeouts,
      loggerFactory
        .append("psid", psid.toProtoPrimitive)
        .append("partyId", partyId.toProtoPrimitive)
        .append("requestId", requestId.toHexString),
      testInterceptor,
    )
}
