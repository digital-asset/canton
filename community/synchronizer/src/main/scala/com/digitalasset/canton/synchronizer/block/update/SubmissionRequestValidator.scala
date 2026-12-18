// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.block.update

import cats.data.{EitherT, WriterT}
import cats.kernel.Monoid
import cats.syntax.either.*
import cats.syntax.eq.*
import cats.syntax.traverse.*
import com.digitalasset.base.error.BaseAlarm
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.crypto.SignatureCheckError.GeneralError
import com.digitalasset.canton.crypto.{
  HashPurpose,
  SignatureCheckError,
  SyncCryptoApi,
  SynchronizerSnapshotSyncCryptoApi,
}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.error.CantonBaseError
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.{ErrorLoggingContext, NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.sequencing.GroupAddressResolver
import com.digitalasset.canton.sequencing.protocol.*
import com.digitalasset.canton.sequencing.traffic.TrafficReceipt
import com.digitalasset.canton.synchronizer.block.LedgerBlockEvent
import com.digitalasset.canton.synchronizer.block.update.BlockUpdateGeneratorImpl.PrevalidationOutcome
import com.digitalasset.canton.synchronizer.sequencer.*
import com.digitalasset.canton.synchronizer.sequencer.errors.SequencerError
import com.digitalasset.canton.synchronizer.sequencer.store.SequencerMemberValidator
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.client.TopologySnapshot
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.{
  EitherTUtil,
  MaxBytesToDecompress,
  MonadUtil,
  TracedPossiblyPrevalidated,
}
import com.digitalasset.canton.version.ProtocolVersion

import scala.concurrent.ExecutionContext

import SubmissionRequestValidator.*

/** Validates a single [[SubmissionRequest]] within a chunk.
  *
  * Can run in parallel to other submission requests.
  *
  * @param enablePrevalidation
  *   if true then we will move the signature validation into its separate stage
  *
  * NOTE RENAME ME INTO PARALLESUBMISSIONREQUESTVALIDATOR
  */
private[update] final class SubmissionRequestValidator(
    inFlightAggregationHandler: InFlightAggregationHandler,
    memberValidator: SequencerMemberValidator,
    protocolVersion: ProtocolVersion,
    enablePrevalidation: Boolean,
    parallelism: PositiveInt,
    override val loggerFactory: NamedLoggerFactory,
) extends NamedLogging {

  def prevalidateEvent(
      approxCryptoSnapshot: SynchronizerSnapshotSyncCryptoApi,
      event: LedgerBlockEvent,
  )(implicit
      traceContext: TraceContext,
      executionContext: ExecutionContext,
  ): FutureUnlessShutdown[TracedPossiblyPrevalidated[LedgerBlockEvent]] = if (!enablePrevalidation)
    FutureUnlessShutdown.pure(TracedPossiblyPrevalidated(event, prevalidated = false))
  else
    // pre-validate all signatures mechanically that are used.
    // whether the key used is really valid at the time of sequencing is then checked again, but
    // that check is much cheaper than checking the signatures
    event match {
      case send: LedgerBlockEvent.Send =>
        val submissionSignatureFE =
          checkSignatureOnSubmissionRequest(
            TracedPossiblyPrevalidated.notValidated(send.signedSubmissionRequest),
            approxCryptoSnapshot,
            reportError = false,
          ).value
        // Bound the decompression of the whole batch by `maxRequestSize` of the approximate
        // snapshot, and decompress a copy only, so that the decompressed bytes are not retained
        // by the event.
        val batchSignatureFE = for {
          parameters <- approxCryptoSnapshot.ipsSnapshot
            // The approximate snapshot may not yet know the parameters; the sequencing-time check warns
            .findDynamicSynchronizerParametersOrDefault(protocolVersion, warnOnUsingDefault = false)
          boundedSubmissionRequest = send.signedSubmissionRequest.content.withDecompressionPolicy(
            DecompressionPolicy.Cumulative(MaxBytesToDecompress(parameters.maxRequestSize.value))
          )
          result <- checkClosedEnvelopesSignatures(
            approxCryptoSnapshot,
            TracedPossiblyPrevalidated.notValidated(boundedSubmissionRequest),
            approxCryptoSnapshot.ipsSnapshot.timestamp,
            reportError = false,
          ).value
        } yield result
        for {
          submissionIsValidSignature <- submissionSignatureFE
          envelopesHaveValidSignature <- batchSignatureFE
        } yield {
          // if all have valid signatures, then we'll mark this event as prevalidated, which means that the signature
          // validation will be skipped, and we only need to check that the key used was really the one valid
          // at the given time (using verifyKeyOwner)
          TracedPossiblyPrevalidated(
            send,
            prevalidated = submissionIsValidSignature.isRight && envelopesHaveValidSignature.isRight,
          )
        }
      case ack: LedgerBlockEvent.Acknowledgment =>
        ack.request
          .verifySignature(
            approxCryptoSnapshot,
            ack.request.content.member,
            HashPurpose.AcknowledgementSignature,
          )
          .value
          .map { result =>
            TracedPossiblyPrevalidated(ack, prevalidated = result.isRight)
          }
    }

  /** Performs validations that don't affect any state and resolves groups to members. Can and
    * should be run in parallel on many submissions (e.g. in a chunk).
    *
    * Upon a Left, we stop processing the submission request and produce the sequenced output event.
    * We use [[SequencedEventValidation]] as a return result in order to capture whether the event,
    * despite returning a left, should be charged to the submitting sender.
    *
    * We can do this after we validated the submission signature.
    */
  def performIndependentValidations(
      sequencingTimestamp: CantonTimestamp,
      signedSubmissionRequest: TracedPossiblyPrevalidated[SignedContent[SubmissionRequest]],
      sequencingSnapshot: SyncCryptoApi,
  )(implicit
      traceContext: TraceContext,
      executionContext: ExecutionContext,
  ): SequencedEventValidation[PrevalidationOutcome] = {
    val submissionRequest = signedSubmissionRequest.value.content
    for {
      senderIsAuthorized <- EitherT
        .right(
          if (protocolVersion > ProtocolVersion.v37)
            isSenderAuthorized(
              submissionRequest.sender,
              sequencingSnapshot.ipsSnapshot,
              sequencingTimestamp,
            )
          else memberValidator.isMemberRegisteredAt(submissionRequest.sender, sequencingTimestamp)
        )
        .mapK(validationFUSK)
      _ <- EitherTUtil
        .condUnitET[FutureUnlessShutdown](
          senderIsAuthorized, {
            if (protocolVersion > ProtocolVersion.v37)
              logger.warn(
                s"Sender [${submissionRequest.sender}] " +
                  s"of submission request [${submissionRequest.messageId}] is not authorized " +
                  s"by the topology snapshot at ${sequencingSnapshot.ipsSnapshot.timestamp} " +
                  "to send. Dropping submission request."
              )
            else
              logger.warn(
                s"Sender [${submissionRequest.sender}] of send request [${submissionRequest.messageId}] " +
                  "is not registered so cannot send or receive events. Dropping send request."
              )
            SubmissionOutcome.Discard
          },
        )
        .mapK(validationFUSK)
      // Warn if we use an approximate snapshot but only after we've read at least one
      _ <- checkSignatureOnSubmissionRequest(
        signedSubmissionRequest,
        sequencingSnapshot,
      ).mapK(validationFUSK)
      // At this point we know the sender has indeed properly signed the submission request
      // so we'll want to run the traffic control logic
      _ <- EitherT.liftF[SequencedEventValidationF, SubmissionOutcome, Unit](
        WriterT.tell(TrafficConsumption(true))
      )
      _ <- EitherT.cond[SequencedEventValidationF](
        sequencingTimestamp <= submissionRequest.maxSequencingTime,
        (),
        // The sequencer is beyond the timestamp allowed for sequencing this request so it is silently dropped.
        // A correct sender should be monitoring their sequenced events and notice that the max-sequencing-time has been
        // exceeded and trigger a timeout.
        // We don't log this as a warning as it is expected behaviour. Within a distributed network, the source of
        // a delay can come from different nodes and we should only log this as a warning in a way where we can
        // attribute the delay to a specific node.
        {
          com.digitalasset.canton.synchronizer.sequencer.errors.SequencerError.ExceededMaxSequencingTime
            .Error(
              sequencingTimestamp,
              submissionRequest.maxSequencingTime,
              submissionRequest.messageId.unwrap,
            )
            .discard
          SubmissionOutcome.Discard // we have to drop this one as the client will not expect a receipt AFTER max sequencing time
        },
      )
      _ <- EitherT
        .cond[FutureUnlessShutdown](
          SubmissionRequestValidations.checkToAtMostOneMediator(submissionRequest),
          (),
          SubmissionRequestValidator.discardOrBetterRejectInvalidRequest(
            submissionRequest,
            sequencingTimestamp,
            "checkToAtMostOneMediator",
            "Submission request has more than one mediator recipient",
            protocolVersion,
          ),
        )
        .mapK(validationFUSK)
      // Check members addressed directly in the batch. Group recipients are expanded later and
      //  their members are checked during resolution.
      _ <- checkRecipientsAreAuthorized(
        submissionRequest,
        sequencingTimestamp,
        sequencingSnapshot.ipsSnapshot,
        submissionRequest.batch.allMembers,
      ).mapK(validationFUSK)

      _ <- checkClosedEnvelopesSignatures(
        sequencingSnapshot,
        signedSubmissionRequest.map(_.content),
        sequencingTimestamp,
      ).mapK(validationFUSK)
      _ <- checkDeclaredDecompressedSize(
        submissionRequest,
        sequencingTimestamp,
        sequencingSnapshot,
      ).mapK(validationFUSK)
      recipients <-
        resolveSubmissionRequestRecipients(
          submissionRequest,
          sequencingTimestamp,
          sequencingSnapshot,
        ).mapK(validationFUSK)
      // compute the aggregation id last (we keep this here as the old code computed
      // the aggregation id as first step in the sequential stage. we now do this in the
      // parallel stage but preserve the same order of operation)
      aggregationInfo <- inFlightAggregationHandler
        .computeAggregationIdAndValidateAggregationRule(
          sequencingTimestamp,
          sequencingSnapshot,
          submissionRequest,
        )
        .mapK(validationFUSK)
    } yield PrevalidationOutcome(recipients, aggregationInfo)
  }

  private def isSenderAuthorized(
      sender: Member,
      topologySnapshot: TopologySnapshot,
      sequencingTimestamp: CantonTimestamp,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Boolean] =
    sender match {
      case participantId: ParticipantId =>
        // Transaction-submission permissions are enforced by the protocol, not the sequencer.
        topologySnapshot.isParticipantActiveAndCanLoginAt(participantId, sequencingTimestamp)
      case mediatorId: MediatorId => topologySnapshot.isMediatorActive(mediatorId)
      case sequencerId: SequencerId => topologySnapshot.isSequencerActive(sequencerId)
    }

  private def isRecipientAuthorized(
      member: Member,
      topologySnapshot: TopologySnapshot,
  )(implicit
      traceContext: TraceContext,
      executionContext: ExecutionContext,
  ): FutureUnlessShutdown[Boolean] =
    member match {
      case participantId: ParticipantId =>
        // Login restrictions do not prevent events from being addressed to an active participant.
        topologySnapshot.isParticipantActive(participantId)
      case mediatorId: MediatorId => topologySnapshot.isMediatorActive(mediatorId)
      case sequencerId: SequencerId =>
        // Passive sequencers may receive events even though they are not authorized senders.
        topologySnapshot
          .sequencerGroup()
          .map(
            _.exists(group =>
              group.active.contains(sequencerId) || group.passive.contains(sequencerId)
            )
          )
    }

  // TODO(#18401): This method should be harmonized with the GroupAddressResolver
  private def resolveSubmissionRequestRecipients(
      submissionRequest: SubmissionRequest,
      sequencingTimestamp: CantonTimestamp,
      topologyOrSequencingSnapshot: SyncCryptoApi,
  )(implicit
      executionContext: ExecutionContext,
      traceContext: TraceContext,
  ): EitherT[FutureUnlessShutdown, SubmissionOutcome, Set[MemberRecipientOrBroadcast]] = {
    val groupRecipients = submissionRequest.batch.allRecipients.collect {
      // Note: we don't resolve AllMembersOfSynchronizer as it is encoded as -1 and handled internally by db sequencer
      case group: GroupRecipient if group =!= AllMembersOfSynchronizer =>
        group
    }

    val hasBroadcast = submissionRequest.batch.allRecipients.contains(AllMembersOfSynchronizer)

    if (groupRecipients.isEmpty)
      EitherT.rightT(Set.empty)
    else
      for {
        mediatorGroupsMembers <-
          expandMediatorGroupRecipients(
            submissionRequest,
            sequencingTimestamp,
            groupRecipients,
            topologyOrSequencingSnapshot,
          )
        sequencersOfSynchronizerMembers <-
          expandSequencersOfSynchronizerGroupRecipients(
            submissionRequest,
            sequencingTimestamp,
            topologyOrSequencingSnapshot,
            groupRecipients,
          )
      } yield (mediatorGroupsMembers ++ sequencersOfSynchronizerMembers).map(member =>
        MemberRecipient(member)
      ) ++ (if (hasBroadcast) Set(AllMembersOfSynchronizer) else Set.empty)
  }

  private def expandSequencersOfSynchronizerGroupRecipients(
      submissionRequest: SubmissionRequest,
      sequencingTimestamp: CantonTimestamp,
      topologyOrSequencingSnapshot: SyncCryptoApi,
      groupRecipients: Set[GroupRecipient],
  )(implicit
      executionContext: ExecutionContext,
      traceContext: TraceContext,
  ): EitherT[FutureUnlessShutdown, SubmissionOutcome, Set[Member]] = {
    val useSequencersOfSynchronizer = groupRecipients.contains(SequencersOfSynchronizer)
    if (useSequencersOfSynchronizer) {
      for {
        sequencers <- EitherT(
          topologyOrSequencingSnapshot.ipsSnapshot
            .sequencerGroup()
            .map(
              _.fold[Either[SubmissionOutcome, Set[Member]]](
                // TODO(#14322): review if still applicable and consider an error code (SequencerDeliverError)
                Left(
                  SubmissionOutcome.Reject.logAndCreate(
                    submissionRequest,
                    sequencingTimestamp,
                    SequencerErrors.SubmissionRequestRefused("No sequencer group found"),
                  )
                )
              )(group => Right((group.active.forgetNE ++ group.passive).toSet[Member]))
            )
        )
        _ <-
          // Gate registration checks too: through PV 37, expanded sequencers were unchecked.
          //  Checking them could fork a synchronizer running mixed-version sequencers.
          if (protocolVersion > ProtocolVersion.v37)
            // Group addresses are excluded from batch.allMembers, so check the expanded members.
            checkRecipientsAreAuthorized(
              submissionRequest,
              sequencingTimestamp,
              topologyOrSequencingSnapshot.ipsSnapshot,
              sequencers,
            )
          else EitherT.rightT[FutureUnlessShutdown, SubmissionOutcome](())
      } yield sequencers
    } else
      EitherT.rightT[FutureUnlessShutdown, SubmissionOutcome](
        Set.empty[Member]
      )
  }

  private def expandMediatorGroupRecipients(
      submissionRequest: SubmissionRequest,
      sequencingTimestamp: CantonTimestamp,
      groupRecipients: Set[GroupRecipient],
      topologyOrSequencingSnapshot: SyncCryptoApi,
  )(implicit
      traceContext: TraceContext,
      executionContext: ExecutionContext,
  ): EitherT[FutureUnlessShutdown, SubmissionOutcome, Set[Member]] = {
    val mediatorGroups =
      groupRecipients.collect { case MediatorGroupRecipient(group) =>
        group
      }.toSeq
    if (mediatorGroups.isEmpty)
      EitherT.rightT[FutureUnlessShutdown, SubmissionOutcome](
        Set.empty
      )
    else
      for {
        groups <- topologyOrSequencingSnapshot.ipsSnapshot
          .mediatorGroupsOfAll(mediatorGroups)
          .leftMap(nonExistingGroups =>
            // TODO(#14322): review if still applicable and consider an error code (SequencerDeliverError)
            SubmissionOutcome.Reject.logAndCreate(
              submissionRequest,
              sequencingTimestamp,
              SequencerErrors.SubmissionRequestRefused(
                s"The following mediator groups do not exist $nonExistingGroups"
              ),
            ): SubmissionOutcome
          )
        _ <- MonadUtil.parTraverseWithLimit(parallelism)(groups) { group =>
          // Group members are not included in batch.allMembers, so validate the expanded members
          //  here rather than relying on checkRecipientsAreAuthorized.
          val members = group.active.forgetNE ++ group.passive
          if (protocolVersion > ProtocolVersion.v37)
            checkRecipientsAreAuthorized(
              submissionRequest,
              sequencingTimestamp,
              topologyOrSequencingSnapshot.ipsSnapshot,
              members.toSet,
            )
          else
            EitherT(
              memberValidator
                .areMembersRegisteredAt(members, sequencingTimestamp)
                .map { registered =>
                  val nonRegistered = registered.flatMap {
                    case (member, false) => Some(member)
                    case (_, true) => None
                  }
                  Either.cond(
                    nonRegistered.isEmpty,
                    (),
                    SubmissionOutcome.Reject.logAndCreate(
                      submissionRequest,
                      sequencingTimestamp,
                      SequencerErrors.SubmissionRequestRefused(
                        s"The mediator group ${group.index} contains non registered mediators $nonRegistered"
                      ),
                    ): SubmissionOutcome,
                  )
                }
            )
        }
      } yield GroupAddressResolver.asGroupRecipientsToMembers(groups).values.toSet.flatten
  }

  private def checkClosedEnvelopesSignatures(
      topologyOrSequencingSnapshot: SyncCryptoApi,
      submissionRequest: TracedPossiblyPrevalidated[SubmissionRequest],
      sequencingTimestamp: CantonTimestamp,
      reportError: Boolean = true,
  )(implicit
      traceContext: TraceContext,
      executionContext: ExecutionContext,
  ): EitherT[FutureUnlessShutdown, SubmissionOutcome, Unit] = {
    // Decompress sequentially, so that the batch's decompression budget is charged by an envelope
    // before the next one is decompressed. Otherwise, concurrent decompressions could overshoot a
    // cumulative budget. Only the signature verification runs in parallel.
    val signatureCheck = for {
      closedUncompressedEnvelopes <- EitherT.fromEither[FutureUnlessShutdown](
        submissionRequest.value.batch.envelopes
          .traverse(_.toClosedUncompressedEnvelopeResult)
          .leftMap[SignatureCheckError] { deserializationError =>
            GeneralError(new IllegalArgumentException(deserializationError.message))
          }
      )
      _ <- MonadUtil.parTraverseWithLimit_(parallelism)(closedUncompressedEnvelopes) {
        closedUncompressedEnvelope =>
          if (submissionRequest.prevalidated)
            closedUncompressedEnvelope.verifyKeyUsage(
              topologyOrSequencingSnapshot,
              submissionRequest.value.sender,
            )
          else
            closedUncompressedEnvelope.verifySignatures(
              topologyOrSequencingSnapshot,
              submissionRequest.value.sender,
            )
      }
    } yield ()
    signatureCheck
      .leftMap { error =>
        SubmissionRequestValidator.discardOrBetterRejectInvalidRequest(
          submissionRequest.value,
          sequencingTimestamp,
          "checkClosedEnvelopesSignatures",
          error.show,
          protocolVersion,
          reportError = reportError,
        )
      }
  }

  private def checkDeclaredDecompressedSize(
      submissionRequest: SubmissionRequest,
      sequencingTimestamp: CantonTimestamp,
      sequencingSnapshot: SyncCryptoApi,
  )(implicit
      traceContext: TraceContext,
      executionContext: ExecutionContext,
  ): EitherT[FutureUnlessShutdown, SubmissionOutcome, Unit] =
    for {
      parameters <- EitherT.right[SubmissionOutcome](
        sequencingSnapshot.ipsSnapshot.findDynamicSynchronizerParametersOrDefault(protocolVersion)
      )
      _ <- EitherT
        .fromEither[FutureUnlessShutdown](
          SubmissionRequestValidations.checkDeclaredDecompressedSize(
            submissionRequest,
            parameters.maxRequestSize,
            protocolVersion,
          )
        )
        .leftMap(error =>
          discardOrBetterRejectInvalidRequest(
            submissionRequest,
            sequencingTimestamp,
            "checkDeclaredDecompressedSize",
            error,
            protocolVersion,
          )
        )
    } yield ()

  /** Checks registration at every PV and topology authorization only above PV 37, so direct
    * recipients can be checked unconditionally. Expanded group recipients need caller-side gating
    * where legacy registration checks differed.
    */
  private def checkRecipientsAreAuthorized(
      submissionRequest: SubmissionRequest,
      sequencingTimestamp: CantonTimestamp,
      topologySnapshot: TopologySnapshot,
      members: Set[Member],
  )(implicit
      executionContext: ExecutionContext,
      traceContext: TraceContext,
  ): EitherT[FutureUnlessShutdown, SubmissionOutcome, Unit] =
    for {
      registeredRecipients <- EitherT.right(
        memberValidator.areMembersRegisteredAt(members.toSeq, sequencingTimestamp)
      )
      unknownRecipients = registeredRecipients.collect { case (member, false) => member }.toSeq
      _ <- EitherT.cond[FutureUnlessShutdown](
        unknownRecipients.isEmpty,
        (),
        SubmissionOutcome.Reject.logAndCreate(
          submissionRequest,
          sequencingTimestamp,
          SequencerErrors.UnknownRecipients(unknownRecipients),
        ): SubmissionOutcome,
      )
      unauthorizedRecipients <-
        EitherT
          .right(
            if (protocolVersion > ProtocolVersion.v37)
              MonadUtil
                .parTraverseWithLimit(parallelism)(members.toSeq) { member =>
                  isRecipientAuthorized(member, topologySnapshot)
                    .map(member -> _)
                }
                .map(_.collect { case (member, false) => member })
            else FutureUnlessShutdown.pure(Seq.empty[Member])
          )

      res <- EitherT.cond[FutureUnlessShutdown](
        unauthorizedRecipients.isEmpty,
        (),
        SubmissionOutcome.Reject.logAndCreate(
          submissionRequest,
          sequencingTimestamp,
          SequencerErrors.UnauthorizedRecipients(unauthorizedRecipients),
        ): SubmissionOutcome,
      )
    } yield res

  private def checkSignatureOnSubmissionRequest(
      signedSubmissionRequest: TracedPossiblyPrevalidated[SignedContent[SubmissionRequest]],
      topologyOrSequencingSnapshot: SyncCryptoApi,
      reportError: Boolean = true,
  )(implicit
      traceContext: TraceContext,
      executionContext: ExecutionContext,
  ): EitherT[FutureUnlessShutdown, SubmissionOutcome, Unit] = {

    val alarm = for {
      _ <-
        (if (signedSubmissionRequest.prevalidated)
           signedSubmissionRequest.value.verifyKeyUsage(
             topologyOrSequencingSnapshot,
             signedSubmissionRequest.value.content.sender,
           )
         else
           signedSubmissionRequest.value
             .verifySignature(
               topologyOrSequencingSnapshot,
               signedSubmissionRequest.value.content.sender,
               HashPurpose.SubmissionRequestSignature,
             ))
          .leftMap[BaseAlarm](error =>
            SequencerError.InvalidSubmissionRequestSignature.Error(
              signedSubmissionRequest.value,
              error,
              topologyOrSequencingSnapshot.ipsSnapshot.timestamp,
              signedSubmissionRequest.value.timestampOfSigningKey,
            )
          )
    } yield ()
    alarm.leftMap { a =>
      if (reportError)
        a.report()
      SubmissionOutcome.Discard // must discard as the sender is not verified so cannot be charged for traffic
    }
  }
}

private[update] object SubmissionRequestValidator {
  // Effect type used in validation flow - passes along the traffic consumption state that is utilized
  // at the end of the processing to decide on traffic consumption
  type SequencedEventValidationF[A] = WriterT[FutureUnlessShutdown, TrafficConsumption, A]
  // Type of validation methods, uses SequencedEventValidationF as the F of an EitherT
  // This gives us short circuiting semantics while having access to the traffic consumption state at the end
  type SequencedEventValidation[A] = EitherT[SequencedEventValidationF, SubmissionOutcome, A]
  def validationFUSK(implicit executionContext: ExecutionContext) =
    WriterT.liftK[FutureUnlessShutdown, TrafficConsumption]

  /** Report invalid requests
    *
    * @param stepTextIncludedInRejection
    *   which check failed (be careful when changing to avoid ledger forks)
    */
  def discardOrBetterRejectInvalidRequest(
      submissionRequest: SubmissionRequest,
      sequencingTimestamp: CantonTimestamp,
      stepTextIncludedInRejection: String,
      error: String,
      protocolVersion: ProtocolVersion,
      reportError: Boolean = true,
  )(implicit errorLoggingContext: ErrorLoggingContext): SubmissionOutcome =
    // We reject the request so the sender cannot just use traffic for free
    if (protocolVersion > ProtocolVersion.v36) {
      val rejection =
        SequencerErrors.SubmissionRequestMalformedAndRejected(stepTextIncludedInRejection)
      val ret = SubmissionOutcome.Reject.logAndCreate(
        submissionRequest,
        sequencingTimestamp,
        rejection,
        Some(error),
        reportError = reportError,
      )
      ret
    } else {
      // don't include the detailed error message in the rejection to avoid ledger forks due to changed strings
      if (reportError) {
        errorLoggingContext.info(
          s"Error occurred when processing request $sequencingTimestamp: $stepTextIncludedInRejection => $error"
        )
        val rejection =
          SequencerErrors.SubmissionRequestMalformed.Error(
            submissionRequest,
            stepTextIncludedInRejection + " failed.",
          )
        rejection.report()
      }
      SubmissionOutcome.Discard
    }

  object TrafficConsumption {
    implicit val accumulatedTrafficCostMonoid: Monoid[TrafficConsumption] =
      new Monoid[TrafficConsumption] {
        override def empty: TrafficConsumption = TrafficConsumption(false)
        override def combine(x: TrafficConsumption, y: TrafficConsumption): TrafficConsumption =
          TrafficConsumption(x.consume || y.consume)
      }
  }

  /** Encodes whether or not traffic should be consumed for the sender for a sequenced event.
    * Currently this is just a boolean but can be expended later to cover more granular cost
    * accumulation depending on delivery, validation etc...
    */
  final case class TrafficConsumption(consume: Boolean)

  final case class SubmissionRequestValidationResult(
      inFlightAggregations: InFlightAggregations,
      outcome: SubmissionOutcome,
      latestSequencerEventTimestamp: Option[CantonTimestamp],
  ) {

    // When we reach the end of the validation, we decide based on the outcome so far
    // if we should try to consume traffic for the event.
    def shouldTryToConsumeTraffic: Boolean = outcome match {
      // The happy case where the request will be delivered - traffic should be consumed
      case _: SubmissionOutcome.Deliver => true
      // This is a deliver receipt from an aggregated submission - traffic should be consumed
      case _: SubmissionOutcome.DeliverReceipt => true
      // If the submission is rejected, the sender will receive a receipt notifying it of the rejection
      // At this point we assume all rejections can be verified by the sender, and therefore
      // we consume the cost. We can be more granular if necessary by deciding differently based on the
      // actual reason for the rejection
      case _: SubmissionOutcome.Reject => true
      // If the submission is discarded, nothing is sent back to the sender
      // In that case we do not consume anything
      case SubmissionOutcome.Discard => false
    }

    // Wasted traffic is defined as events that have been sequenced but will not be delivered to their
    // recipients. This method return a Some with the reason if the traffic was wasted, None otherwise
    def wastedTrafficReason: Option[String] = outcome match {
      // Only events that are delivered are not wasted
      case _: SubmissionOutcome.Deliver => None
      case _: SubmissionOutcome.DeliverReceipt => None
      case reject: SubmissionOutcome.Reject =>
        CantonBaseError.statusErrorCodes(reject.error).headOption
      case SubmissionOutcome.Discard => Some("discarded")
    }

    def updateTrafficReceipt(
        trafficReceipt: Option[TrafficReceipt]
    ): SubmissionRequestValidationResult =
      copy(outcome = outcome.updateTrafficReceipt(trafficReceipt))
  }
}
