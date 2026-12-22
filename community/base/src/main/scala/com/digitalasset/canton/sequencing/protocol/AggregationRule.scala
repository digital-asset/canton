// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.sequencing.protocol

import cats.Eq
import cats.data.EitherT
import cats.syntax.traverse.*
import com.digitalasset.canton.ProtoDeserializationError
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveInt}
import com.digitalasset.canton.crypto.{
  Fingerprint,
  HashBuilder,
  Signature,
  SignatureDelegation,
  SigningKeyUsage,
  SyncCryptoApi,
}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.logging.{HasLoggerName, NamedLoggingContext}
import com.digitalasset.canton.protocol.v30
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.topology.MediatorGroup.MediatorGroupIndex
import com.digitalasset.canton.topology.Member
import com.digitalasset.canton.topology.client.TopologySnapshot
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.ShowUtil.*
import com.digitalasset.canton.util.{ErrorUtil, MonadUtil}
import com.digitalasset.canton.validation.ProtoUnvalidated.syntax.*
import com.digitalasset.canton.validation.ProtoValidation
import com.digitalasset.canton.version.{
  HasProtocolVersionedWrapper,
  ProtoVersion,
  ProtocolVersion,
  ProtocolVersionValidation,
  ProtocolVersionedCompanionDbHelpers,
  RepresentativeProtocolVersion,
  VersionedProtoCodec,
  VersioningCompanion,
}
import com.digitalasset.nonempty.NonEmpty

import scala.collection.immutable.SortedMap
import scala.concurrent.ExecutionContext

/** Collecting the signatures by a sender for an inflight aggregation per envelop
  *
  * This is the "value" class in a key-value pair.
  *
  * @param sequencingTimestamp
  *   when the signatures were added to the aggregation
  * @param signatures
  *   the signatures of the sender, one for each envelope of the submission. Multiple signatures are
  *   possible but not expected.
  */
final case class AggregationBySender(
    sequencingTimestamp: CantonTimestamp,
    signatures: Seq[Seq[Signature]],
) extends PrettyPrintingFromCompanion {
  override def prettyCompanion: PrettyPrintingCompanion[AggregationBySender] = AggregationBySender
}
object AggregationBySender extends PrettyPrintingCompanion[AggregationBySender] {
  implicit val eqAggregationBySender: Eq[AggregationBySender] = Eq.fromUniversalEquals

  override protected val pretty: Pretty[AggregationBySender] = prettyOfClass(
    param("sequencing timestamp", _.sequencingTimestamp),
    param("signatures", _.signatures),
  )
}

/** Raw aggregation rule shipped on the wire
  *
  * We group recipients such that we can minimize the payload (as verdict payloads seemed to be ~
  * 2/3 made out of aggregation rules)
  *
  * This however means that we need to resolve the aggregation rules against the topology snapshot.
  * Now, which snapshot we use doesn't matter much:
  *   - If a member is added racily to a group, it will not be able to participate in the
  *     aggregation as it has not received the original request.
  *   - If a member is removed, then the member will not be able to submit their aggregation anyway.
  *
  * This means whatever happens racily, we check everything against the topology snapshot at the
  * time when we check if the aggregation is completed.
  *
  * What we don't do is to trigger a delivery of an aggregations based message on a topology change.
  * So only signed submissions can trigger the completion of an aggregation, not a topology
  * transaction.
  */
sealed trait AggregationRuleInput extends PrettyPrintingFromCompanion {

  def resolveToMembers(sender: Member, snapshot: TopologySnapshot)(implicit
      traceContext: TraceContext,
      executionContext: ExecutionContext,
  ): EitherT[FutureUnlessShutdown, String, NonEmpty[Set[Member]]]

  /** Append info on this aggregation rule to the hash builder deterministically
    *
    * @param sender
    *   the sender of the submission request. This is only used to compute the aggregation id for
    *   sender deduplication rules, where we skip adding the same UID again to the request
    *   aggregation rule (so we interpret an empty list of eligible senders as "the sender only".
    */
  def appendForAggregationId(builder: HashBuilder, sender: Member): Unit

  /** Will compute whether the aggregation is completed
    * @param aggregatedSignatures
    *   the signatures that have been aggregated for this aggregation rule so far. Note that these
    *   signatures might no longer be valid, so we need to check them against the snapshot as well
    *   if we have enough signatures to meet the threshold.
    * @param snapshot
    *   must be the snapshot of the latest aggregation added
    * @return
    *   returns an option which is set if the aggregation completed, containing the sequencing
    *   timestamp and the remaining valid signatures (as some might have been removed because they
    *   are no longer valid)
    */
  def computeDeliveredAt(
      aggregatedSignatures: SortedMap[Member, AggregationBySender],
      snapshot: SyncCryptoApi,
  )(implicit
      loggingContext: NamedLoggingContext,
      executionContext: ExecutionContext,
  ): FutureUnlessShutdown[Option[(CantonTimestamp, SortedMap[Member, AggregationBySender])]]

  def checkInvariant(
      aggregatedSenders: Map[Member, AggregationBySender],
      maxSequencingTimestamp: CantonTimestamp,
  ): Either[String, Unit] = {
    val envelopeCounts = aggregatedSenders.values.map(_.signatures.size).toSet
    for {
      _ <- Either.cond(
        envelopeCounts.sizeIs <= 1,
        (),
        show"aggregated senders have varying numbers of envelopes: $envelopeCounts",
      )
      lateSenders = aggregatedSenders.collect {
        case (sender, aggregationBySender)
            if aggregationBySender.sequencingTimestamp > maxSequencingTimestamp =>
          sender -> aggregationBySender.sequencingTimestamp
      }
      _ <- Either.cond(
        lateSenders.isEmpty,
        (),
        show"aggregated senders' sequencing timestamp is after the max sequencing time at $maxSequencingTimestamp: $aggregatedSenders",
      )
    } yield ()
  }

}

object AggregationRuleInput extends HasLoggerName {

  // Resolved doesn't have a magic number as it produces the same aggregation
  // id as before on pv34. Note that the magic numbers are not really necessary,
  // as the aggregation id is hashing the envelope.
  private val magicNumberMediatorGroup = 0x01
  private val magicNumberSequencerGroup = 0x02
  private val magicNumberSenderDedup = 0x03

  final case class MediatorGroup(index: NonNegativeInt) extends AggregationRuleInput {
    override def resolveToMembers(sender: Member, snapshot: TopologySnapshot)(implicit
        traceContext: TraceContext,
        executionContext: ExecutionContext,
    ): EitherT[FutureUnlessShutdown, String, NonEmpty[Set[Member]]] =
      EitherT(
        snapshot
          .mediatorGroup(index)
          .map(_.flatMap { group =>
            NonEmpty.from(group.active: Seq[Member])
          })
          .map(
            _.map(_.toSet)
              .toRight(s"Mediator group with index $index does not exist at ${snapshot.timestamp}")
          )
      )

    override def prettyCompanion: PrettyPrintingCompanion[MediatorGroup] = MediatorGroup

    def appendForAggregationId(builder: HashBuilder, sender: Member): Unit = {
      builder.addInt(magicNumberMediatorGroup)
      builder.addInt(index.value)
    }

    def computeDeliveredAt(
        aggregatedSignatures: SortedMap[Member, AggregationBySender],
        snapshot: SyncCryptoApi,
    )(implicit
        loggingContext: NamedLoggingContext,
        executionContext: ExecutionContext,
    ): FutureUnlessShutdown[Option[(CantonTimestamp, SortedMap[Member, AggregationBySender])]] =
      snapshot.ipsSnapshot.mediatorGroup(index)(loggingContext.traceContext).flatMap {
        case None => FutureUnlessShutdown.pure(None)
        case Some(group) =>
          validateSignaturesAtThresholdAndTimestamp(
            aggregatedSignatures = aggregatedSignatures,
            eligibleSenders = group.active,
            snapshot = snapshot,
            threshold = group.threshold,
          )
      }

  }

  object MediatorGroup extends PrettyPrintingCompanion[MediatorGroup] {
    override protected val pretty: Pretty[MediatorGroup] =
      prettyOfClass(
        param("index", _.index)
      )
  }

  /** Validates sender eligibility and cryptographic signatures for a set of aggregations.
    *
    * This method performs a multi-step validation to ensure that a batch of aggregations meets the
    * required threshold for delivery. It enforces the following rules:
    *   1. Senders must be present in the `eligibleSenders` list (e.g., not offboarded).
    *   1. Signatures must be cryptographically valid according to the provided `snapshot`.
    *   1. If any individual envelope within a sender's aggregation loses all of its valid
    *      signatures, that sender's entire aggregation is discarded.
    *
    * @note
    *   To avoid the performance overhead of deeply nested asynchronous traversals, this
    *   implementation uses a flatten-and-rebuild strategy: it flattens the signatures into a list
    *   of distinct (member, authorizing key, signature delegation) triples, runs one key usage
    *   check per triple in parallel (with limited parallelism), and synchronously reconstructs the
    *   nested aggregations using an O(1) Set lookup.
    *
    * @param aggregatedSignatures
    *   The raw map of senders to their respective aggregations.
    * @param eligibleSenders
    *   The list of members currently active/eligible in the topology.
    * @param snapshot
    *   The cryptographic snapshot used to verify signature key usage.
    * @param threshold
    *   The minimum number of valid sender aggregations required.
    * @return
    *   A Future containing the maximum sequencing timestamp and the pruned map of valid
    *   aggregations. Returns `None` if the final number of valid aggregations falls below the
    *   `threshold`.
    */
  private def validateSignaturesAtThresholdAndTimestamp(
      aggregatedSignatures: SortedMap[Member, AggregationBySender],
      eligibleSenders: Seq[Member],
      snapshot: SyncCryptoApi,
      threshold: PositiveInt,
  )(implicit
      loggingContext: NamedLoggingContext,
      executionContext: ExecutionContext,
  ): FutureUnlessShutdown[Option[(CantonTimestamp, SortedMap[Member, AggregationBySender])]] =
    // Immediately return if we don't have enough aggregations to meet the threshold.
    if (aggregatedSignatures.sizeIs < threshold.value) {
      FutureUnlessShutdown.pure(None)
    } else {
      ErrorUtil.requireState(
        aggregatedSignatures.values
          .maxByOption(_.sequencingTimestamp)
          .map(_.sequencingTimestamp)
          .contains(snapshot.ipsSnapshot.timestamp),
        s"Snapshot does not align with aggregations? ${snapshot.ipsSnapshot.timestamp} vs ${aggregatedSignatures.values
            .map(_.sequencingTimestamp)}",
      )

      val eligibleMembersSet = eligibleSenders.toSet
      val eligibleAggregations: List[(Member, AggregationBySender)] = aggregatedSignatures.view
        // Keep only senders that are still eligible (e.g., filter out offboarded mediators).
        .filter { case (member, _) => eligibleMembersSet.contains(member) }.toList

      // `verifyKeyUsage` does not depend on the signature bytes, so each distinct triple is checked once
      // even if many envelopes carry the same key.
      val keyUsagesToVerify: List[(Member, Fingerprint, Option[SignatureDelegation])] =
        eligibleAggregations.iterator
          .flatMap { case (member, agg) =>
            agg.signatures.flatten.map(signature =>
              (member, signature.authorizingLongTermKey, signature.signatureDelegation)
            )
          }
          .distinct
          .toList

      // The triples are not bounded by the topology: a member can send many different signature
      // delegations, and the number of envelopes in the payload is not capped here.
      // The parallelism is therefore limited.
      val validKeyUsagesF = MonadUtil
        .parTraverseFilterWithLimit(snapshot.pureCrypto.signatureVerificationParallelism)(
          keyUsagesToVerify
        ) { case keyUsage @ (member, authorizingLongTermKey, signatureDelegation) =>
          // filter out all keys that are no longer valid
          snapshot
            .verifyKeyUsage(
              member,
              authorizingLongTermKey,
              signatureDelegation,
              usage = SigningKeyUsage.ProtocolOnly,
            )(loggingContext.traceContext)
            .value
            .map {
              case Right(()) => Some(keyUsage)
              case Left(_) =>
                loggingContext.info(
                  s"Key $authorizingLongTermKey of member $member (signature delegation: $signatureDelegation) is no longer valid for aggregation at ${snapshot.ipsSnapshot.timestamp}; its signatures will not be carried forward"
                )
                None
            }
        }
        .map(_.toSet)

      validKeyUsagesF.map { validKeyUsages =>
        val validAggregations = eligibleAggregations.flatMap { case (member, agg) =>
          val allEnvelopesWithSignaturesO =
            agg.signatures.traverse { sigs =>
              val filtered = sigs.filter(sig =>
                validKeyUsages.contains(
                  (member, sig.authorizingLongTermKey, sig.signatureDelegation)
                )
              )
              Option.when(filtered.nonEmpty)(filtered)
            }

          // If any envelope loses all of its valid signatures, we cannot include this sender's aggregations anymore.
          // Normally, the same key is used for all envelopes, but this is not guaranteed.
          allEnvelopesWithSignaturesO.map(validEnvelopes =>
            member -> agg.copy(signatures = validEnvelopes)
          )
        }

        // Finally, return the result if we still have enough valid aggregations to meet the threshold,
        // together with the pruned signatures that should be included in the delivery.
        if (validAggregations.sizeIs >= threshold.value) {
          validAggregations
            .maxByOption(_._2.sequencingTimestamp)
            .map(_._2.sequencingTimestamp)
            .map((_, SortedMap.from(validAggregations)))
        } else {
          loggingContext.info(
            s"Not enough valid aggregations (had=${aggregatedSignatures.size}, valid=${validAggregations.size}, threshold=${threshold.value}, eligible=${eligibleAggregations.size}) to meet the threshold, cannot deliver yet"
          )
          None
        }
      }
    }

  case object SequencerGroup extends AggregationRuleInput {
    override def resolveToMembers(sender: Member, snapshot: TopologySnapshot)(implicit
        traceContext: TraceContext,
        executionContext: ExecutionContext,
    ): EitherT[FutureUnlessShutdown, String, NonEmpty[Set[Member]]] =
      EitherT(
        snapshot
          .sequencerGroup()
          .map(_.flatMap { group =>
            NonEmpty.from(group.active: Seq[Member])
          })
          .map(_.map(_.toSet).toRight(s"No sequencers at ${snapshot.timestamp}"))
      )
    override def prettyCompanion: PrettyPrintingCompanion[SequencerGroup.this.type] =
      SequencerGroupPrettyPrintingCompanion
    def appendForAggregationId(builder: HashBuilder, sender: Member): Unit =
      builder.addInt(magicNumberSequencerGroup)

    def computeDeliveredAt(
        aggregatedSignatures: SortedMap[Member, AggregationBySender],
        snapshot: SyncCryptoApi,
    )(implicit
        loggingContext: NamedLoggingContext,
        executionContext: ExecutionContext,
    ): FutureUnlessShutdown[Option[(CantonTimestamp, SortedMap[Member, AggregationBySender])]] =
      snapshot.ipsSnapshot.sequencerGroup()(loggingContext.traceContext).flatMap {
        case None => FutureUnlessShutdown.pure(None)
        case Some(group) =>
          validateSignaturesAtThresholdAndTimestamp(
            aggregatedSignatures = aggregatedSignatures,
            eligibleSenders = group.active,
            snapshot = snapshot,
            threshold = group.threshold,
          )
      }

  }

  private object SequencerGroupPrettyPrintingCompanion
      extends PrettyPrintingCompanion[SequencerGroup.type] {
    override protected val pretty: Pretty[SequencerGroup.type] =
      prettyOfObject[SequencerGroup.type]
  }
  case object SenderDedup extends AggregationRuleInput {
    override def resolveToMembers(sender: Member, snapshot: TopologySnapshot)(implicit
        traceContext: TraceContext,
        executionContext: ExecutionContext,
    ): EitherT[FutureUnlessShutdown, String, NonEmpty[Set[Member]]] =
      EitherT.rightT(NonEmpty.mk(Set, sender))

    override def prettyCompanion: PrettyPrintingCompanion[SenderDedup.this.type] =
      SenderDedupPrettyPrintingCompanion
    def appendForAggregationId(builder: HashBuilder, sender: Member): Unit = {
      builder.addInt(magicNumberSenderDedup)
      builder.addString(sender.toProtoPrimitive)
    }
    def computeDeliveredAt(
        aggregatedSignatures: SortedMap[Member, AggregationBySender],
        snapshot: SyncCryptoApi,
    )(implicit
        loggingContext: NamedLoggingContext,
        executionContext: ExecutionContext,
    ): FutureUnlessShutdown[Option[(CantonTimestamp, SortedMap[Member, AggregationBySender])]] =
      FutureUnlessShutdown.pure(aggregatedSignatures.headOption.map { case (member, aggregation) =>
        // we do not need to check the signatures here as we will perform this
        // computation immediately when receiving the event, so the signatures must be valid at this point.
        // Also, we only have one sender in this aggregation rule, so we can just take the head of the map
        (aggregation.sequencingTimestamp, SortedMap(member -> aggregation))
      })

    override def checkInvariant(
        aggregatedSenders: Map[Member, AggregationBySender],
        maxSequencingTimestamp: CantonTimestamp,
    ): Either[String, Unit] =
      for {
        _ <- super.checkInvariant(aggregatedSenders, maxSequencingTimestamp)
        _ <- Either.cond(
          aggregatedSenders.sizeIs <= 1,
          (),
          s"Multiple senders have been aggregated for a sender deduplication rule: ${aggregatedSenders.keySet}",
        )
      } yield ()

  }

  private object SenderDedupPrettyPrintingCompanion
      extends PrettyPrintingCompanion[SenderDedup.type] {
    override protected val pretty: Pretty[SenderDedup.type] =
      prettyOfObject[SenderDedup.type]
  }

}

/** Encodes the conditions on when an aggregatable submission request's envelopes are sequenced and
  * delivered.
  *
  * Aggregatable submissions are grouped by their [[SubmissionRequest.aggregationId]]. An
  * aggregatable submission's envelopes are delivered to their recipients when the number of
  * sequenced submission requests in its group reaches the threhsold. The threshold is computed from
  * the topology state at sequencing time of the last submission. The aggregatable submission
  * request that triggers the threshold defines the sequencing timestamp (and thus the sequencer
  * counters) for all delivered envelopes. The sender of an aggregatable submission request receives
  * a receipt of delivery immediately when its request was sequenced, not when its envelopes were
  * delivered. When the envelopes are actually delivered, no further delivery receipt is sent.
  *
  * So a threshold of 1 means that no aggregation takes place and the event is sequenced and
  * delivered immediately. In this case, one can completely omit the aggregation rule in the
  * submission request.
  *
  * This is used for sequencer and mediator group addressing as well as for deduplication of
  * requests that might be sent multiple times due to amplifications and retries.
  */
final case class AggregationRule(
    input: AggregationRuleInput
)(
    override val representativeProtocolVersion: RepresentativeProtocolVersion[AggregationRule.type]
) extends HasProtocolVersionedWrapper[AggregationRule]
    with PrettyPrintingFromCompanion {
  @transient override protected lazy val companionObj: AggregationRule.type = AggregationRule

  private[canton] def toProtoV30: v30.AggregationRule =
    input match {
      case AggregationRuleInput.MediatorGroup(index) =>
        v30.AggregationRule(
          eligibleMembers = Seq(MediatorGroupRecipient(index).toProtoPrimitive.toProtoUnvalidated),
          threshold = 0, // ignored
        )
      case AggregationRuleInput.SequencerGroup =>
        v30.AggregationRule(
          eligibleMembers = Seq(SequencersOfSynchronizer.toProtoPrimitive.toProtoUnvalidated),
          threshold = 0, // ignored
        )
      case AggregationRuleInput.SenderDedup =>
        v30.AggregationRule(
          eligibleMembers = Seq(),
          threshold = 0, // ignored
        )
    }

  override def prettyCompanion: PrettyPrintingCompanion[AggregationRule] = AggregationRule
}

object AggregationRule
    extends VersioningCompanion[AggregationRule]
    with ProtocolVersionedCompanionDbHelpers[AggregationRule]
    with PrettyPrintingCompanion[AggregationRule] {
  override protected val pretty: Pretty[AggregationRule] = prettyOfClass(
    param("input", _.input)
  )

  override val versioningTable: VersioningTable = VersioningTable(
    ProtoVersion(30) -> VersionedProtoCodec(ProtocolVersion.minimum)(v30.AggregationRule)(
      supportedProtoVersionPVV(_)(fromProtoV30),
      _.toProtoV30,
    )
  )

  def senderDedup(protocolVersion: ProtocolVersion): AggregationRule =
    AggregationRule(AggregationRuleInput.SenderDedup)(
      protocolVersionRepresentativeFor(protocolVersion)
    )

  def activeSequencers(
      protocolVersion: ProtocolVersion
  ): AggregationRule =
    AggregationRule(AggregationRuleInput.SequencerGroup)(
      protocolVersionRepresentativeFor(protocolVersion)
    )

  def activeMediators(
      groupIndex: MediatorGroupIndex,
      protocolVersion: ProtocolVersion,
  ): AggregationRule =
    AggregationRule(AggregationRuleInput.MediatorGroup(groupIndex))(
      protocolVersionRepresentativeFor(protocolVersion)
    )

  override def name: String = "AggregationRule"

  private[canton] def fromProtoV30(
      pvv: ProtocolVersionValidation,
      proto: v30.AggregationRule,
  ): ParsingResult[AggregationRule] = {
    val v30.AggregationRule(eligibleMembersP, _ignoredThresholdP) = proto

    def ruleFromRecipients(recipients: List[Recipient]): ParsingResult[AggregationRuleInput] =
      recipients match {
        case MediatorGroupRecipient(index) :: Nil =>
          Right(AggregationRuleInput.MediatorGroup(index))
        case SequencersOfSynchronizer :: Nil => Right(AggregationRuleInput.SequencerGroup)
        case Nil => Right(AggregationRuleInput.SenderDedup)
        case _ =>
          Left(
            ProtoDeserializationError.InvariantViolation(
              "eligible_members",
              s"Invalid aggregation rule with num recipients ${eligibleMembersP.size}",
            )
          )
      }

    for {
      recipients <- ProtoValidation.validateThen(
        eligibleMembersP,
        "eligible_members",
        pvv,
        ProtoValidation.MaxCollectionSize,
      )(
        Recipient.fromProtoPrimitive
      )
      rule <- ruleFromRecipients(recipients.toList)
      rpv <- protocolVersionRepresentativeFor(ProtoVersion(30))
    } yield AggregationRule(rule)(rpv)
  }

}
