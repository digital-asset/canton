// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.sequencing.protocol

import cats.syntax.either.*
import com.digitalasset.canton.config.CantonRequireTypes.{String68, String73}
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, NonNegativeLong, PositiveInt}
import com.digitalasset.canton.crypto.{AsymmetricEncrypted, Hash, Signature, SymmetricKey}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.protocol.messages.{GeneratorsMessages, ProtocolMessage}
import com.digitalasset.canton.sequencing.channel.{
  ConnectToSequencerChannelRequest,
  ConnectToSequencerChannelResponse,
}
import com.digitalasset.canton.sequencing.protocol.channel.{
  SequencerChannelConnectedToAllEndpoints,
  SequencerChannelId,
  SequencerChannelMetadata,
  SequencerChannelSessionKey,
  SequencerChannelSessionKeyAck,
  SequencerChannelSessionKeyContent,
}
import com.digitalasset.canton.sequencing.traffic.TrafficReceipt
import com.digitalasset.canton.serialization.{
  BytestringWithCryptographicEvidence,
  HasCryptographicEvidence,
}
import com.digitalasset.canton.topology.MediatorGroup.MediatorGroupIndex
import com.digitalasset.canton.topology.{GeneratorsTopology, Member, PhysicalSynchronizerId}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.version.{ProtocolVersion, ProtocolVersionValidation}
import com.digitalasset.canton.{Generators, LfLedgerString}
import com.digitalasset.nonempty.NonEmptyUtil
import com.google.protobuf.ByteString
import magnolify.scalacheck.auto.*
import org.scalacheck.{Arbitrary, Gen}

final class GeneratorsProtocol(
    protocolVersion: ProtocolVersion,
    generatorsMessages: GeneratorsMessages,
    generatorsTopology: GeneratorsTopology,
) {
  import com.digitalasset.canton.Generators.*
  import com.digitalasset.canton.config.GeneratorsConfig.*
  import com.digitalasset.canton.crypto.GeneratorsCrypto.*
  import com.digitalasset.canton.data.GeneratorsDataTime.*
  import generatorsTopology.*
  import generatorsMessages.*

  implicit val mediatorGroupRecipientArb: Arbitrary[MediatorGroupRecipient] = Arbitrary(
    Arbitrary.arbitrary[NonNegativeInt].map(MediatorGroupRecipient(_))
  )

  implicit val messageIdArb: Arbitrary[MessageId] = Arbitrary(
    Generators.lengthLimitedStringGen(String73).map(s => MessageId.tryCreate(s.str))
  )

  // If this pattern match is not exhaustive anymore, update the generator below
  {
    ((_: Recipient) match {
      case _: MemberRecipient => ()
      case SequencersOfSynchronizer => ()
      case _: MediatorGroupRecipient => ()
      case AllMembersOfSynchronizer => ()
    }).discard
  }

  implicit val recipientsArb: Arbitrary[Recipients] = {
    // Manually defined with Gen.oneOf to avoid Magnolia macro diamond-inheritance flakiness
    // resulting in compilation error:
    // ```
    //  GeneratorsProtocol.scala:50:60: magnolia: child trait MemberRecipientOrBroadcast of trait Recipient is neither final nor a case class
    //  [error]     val protocolVersionDependentRecipientArb = genArbitrary[Recipient]
    // ```
    val protocolVersionDependentRecipientArb: Arbitrary[Recipient] = Arbitrary(
      Gen.oneOf(
        Arbitrary.arbitrary[Member].map(MemberRecipient.apply),
        Gen.const(SequencersOfSynchronizer),
        Arbitrary.arbitrary[MediatorGroupRecipient], // Uses the implicit defined above!
        Gen.const(AllMembersOfSynchronizer),
      )
    )

    Arbitrary(for {
      depths <- nonEmptyListGen(Arbitrary(Gen.choose(0, 3)))
      trees <- Gen.sequence[List[RecipientsTree], RecipientsTree](
        depths.forgetNE.map(recipientsTreeGen(protocolVersionDependentRecipientArb)(_))
      )
    } yield Recipients(NonEmptyUtil.fromUnsafe(trees)))

  }

  implicit val acknowledgeRequestArb: Arbitrary[AcknowledgeRequest] = Arbitrary(for {
    ts <- Arbitrary.arbitrary[CantonTimestamp]
    member <- Arbitrary.arbitrary[Member]
  } yield AcknowledgeRequest(member, ts, protocolVersion))

  implicit val aggregationRuleArb: Arbitrary[AggregationRule] =
    Arbitrary(
      for {
        index <- Gen.choose(-2, 3)
      } yield {
        if (index == -2) AggregationRule.senderDedup(protocolVersion)
        else if (index == -1) AggregationRule.activeSequencers(protocolVersion)
        else AggregationRule.activeMediators(MediatorGroupIndex.tryCreate(index), protocolVersion)
      }
    )

  implicit val closedUncompressedEnvelopeArb: Arbitrary[ClosedUncompressedEnvelope] = Arbitrary(
    for {
      bytes <- Arbitrary.arbitrary[ByteString]
      signatures <- boundedListGen[Signature]
      recipients <- recipientsArb.arbitrary
      decompressedSize <-
        if (protocolVersion >= ProtocolVersion.declaredViewDecompressedSize)
          Arbitrary.arbitrary[NonNegativeInt]
        else Gen.const(NonNegativeInt.zero)
    } yield ClosedUncompressedEnvelope
      .create(
        bytes,
        recipients,
        signatures,
        decompressedSize,
        ProtocolVersionValidation.PV(protocolVersion),
      )
      .valueOr(err => throw new IllegalStateException(err))
  )

  val closedCompressedEnvelopeArb: Arbitrary[ClosedCompressedEnvelope] = Arbitrary(
    closedUncompressedEnvelopeArb.arbitrary.map(_.toClosedCompressedEnvelope)
  )

  val openEnvelopeArb: Arbitrary[OpenEnvelope[ProtocolMessage]] = Arbitrary(
    for {
      protocolMessage <- protocolMessageArb.arbitrary
      recipients <- recipientsArb.arbitrary
    } yield OpenEnvelope(protocolMessage, recipients)(protocolVersion)
  )

  val envelopeV30Arb: Arbitrary[Envelope[?]] = Arbitrary(
    Gen.oneOf[Envelope[?]](
      closedUncompressedEnvelopeArb.arbitrary,
      openEnvelopeArb.arbitrary,
    )
  )

  implicit val batchArb: Arbitrary[Batch[Envelope[?]]] =
    Arbitrary(for {
      envelopes <- Generators.nonEmptyListGen[ClosedCompressedEnvelope](
        closedCompressedEnvelopeArb
      )
    } yield Batch(envelopes, protocolVersion))

  implicit val submissionCostArb: Arbitrary[SequencingSubmissionCost] =
    Arbitrary(
      for {
        cost <- Arbitrary.arbitrary[NonNegativeLong]
      } yield SequencingSubmissionCost(cost)(
        SequencingSubmissionCost.protocolVersionRepresentativeFor(protocolVersion)
      )
    )

  implicit val submissionRequestArb: Arbitrary[SubmissionRequest] =
    Arbitrary(
      for {
        sender <- Arbitrary.arbitrary[Member]
        messageId <- Arbitrary.arbitrary[MessageId]
        maxSequencingTime <- Arbitrary.arbitrary[CantonTimestamp]
        aggregationRule <- Gen.option(Arbitrary.arbitrary[AggregationRule])
        submissionCost <- Gen.option(Arbitrary.arbitrary[SequencingSubmissionCost])
        closedCompressedEnvelopes <- Generators.nonEmptyListGen[ClosedCompressedEnvelope](
          closedCompressedEnvelopeArb
        )
        batch = Batch(closedCompressedEnvelopes, protocolVersion)
      } yield SubmissionRequest.tryCreate(
        sender,
        messageId,
        batch,
        maxSequencingTime,
        aggregationRule,
        submissionCost,
        protocolVersion,
      )
    )

  implicit val subscriptionRequestV2Arb: Arbitrary[SubscriptionRequest] = Arbitrary(
    for {
      member <- Arbitrary.arbitrary[Member]
      timestamp <- Arbitrary.arbitrary[Option[CantonTimestamp]]
    } yield SubscriptionRequest.apply(member, timestamp, protocolVersion)
  )

  implicit val sequencerChannelId: Arbitrary[SequencerChannelId] = Arbitrary(
    Arbitrary
      .arbitrary[LfLedgerString]
      .filter(_.nonEmpty)
      .map(String68.tryCreate(_))
      .map(SequencerChannelId.tryCreate)
  )

  implicit val sequencerChannelMetadataArb: Arbitrary[SequencerChannelMetadata] =
    Arbitrary(
      for {
        channelId <- Arbitrary.arbitrary[SequencerChannelId]
        initiatingMember <- Arbitrary.arbitrary[Member]
        receivingMember <- Arbitrary.arbitrary[Member]
      } yield SequencerChannelMetadata.apply(
        channelId,
        initiatingMember,
        receivingMember,
        protocolVersion,
      )
    )

  implicit val sequencerChannelConnectedToAllEndpointsArb
      : Arbitrary[SequencerChannelConnectedToAllEndpoints] =
    Arbitrary(
      Arbitrary
        .arbitrary[PositiveInt]
        .map(size => SequencerChannelConnectedToAllEndpoints(size.toNonNegative, protocolVersion))
    )

  implicit val sequencerChannelSessionKeyArb: Arbitrary[SequencerChannelSessionKey] =
    Arbitrary(for {
      encrypted <- Arbitrary.arbitrary[AsymmetricEncrypted[SequencerChannelSessionKeyContent]]
      signature <- Arbitrary.arbitrary[Signature]
    } yield SequencerChannelSessionKey.apply(encrypted, signature, protocolVersion))

  implicit val sequencerChannelSessionKeyContentArb: Arbitrary[SequencerChannelSessionKeyContent] =
    Arbitrary(for {
      sessionKey <- Arbitrary.arbitrary[SymmetricKey]
      contextHash <- Arbitrary.arbitrary[Hash]
    } yield SequencerChannelSessionKeyContent.apply(sessionKey, contextHash, protocolVersion))

  implicit val sequencerChannelSessionKeyAckArb: Arbitrary[SequencerChannelSessionKeyAck] =
    Arbitrary(SequencerChannelSessionKeyAck.apply(protocolVersion))

  implicit val connectToSequencerChannelRequestArb: Arbitrary[ConnectToSequencerChannelRequest] =
    Arbitrary(
      for {
        request <- Gen.oneOf(
          byteStringArb.arbitrary.map(
            ConnectToSequencerChannelRequest.Payload(_): ConnectToSequencerChannelRequest.Request
          ),
          sequencerChannelMetadataArb.arbitrary.map(ConnectToSequencerChannelRequest.Metadata.apply),
        )
      } yield ConnectToSequencerChannelRequest.apply(
        request,
        TraceContext.empty,
        protocolVersion,
      )
    )

  implicit val connectToSequencerChannelResponseArb: Arbitrary[ConnectToSequencerChannelResponse] =
    Arbitrary(
      for {
        response <- Gen.oneOf(
          byteStringArb.arbitrary.map(
            ConnectToSequencerChannelResponse.Payload(_): ConnectToSequencerChannelResponse.Response
          ),
          sequencerChannelConnectedToAllEndpointsArb.arbitrary.map(
            ConnectToSequencerChannelResponse.Connected(
              _
            ): ConnectToSequencerChannelResponse.Response
          ),
        )
      } yield ConnectToSequencerChannelResponse.apply(
        response,
        TraceContext.empty,
        protocolVersion,
      )
    )

  private val sequencerDeliverErrorCodeArb: Arbitrary[SequencerDeliverErrorCode] = genArbitrary

  private implicit val sequencerDeliverErrorArb: Arbitrary[SequencerDeliverError] =
    Arbitrary(
      for {
        code <- sequencerDeliverErrorCodeArb.arbitrary
        message <- Arbitrary.arbitrary[String]
      } yield code.apply(message)
    )

  private implicit val deliverErrorArb: Arbitrary[DeliverError] = Arbitrary(
    for {
      pts <- Arbitrary.arbitrary[Option[CantonTimestamp]]
      ts <- Arbitrary.arbitrary[CantonTimestamp]
      synchronizerId <- Arbitrary.arbitrary[PhysicalSynchronizerId]
      messageId <- Arbitrary.arbitrary[MessageId]
      error <- sequencerDeliverErrorArb.arbitrary
    } yield DeliverError.create(
      previousTimestamp = pts,
      timestamp = ts,
      synchronizerId = synchronizerId,
      messageId,
      error,
      Option.empty[TrafficReceipt],
      protocolVersion,
    )
  )

  private implicit val deliverArbitrary: Arbitrary[Deliver[Batch[Envelope[?]]]] = Arbitrary(
    for {
      synchronizerId <- Arbitrary.arbitrary[PhysicalSynchronizerId]
      batch <- batchArb.arbitrary
      deliver <- Arbitrary(deliverGen(synchronizerId, batch)).arbitrary
    } yield deliver
  )

  implicit val sequencedEventArb: Arbitrary[DecompressedSequencedEvent[Envelope[?]]] =
    Arbitrary(Gen.oneOf(deliverErrorArb.arbitrary, deliverArbitrary.arbitrary))

  implicit val sequencedEventGenBatchArb: Arbitrary[SequencedEvent[GenBatch[?]]] =
    Arbitrary(sequencedEventArb.arbitrary.map(identity[SequencedEvent[GenBatch[?]]]))

  implicit val signedContent: Arbitrary[SignedContent[HasCryptographicEvidence]] = Arbitrary(
    for {
      signature <- Arbitrary.arbitrary[Signature]
      ts <- Gen.option(Arbitrary.arbitrary[CantonTimestamp])
      content <- signedProtocolMessageContentArb.arbitrary
      byteStringWithCryptographicEvidence = BytestringWithCryptographicEvidence(
        content.getCryptographicEvidence
      )
    } yield {
      // When we deserialize SignedContent we don't get the original Content, but instead we get a byteStringWithCryptographicEvidence
      // This is why I pass directly a byteStringWithCryptographicEvidence instead of any Content With HasCryptographicEvidence.
      SignedContent.create(
        content = byteStringWithCryptographicEvidence,
        signature = signature,
        timestampOfSigningKey = ts,
        representativeProtocolVersion =
          SignedContent.protocolVersionRepresentativeFor(protocolVersion),
      )
    }
  )

  implicit val aggregatedSignedContent
      : Arbitrary[AggregatedSignedContent[HasCryptographicEvidence]] =
    Arbitrary(
      for {
        signedContent <- signedContent.arbitrary
        signatures <- Generators.nonEmptyListGen[Signature]
      } yield AggregatedSignedContent(signedContent.content, signatures, protocolVersion)
    )

  private def recipientsTreeGen(
      recipientArb: Arbitrary[Recipient]
  )(depth: Int): Gen[RecipientsTree] = {
    val maxBreadth = 3 // lowered from 5 to cap generation time per #26662
    val recipientGroupGen = nonEmptySetGen(recipientArb)

    if (depth == 0) {
      recipientGroupGen.map(RecipientsTree(_, Nil))
    } else {
      for {
        children <- Gen.listOfN(maxBreadth, recipientsTreeGen(recipientArb)(depth - 1))
        recipientGroup <- recipientGroupGen
      } yield RecipientsTree(recipientGroup, children)
    }
  }
  def deliverGen[Env <: Envelope[?]](
      synchronizerId: PhysicalSynchronizerId,
      batch: Batch[Env],
  ): Gen[Deliver[Batch[Env]]] = for {
    previousTimestamp <- Arbitrary.arbitrary[Option[CantonTimestamp]]
    timestamp <- Arbitrary.arbitrary[CantonTimestamp]
    messageIdO <- Gen.option(Arbitrary.arbitrary[MessageId])
    trafficReceipt <- Gen.option(Arbitrary.arbitrary[TrafficReceipt])
  } yield Deliver.create(
    previousTimestamp,
    timestamp,
    synchronizerId,
    messageIdO,
    batch,
    trafficReceipt,
    protocolVersion,
  )
}
