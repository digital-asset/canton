// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.protocol.messages

import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.crypto.{
  AsymmetricEncrypted,
  Encrypted,
  SecureRandomness,
  Signature,
  SymmetricKeyScheme,
}
import com.digitalasset.canton.data.{
  AssignmentViewTree,
  CantonTimestamp,
  CantonTimestampSecond,
  FullInformeeTree,
  GeneratorsData,
  GeneratorsTrafficData,
  UnassignmentViewTree,
  ViewPosition,
  ViewType,
}
import com.digitalasset.canton.protocol.{
  AcsCommitmentLimits,
  GeneratorsProtocol,
  RequestId,
  RootHash,
  ViewHash,
}
import com.digitalasset.canton.time.PositiveSeconds
import com.digitalasset.canton.topology.transaction.{
  GeneratorsTransaction,
  SignedTopologyTransaction,
  TopologyChangeOp,
  TopologyMapping,
}
import com.digitalasset.canton.topology.{
  GeneratorsTopology,
  Member,
  ParticipantId,
  PhysicalSynchronizerId,
}
import com.digitalasset.canton.version.{ProtocolVersion, ProtocolVersionValidation}
import com.digitalasset.canton.{Generators, GeneratorsLf, LfPartyId}
import com.digitalasset.nonempty.NonEmptyUtil
import magnolify.scalacheck.auto.*
import org.scalacheck.{Arbitrary, Gen}
import org.scalatest.EitherValues.*

final class GeneratorsMessages(
    protocolVersion: ProtocolVersion,
    generatorsData: GeneratorsData,
    generatorsLf: GeneratorsLf,
    generatorsProtocol: GeneratorsProtocol,
    generatorsLocalVerdict: GeneratorsLocalVerdict,
    generatorsVerdict: GeneratorsVerdict,
    generatorsTopology: GeneratorsTopology,
    generatorTransactions: GeneratorsTransaction,
    generatorsTrafficData: GeneratorsTrafficData,
) {

  import com.digitalasset.canton.config.GeneratorsConfig.*
  import com.digitalasset.canton.Generators.*
  import generatorsLf.*
  import com.digitalasset.canton.crypto.GeneratorsCrypto.*
  import com.digitalasset.canton.data.GeneratorsDataTime.*
  import generatorsTopology.*
  import generatorsData.*
  import generatorsLocalVerdict.*
  import generatorsProtocol.*
  import generatorsVerdict.*
  import generatorTransactions.*

  implicit val legacyAcsCommitmentArb: Arbitrary[LegacyAcsCommitment] = Arbitrary(
    for {
      synchronizerId <- Arbitrary.arbitrary[PhysicalSynchronizerId]
      sender <- Arbitrary.arbitrary[ParticipantId]
      counterParticipant <- Arbitrary.arbitrary[ParticipantId]

      periodFrom <- Arbitrary.arbitrary[CantonTimestampSecond]
      periodDuration <- Gen.choose(1, 86400L).map(PositiveSeconds.tryOfSeconds)
      period = LegacyCommitmentPeriod(periodFrom, periodDuration)

      commitment <- byteStringArb.arbitrary
    } yield LegacyAcsCommitment.create(
      synchronizerId,
      sender,
      counterParticipant,
      period,
      commitment,
      protocolVersion,
    )
  )

  implicit val acsCommitmentArb: Arbitrary[AcsCommitment] = Arbitrary(
    for {
      synchronizerId <- Arbitrary.arbitrary[PhysicalSynchronizerId]
      sender <- Arbitrary.arbitrary[ParticipantId]
      counterparticipant <- Arbitrary.arbitrary[ParticipantId]

      periodFrom <- Arbitrary.arbitrary[CantonTimestamp]
      periodDuration <- Gen.choose(1, 86400L).map(PositiveSeconds.tryOfSeconds)
      periodTo = periodFrom.add(periodDuration.duration)
      period = CommitmentPeriod.tryCreate(periodFrom, periodTo)

      rawDigest <- byteStringArb.arbitrary
    } yield AcsCommitment
      .create(
        synchronizerId,
        sender.toLf,
        counterparticipant.toLf,
        period,
        Digest.hashDigest(rawDigest).getCryptographicEvidence,
        protocolVersion,
      )
      .value
  )

  implicit val digestForCounterparticipantArb: Arbitrary[DigestForCounterparticipant] = Arbitrary(
    for {
      digest <- byteStringArb.arbitrary
      counterparticipant <- Arbitrary.arbitrary[ParticipantId]
    } yield DigestForCounterparticipant
      .create(
        ProtocolVersionValidation(protocolVersion),
        Digest.hashDigest(digest).getCryptographicEvidence,
        counterparticipant.toLf,
      )
      .value
  )

  implicit val acsCommitmentSummaryArb: Arbitrary[AcsCommitmentSummary] =
    Arbitrary(
      for {
        synchronizerId <- Arbitrary.arbitrary[PhysicalSynchronizerId]
        counterparticipants <- Gen.nonEmptyListOf(Arbitrary.arbitrary[ParticipantId])
        commitmentTick <- Arbitrary.arbitrary[CantonTimestamp]
        unsentDigests <- Gen.nonEmptyListOf(Arbitrary.arbitrary[DigestForCounterparticipant])
        batchIndex <- Arbitrary.arbitrary[NonNegativeInt]
        lastBatch <- Arbitrary.arbitrary[Boolean]
      } yield AcsCommitmentSummary
        .create(
          synchronizerId,
          commitmentTick,
          counterparticipants.map(_.toLf),
          unsentDigests,
          batchIndex,
          lastBatch,
          protocolVersion,
          AcsCommitmentLimits.default,
        )
        .value
    )

  implicit val acsCommitmentSummaryProtocolMessageArb
      : Arbitrary[AcsCommitmentSummaryProtocolMessage] =
    Arbitrary(
      for {
        acsCommitmentSummary <- Arbitrary.arbitrary[AcsCommitmentSummary]
        signature <- Arbitrary.arbitrary[Signature]
      } yield AcsCommitmentSummaryProtocolMessage
        .create(
          acsCommitmentSummary,
          signature,
          AcsCommitmentLimits.default.maxCommitmentSummarySizeBytes,
          protocolVersion,
        )
        .value
    )

  implicit val legacyAcsCommitmentProtocolMessageArb
      : Arbitrary[LegacyAcsCommitmentProtocolMessage] = Arbitrary(
    for {
      acsCommitment <- Arbitrary.arbitrary[LegacyAcsCommitment]
      signatures <- nonEmptyListGen(implicitly[Arbitrary[Signature]])
    } yield LegacyAcsCommitmentProtocolMessage(acsCommitment, signatures, protocolVersion)
  )

  implicit val acsCommitmentProtocolMessageArb: Arbitrary[AcsCommitmentProtocolMessage] = Arbitrary(
    for {
      acsCommitment <- Arbitrary.arbitrary[AcsCommitment]
      signature <- Arbitrary.arbitrary[Signature]
    } yield AcsCommitmentProtocolMessage
      .create(
        acsCommitment,
        signature,
        AcsCommitmentLimits.default.maxCommitmentSizeBytes,
        protocolVersion,
      )
      .value
  )

  implicit val confirmationResultMessageArb: Arbitrary[ConfirmationResultMessage] = Arbitrary(
    for {
      psid <- Arbitrary.arbitrary[PhysicalSynchronizerId]
      viewType <- Arbitrary.arbitrary[ViewType]
      requestId <- Arbitrary.arbitrary[RequestId]
      rootHash <- Arbitrary.arbitrary[RootHash]
      verdict <- verdictArb.arbitrary
    } yield ConfirmationResultMessage.create(
      psid,
      viewType,
      requestId,
      rootHash,
      verdict,
      protocolVersion,
    )
  )

  implicit val confirmationResponseArb: Arbitrary[ConfirmationResponse] = Arbitrary(
    for {
      localVerdict <- localVerdictArb.arbitrary
      confirmingParties <-
        if (localVerdict.isMalformed) Gen.const(Set.empty[LfPartyId])
        else nonEmptySet(implicitly[Arbitrary[LfPartyId]]).arbitrary.map(_.forgetNE)
      viewPositionO <- localVerdict match {
        case _: LocalApprove | _: LocalReject | _: LocalAbstain =>
          Gen.some(Arbitrary.arbitrary[ViewPosition])
        case _ => Gen.option(Arbitrary.arbitrary[ViewPosition])
      }
    } yield ConfirmationResponse.tryCreate(
      viewPositionO,
      localVerdict,
      confirmingParties,
    )
  )

  implicit val confirmationResponsesArb: Arbitrary[ConfirmationResponses] = Arbitrary(
    for {
      requestId <- Arbitrary.arbitrary[RequestId]
      rootHash <- Arbitrary.arbitrary[RootHash]
      synchronizerId <- Arbitrary.arbitrary[PhysicalSynchronizerId]
      sender <- Arbitrary.arbitrary[ParticipantId]
      responsesNE <- nonEmptyListGen[ConfirmationResponse]
      confirmationResponses = ConfirmationResponses.tryCreate(
        requestId,
        rootHash,
        synchronizerId,
        sender,
        responsesNE,
        protocolVersion,
      )
    } yield confirmationResponses
  )

  implicit val signedProtocolMessageContentArb: Arbitrary[SignedProtocolMessageContent] = {
    val arb = arbitraryForAllSubclasses(classOf[SignedProtocolMessageContent])(
      GeneratorForClass(Arbitrary.arbitrary[LegacyAcsCommitment], classOf[LegacyAcsCommitment]),
      GeneratorForClass(Arbitrary.arbitrary[ConfirmationResponses], classOf[ConfirmationResponses]),
      GeneratorForClass(
        generatorsTrafficData.setTrafficPurchasedArb.arbitrary,
        classOf[SetTrafficPurchasedMessage],
      ),
      GeneratorForClass(
        Arbitrary.arbitrary[ConfirmationResultMessage],
        classOf[ConfirmationResultMessage],
      ),
    )
    // Filter out LegacyAcsCommitments for protocol versions where they are no longer supported.
    val filtered = arb.arbitrary.filter {
      case _: LegacyAcsCommitment => protocolVersion < ProtocolVersion.v38
      case _ => true
    }
    Arbitrary(filtered)
  }

  implicit val typedSignedProtocolMessageContent
      : Arbitrary[TypedSignedProtocolMessageContent[SignedProtocolMessageContent]] = Arbitrary(for {
    content <- Arbitrary.arbitrary[SignedProtocolMessageContent]
  } yield TypedSignedProtocolMessageContent(content, protocolVersion))

  implicit val signedProtocolMessageArb
      : Arbitrary[SignedProtocolMessage[SignedProtocolMessageContent]] = Arbitrary(
    for {
      typedMessage <- Arbitrary
        .arbitrary[TypedSignedProtocolMessageContent[SignedProtocolMessageContent]]

      signatures <- nonEmptyListGen(implicitly[Arbitrary[Signature]])
    } yield SignedProtocolMessage(typedMessage, signatures, protocolVersion)
  )

  implicit val serializedRootHashMessagePayloadArb: Arbitrary[SerializedRootHashMessagePayload] =
    Arbitrary(
      for {
        bytes <- byteStringArb.arbitrary
      } yield SerializedRootHashMessagePayload(bytes)
    )

  implicit val rootHashMessagePayloadArb: Arbitrary[RootHashMessagePayload] = Arbitrary(
    // Gen.oneOf(
    Arbitrary.arbitrary[SerializedRootHashMessagePayload]
    // TODO(#17020): Disabled EmptyRootHashMessagePayload for now - figure out how to properly compare objects
    //  e.g using: EmptyRootHashMessagePayload.emptyRootHashMessagePayloadCast
    //  , Gen.const[RootHashMessagePayload](EmptyRootHashMessagePayload)
    // )
  )

  val informeeMessageArb: Arbitrary[InformeeMessage] = Arbitrary(
    for {
      fullInformeeTree <- Arbitrary.arbitrary[FullInformeeTree]
      submittingParticipantSignature <- Arbitrary.arbitrary[Signature]
    } yield InformeeMessage(fullInformeeTree, submittingParticipantSignature, protocolVersion)
  )

  implicit val asymmetricEncryptedWithSecureRandomnessArb
      : Arbitrary[AsymmetricEncrypted[SecureRandomness]] = Arbitrary(
    for {
      encrypted <- byteStringArb.arbitrary
      encryptionAlgorithmSpec <- encryptionAlgorithmSpecArb.arbitrary
      fingerprint <- generatorsTopology.fingerprintArb.arbitrary
    } yield AsymmetricEncrypted(encrypted, encryptionAlgorithmSpec, fingerprint)
  )

  val encryptedViewMessageArb: Arbitrary[EncryptedViewMessage[ViewType]] = Arbitrary(
    for {
      viewType <- viewTypeArb.arbitrary
      signatureO <- Gen.option(Arbitrary.arbitrary[Signature])
      size <- Gen.choose(1, 10)
      viewHashes <- Gen.listOfN(size, Arbitrary.arbitrary[ViewHash])
      encryptedViews <- byteStringArb.arbitrary

      sessionKey <- Generators.nonEmptyListGen[AsymmetricEncrypted[SecureRandomness]]
      synchronizerId <- Arbitrary.arbitrary[PhysicalSynchronizerId]
      viewEncryptionScheme <- genArbitrary[SymmetricKeyScheme].arbitrary
    } yield EncryptedViewMessage.apply(
      encryptedViews = EncryptedMultipleViews(viewType, Encrypted.fromByteString(encryptedViews)),
      viewHashes = NonEmptyUtil.fromUnsafe(viewHashes),
      viewEncryptionKeyRandomness = sessionKey,
      synchronizerId = synchronizerId,
      viewEncryptionScheme = viewEncryptionScheme,
      submittingParticipantSignature = signatureO,
      protocolVersion = protocolVersion,
      // The declared decompressed size is not serialized with the message:
      // closedUncompressedEnvelopeArb generates the declared sizes of a batch, and
      // EnvelopeOperationsTest checks that opening an envelope passes its declared size
      // to the message
      declaredDecompressedSize = NonNegativeInt.zero,
    )
  )

  val assignmentMediatorMessageArb: Arbitrary[AssignmentMediatorMessage] = Arbitrary(
    for {
      tree <- Arbitrary.arbitrary[AssignmentViewTree]
      submittingParticipantSignature <- Arbitrary.arbitrary[Signature]
      targetPsid = tree.commonData.tryUnwrap.targetSynchronizerId.unwrap.parseAsPhysical().value
    } yield AssignmentMediatorMessage
      .create(tree, submittingParticipantSignature, targetPsid)(
        AssignmentMediatorMessage.protocolVersionRepresentativeFor(protocolVersion)
      )
      .value
  )

  val unassignmentMediatorMessageArb: Arbitrary[UnassignmentMediatorMessage] = Arbitrary(
    for {
      tree <- Arbitrary.arbitrary[UnassignmentViewTree]
      submittingParticipantSignature <- Arbitrary.arbitrary[Signature]
      rpv = UnassignmentMediatorMessage.protocolVersionRepresentativeFor(protocolVersion)
    } yield UnassignmentMediatorMessage(tree, submittingParticipantSignature)(rpv)
  )

  implicit val rootHashMessageArb: Arbitrary[RootHashMessage[RootHashMessagePayload]] =
    Arbitrary(
      for {
        rootHash <- Arbitrary.arbitrary[RootHash]
        psid <- Arbitrary.arbitrary[PhysicalSynchronizerId]
        viewType <- viewTypeArb.arbitrary
        submissionTopologyTime <- Arbitrary.arbitrary[CantonTimestamp]
        payload <- Arbitrary.arbitrary[RootHashMessagePayload]
      } yield RootHashMessage.apply(
        rootHash,
        psid,
        viewType,
        submissionTopologyTime,
        payload,
        protocolVersion,
      )
    )

  implicit val topologyTransactionsBroadcast: Arbitrary[TopologyTransactionsBroadcast] = Arbitrary(
    for {
      psid <- Arbitrary.arbitrary[PhysicalSynchronizerId]
      transactions <- boundedListGen[SignedTopologyTransaction[TopologyChangeOp, TopologyMapping]]
    } yield TopologyTransactionsBroadcast(psid, transactions, protocolVersion)
  )

  implicit val lsuSequencingTestMessageContentArb: Arbitrary[LsuSequencingTestMessageContent] =
    Arbitrary(
      for {
        psid <- Arbitrary.arbitrary[PhysicalSynchronizerId]
        sender <- Arbitrary.arbitrary[Member]
      } yield LsuSequencingTestMessageContent.create(psid, sender, protocolVersion)
    )

  implicit val lsuSequencingTestMessageArb: Arbitrary[LsuSequencingTestMessage] = Arbitrary(
    for {
      content <- Arbitrary.arbitrary[LsuSequencingTestMessageContent]
      signature <- Arbitrary.arbitrary[Signature]
    } yield LsuSequencingTestMessage(content, signature, protocolVersion)
  )

  implicit val unsignedProtocolMessageArb: Arbitrary[UnsignedProtocolMessage] =
    arbitraryForAllSubclasses(classOf[UnsignedProtocolMessage])(
      GeneratorForClass(
        rootHashMessageArb.arbitrary,
        classOf[RootHashMessage[RootHashMessagePayload]],
      ),
      GeneratorForClass(informeeMessageArb.arbitrary, classOf[InformeeMessage]),
      GeneratorForClass(
        encryptedViewMessageArb.arbitrary,
        classOf[EncryptedViewMessage[ViewType]],
      ),
      GeneratorForClass(assignmentMediatorMessageArb.arbitrary, classOf[AssignmentMediatorMessage]),
      GeneratorForClass(
        unassignmentMediatorMessageArb.arbitrary,
        classOf[UnassignmentMediatorMessage],
      ),
      GeneratorForClass(
        topologyTransactionsBroadcast.arbitrary,
        classOf[TopologyTransactionsBroadcast],
      ),
      GeneratorForClass(
        lsuSequencingTestMessageArb.arbitrary,
        classOf[LsuSequencingTestMessage],
      ),
      GeneratorForClass(
        // Serializing an ACS commitment using protocol version v30 is not supported.
        // In that case, do not generate anything.
        Gen.fail,
        classOf[LegacyAcsCommitmentProtocolMessage],
      ),
      GeneratorForClass(
        acsCommitmentProtocolMessageArb.arbitrary,
        classOf[AcsCommitmentProtocolMessage],
      ),
      GeneratorForClass(
        acsCommitmentSummaryProtocolMessageArb.arbitrary,
        classOf[AcsCommitmentSummaryProtocolMessage],
      ),
    )

  implicit val protocolMessageArb: Arbitrary[ProtocolMessage] =
    arbitraryForAllSubclasses(classOf[ProtocolMessage])(
      GeneratorForClass(unsignedProtocolMessageArb.arbitrary, classOf[UnsignedProtocolMessage]),
      GeneratorForClass(
        signedProtocolMessageArb.arbitrary,
        classOf[SignedProtocolMessage[SignedProtocolMessageContent]],
      ),
    )

  implicit val envelopeContentArb: Arbitrary[EnvelopeContent] = Arbitrary(for {
    unsignedProtocolMessage <- unsignedProtocolMessageArb.arbitrary
  } yield EnvelopeContent(unsignedProtocolMessage, protocolVersion))
}
