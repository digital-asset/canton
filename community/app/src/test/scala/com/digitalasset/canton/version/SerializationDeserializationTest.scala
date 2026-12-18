// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.version

import cats.Id
import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.crypto.{
  AsymmetricEncrypted,
  CryptoKeyPair,
  EncryptionPrivateKey,
  EncryptionPublicKey,
  MultiHashSignature,
  PasswordBasedEncrypted,
  PublicKeyWithName,
  Signature,
  SigningPrivateKey,
  SigningPublicKey,
  SymmetricKey,
  TestHash,
}
import com.digitalasset.canton.data.*
import com.digitalasset.canton.participant.GeneratorsParticipant
import com.digitalasset.canton.participant.admin.data.ActiveContract
import com.digitalasset.canton.participant.admin.party.PartyReplicationStatus
import com.digitalasset.canton.participant.admin.party.acsreplication.AcsReplicationStatus
import com.digitalasset.canton.participant.commitment.{AcsDigestTrace, ReceivedAcsCommitments}
import com.digitalasset.canton.participant.protocol.party.acsreplication.{
  AcsReplicationSourceParticipantMessage,
  AcsReplicationTargetParticipantMessage,
}
import com.digitalasset.canton.participant.protocol.party.{
  FreezingToOnboardingOperation,
  OnboardingClearanceOperation,
}
import com.digitalasset.canton.participant.protocol.submission.SubmissionTrackingData
import com.digitalasset.canton.participant.pruning.{
  CommitmentContractMetadata,
  CommitmentInspectContract,
  ContractArchived,
  ContractAssigned,
  ContractCreated,
  ContractStateOnSynchronizer,
  ContractUnassigned,
  ContractUnknown,
}
import com.digitalasset.canton.participant.synchronizer.{
  PendingLsuOperation,
  PendingOnboardingTransactions,
  SynchronizerConnectionConfig,
}
import com.digitalasset.canton.protocol.*
import com.digitalasset.canton.protocol.messages.*
import com.digitalasset.canton.pruning.*
import com.digitalasset.canton.sequencing.SequencerConnections
import com.digitalasset.canton.sequencing.channel.{
  ConnectToSequencerChannelRequest,
  ConnectToSequencerChannelResponse,
}
import com.digitalasset.canton.sequencing.protocol.*
import com.digitalasset.canton.sequencing.protocol.channel.{
  SequencerChannelConnectedToAllEndpoints,
  SequencerChannelMetadata,
  SequencerChannelSessionKey,
  SequencerChannelSessionKeyAck,
  SequencerChannelSessionKeyContent,
}
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.serialization.ProtocolVersionedMemoizedEvidence
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.GeneratorsBftOrdering
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.output.leaders.BlacklistLeaderSelectionPolicyState
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.OrderingRequestBatch
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.{
  data as bft,
  modules as bftmodules,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.DeserializingOnlyCompanion
import com.digitalasset.canton.synchronizer.sequencer.store.VersionedStatus
import com.digitalasset.canton.synchronizer.sequencer.traffic.LsuTrafficState
import com.digitalasset.canton.synchronizer.sequencer.{
  GeneratorsSequencer,
  OnboardingStateForSequencerV2,
  SequencerSnapshot,
}
import com.digitalasset.canton.synchronizer.sequencing.integrations.state.DbSequencerStateManagerStore.AggregatedSignaturesOfSender
import com.digitalasset.canton.topology.store.{
  StoredTopologyTransaction,
  StoredTopologyTransactions,
}
import com.digitalasset.canton.topology.transaction.{
  SignedTopologyTransaction,
  SignedTopologyTransactions,
  TopologyTransaction,
}
import com.digitalasset.canton.tracing.SerializableTraceContext
import com.digitalasset.canton.util.ReassignmentTag.{Source, Target}
import com.digitalasset.daml.lf.data.Bytes
import com.google.protobuf.ByteString
import org.scalacheck.Arbitrary
import org.scalatest.Assertion
import org.scalatest.wordspec.AnyWordSpec
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

import scala.reflect.ClassTag

/** Because we do exhaustiveness check via class listing, this test needs to be in the project which
  * has as many dependencies as possible.
  */
final class SerializationDeserializationTest
    extends AnyWordSpec
    with BaseTest
    with ScalaCheckPropertyChecks
    with SerializationDeserializationTestHelpers {

  forAll(Table("protocol version", ProtocolVersion.supported.forgetNE*)) { version =>
    val generators = new CommonGenerators(version)
    val pvv = ProtocolVersionValidation(version)
    val sequencerGenerators =
      new GeneratorsSequencer(
        version,
        generators.topology,
        generators.transaction,
        generators.generatorsProtocolSeq,
        generators.protocol,
      )
    val participantGenerators =
      new GeneratorsParticipant(
        generators.data,
        generators.protocol,
        generators.topology,
        generators.transaction,
        generators.generatorsSequencing,
        generators.generatorsMessages,
        generators.lf,
        version,
      )
    val bftOrderingGenerators = new GeneratorsBftOrdering(version)

    import com.digitalasset.canton.crypto.GeneratorsCrypto.*
    import generators.data.*
    import generators.generatorsMessages.*
    import generators.generatorsProtocolSeq.*
    import generators.generatorsSequencing.*
    import generators.localVerdict.*
    import generators.protocol.*
    import generators.trafficData.*
    import generators.transaction.*
    import generators.verdict.*
    import participantGenerators.*
    import sequencerGenerators.*
    import bftOrderingGenerators.*
    import com.digitalasset.canton.Generators.*

    def commitWithOriginator(
        message: bftmodules.ConsensusSegment.ConsensusMessage.Commit,
        originator: bft.BftOrderingIdentifiers.BftNodeId,
    ) =
      bftmodules.ConsensusSegment.ConsensusMessage.Commit.create(
        message.blockMetadata,
        message.viewNumber,
        message.hash,
        message.localTimestamp,
        originator,
        Some(actualSender),
      )(version)

    def prepareWithOriginator(
        message: bftmodules.ConsensusSegment.ConsensusMessage.Prepare,
        originator: bft.BftOrderingIdentifiers.BftNodeId,
    ) =
      bftmodules.ConsensusSegment.ConsensusMessage.Prepare.create(
        message.blockMetadata,
        message.viewNumber,
        message.hash,
        originator,
        Some(actualSender),
      )(version)

    def prePrepareWithOriginator(
        message: bftmodules.ConsensusSegment.ConsensusMessage.PrePrepare,
        originator: bft.BftOrderingIdentifiers.BftNodeId,
    ) =
      bftmodules.ConsensusSegment.ConsensusMessage.PrePrepare.create(
        message.blockMetadata,
        message.viewNumber,
        message.block,
        message.canonicalCommitSet,
        originator,
        Some(actualSender),
      )(version)

    def viewChangeWithOriginator(
        message: bftmodules.ConsensusSegment.ConsensusMessage.ViewChange,
        originator: bft.BftOrderingIdentifiers.BftNodeId,
    ) =
      bftmodules.ConsensusSegment.ConsensusMessage.ViewChange.create(
        message.blockMetadata,
        message.viewNumber,
        message.consensusCerts,
        originator,
        Some(actualSender),
      )(version)

    def newViewWithOriginator(
        message: bftmodules.ConsensusSegment.ConsensusMessage.NewView,
        originator: bft.BftOrderingIdentifiers.BftNodeId,
    ) =
      bftmodules.ConsensusSegment.ConsensusMessage.NewView.create(
        message.blockMetadata,
        message.viewNumber,
        message.viewChanges,
        message.prePrepares,
        originator,
        Some(actualSender),
      )(version)

    s"Serialization and deserialization methods using protocol version $version" should {
      "compose to the identity" in {
        implicit val getByteStringId: Id[ByteString] => ByteString = identity
        implicit val getByteStringE: Either[String, ByteString] => ByteString = _.value

        testVersioned(SymmetricKey, version)
        if (version >= ProtocolVersion.multiHashSignatures) {
          testVersionedE(MultiHashSignature, version)
        }

        test(StaticSynchronizerParameters, version)
        test(DynamicSynchronizerParameters, version)
        test(SequencingParameters, version)

        test(AcsCommitment, version)
        testContext(
          AcsCommitmentProtocolMessage,
          AcsCommitmentDeserializationContext(testedSynchronizerLimits),
          version,
        )

        testContext(
          AcsCommitmentSummary,
          AcsCommitmentDeserializationContext(testedSynchronizerLimits),
          version,
        )
        testContext(
          AcsCommitmentSummaryProtocolMessage,
          AcsCommitmentDeserializationContext(testedSynchronizerLimits),
          version,
        )

        if (version < ProtocolVersion.v38) {
          test(LegacyAcsCommitmentProtocolMessage, version)
          test(LegacyAcsCommitment, version)
        }

        test(LsuSequencingTestMessage, version)
        test(LsuSequencingTestMessageContent, version)
        test(Verdict, version)
        test(ConfirmationResponses, version)
        test(TypedSignedProtocolMessageContent, version)
        test(SignedProtocolMessage, version)
        test(ProtocolSymmetricKey, version)
        test(LocalVerdict, version)
        testContext(
          EnvelopeContent,
          (
            EnvelopeContentDeserializationContext(
              TestHash,
              testedSynchronizerLimits,
              // The declared decompressed size is not serialized: deserialization takes it from
              // the context, which must match the 0 that encryptedViewMessageArb sets. Nothing is
              // decompressed here, so the value does not matter.
              NonNegativeInt.zero,
            ),
            version,
          ),
          version,
        )
        test(ConfirmationResultMessage, version)
        test(PendingLsuOperation, version)
        test(PendingOnboardingTransactions, version)
        test(OnboardingClearanceOperation, version)
        if (version >= ProtocolVersion.v37) {
          test(FreezingToOnboardingOperation, version)
        }

        test(AcknowledgeRequest, version)
        test(AggregationRule, version)
        test(SequencingSubmissionCost, version)

        // Merkle tree leaves
        testContext(CommonMetadata, TestHash, version)
        testContext(ParticipantMetadata, TestHash, version)
        testContext(
          SubmitterMetadata,
          SubmitterMetadataDeserializationContext(TestHash, testedSynchronizerLimits),
          version,
        )
        testContext(AssignmentCommonData, TestHash, version)
        testContext(AssignmentView, TestHash, version)
        testContext(UnassignmentCommonData, TestHash, version)
        testContext(UnassignmentView, TestHash, version)
        test(UnassignmentData, version)
        testContext(
          ViewCommonData,
          ViewCommonDataDeserializationContext(
            TestHash,
            testedTransactionLimits,
          ),
          version,
        )

        testContext(RootHashMessage, SerializedRootHashMessagePayload.fromByteString, version)
        testContext(AssignmentMediatorMessage, TestHash, version)(
          assignmentMediatorMessageArb,
          getByteStringId,
        )
        testContext(
          UnassignmentMediatorMessage,
          TestHash,
          version,
        )(
          unassignmentMediatorMessageArb,
          getByteStringId,
        )
        // InformeeMessage become large due to the embedded ExternalAuthorization (quadratic list)
        // on top of transaction view trees, so give this test more time.
        testContext(
          InformeeMessage,
          (GenTransactionTreeDeserializationContext(TestHash, testedSynchronizerLimits), version),
          version,
        )(
          informeeMessageArb,
          getByteStringId,
        )

        // The declared decompressed size is not serialized: deserialization takes it from
        // the context, which must match the 0 that encryptedViewMessageArb sets. Nothing is
        // decompressed here, so the value does not matter.
        testContext(EncryptedViewMessage, (testedTransactionLimits, NonNegativeInt.zero), version)(
          encryptedViewMessageArb,
          getByteStringId,
        )

        testContext(TopologyTransaction, testedTopologyTransactionContext, version)
        testContext(TopologyTransactionsBroadcast, testedTopologyTransactionContext, version)
        testContext(SignedTopologyTransaction, testedTopologyTransactionContext, version)
        testContext(SignedTopologyTransactions, testedTopologyTransactionContext, version)
        test(SequencerSnapshot, version)
        test(OnboardingStateForSequencerV2, version)
        test(LsuTrafficState, version)
        test(SynchronizerPredecessor, version)

        testContext(
          ViewParticipantData,
          ViewParticipantDataDeserializationContext(TestHash, version, testedTransactionLimits),
          version,
        )
        // the generated recipient trees can be quite big, even they are already limited
        testContext(
          Batch,
          BatchDeserializationContext(
            defaultDecompressionPolicy,
            testedSynchronizerLimits,
          ),
          version,
        )
        test(SetTrafficPurchasedMessage, version)
        testContext(
          SubmissionRequest,
          SubmissionRequestDeserializationContext(
            defaultDecompressionPolicy,
            testedSynchronizerLimits,
          ),
          version,
        )
        testVersioned(SequencerConnections, version)
        testVersioned(CounterParticipantIntervalsBehind, version)
        test(GetTrafficStateForMemberRequest, version)
        testContext(
          ExternalAuthorization,
          testedSynchronizerLimits.transactionProtocolLimits,
          version,
        )
        test(GetTrafficStateForMemberResponse, version)
        test(SubscriptionRequest, version)
        if (version >= ProtocolVersion.v38) {
          test(ConnectToSequencerChannelRequest, version)
          test(ConnectToSequencerChannelResponse, version)
          test(SequencerChannelMetadata, version)
          test(SequencerChannelConnectedToAllEndpoints, version)
          test(SequencerChannelSessionKey, version)
          test(SequencerChannelSessionKeyContent, version)
          test(SequencerChannelSessionKeyAck, version)

          test(AcsReplicationStatus, version)
          test(AcsReplicationSourceParticipantMessage.AcsDigest, version)
          testContext(AcsReplicationSourceParticipantMessage, version, version)
          test(AcsReplicationTargetParticipantMessage, version)
        }
        if (version.isDev) test(PartyReplicationStatus, version)

        test(ActiveContract, version)

        // Generated sequenced events get quite big because each batched envelope has recipient trees
        // of quadratic size breadth * depth, so this test takes longer than other tests.
        testContext(
          SequencedEvent,
          SequencedEventDeserializationContext(
            defaultDecompressionPolicy,
            testedSynchronizerLimits,
          ),
          version,
        )
        // Also cover the deferred-decompression path: parse keeping the batch compressed, then
        // decompress separately.
        testProtocolVersionedCommon[Id, SequencedEvent[GenBatch[?]], SequencedEvent[
          Batch[ClosedEnvelope]
        ]](
          SequencedEvent,
          bytes =>
            SequencedEvent
              .fromTrustedByteStringCompressed(bytes)
              .flatMap(
                SequencedEvent
                  .decompress(
                    _,
                    pvv,
                    defaultDecompressionPolicy,
                    testedSynchronizerLimits,
                  )
              ),
        )
        testContext(SignedContent, SignatureCountCheck.Strict, version)
        test(AggregatedSignedContent, version)
        testContext(
          TransactionView,
          TransactionViewDeserializationContext(
            TestHash,
            DepthCounter.NoLimit,
            version,
            testedTransactionLimits,
          ),
          version,
        )
        testContext(
          FullInformeeTree,
          (GenTransactionTreeDeserializationContext(TestHash, testedSynchronizerLimits), version),
          version,
        )
        // testing MerkleSeq structure with specific VersionedMerkleTree: SubmitterMetadata.
        testContext(
          MerkleSeq,
          (
            TestHash,
            (bytes: ByteString, _: DepthCounter) =>
              SubmitterMetadata.fromTrustedByteString(
                SubmitterMetadataDeserializationContext(TestHash, testedSynchronizerLimits)
              )(bytes),
            DepthCounter.NoLimit,
          ),
          version,
        )
        val randomnessLength =
          EncryptedViewMessage.computeRandomnessLength(ExampleTransactionFactory.pureCrypto)
        testContext(
          LightTransactionViewTree,
          (
            LightTransactionViewTreeDeserializationContext(
              TestHash,
              randomnessLength,
              testedSynchronizerLimits,
            ),
            version,
          ),
          version,
        )
        testContext(
          AssignmentViewTree,
          (TestHash, Target(pvv)),
          version,
        )
        testContext(
          UnassignmentViewTree,
          (TestHash, Source(pvv)),
          version,
        )

        test(SubmissionTrackingData, version)

        test(VersionedStatus, version)
        test(AggregatedSignaturesOfSender, version)

        // CantonBFT messages
        val availabilityContext =
          bftmodules.Availability.RemoteDissemination
            .AvailabilityDeserializationContext(actualSender, BftOrdererLimitsView.default)
        val consensusSegmentContext =
          bftmodules.ConsensusSegment.ConsensusMessage
            .ConsensusSegmentDeserializationContext(
              actualSender,
              Some(actualSender),
              BftOrdererLimitsView.default,
            )
        val consensusContext =
          bftmodules.Consensus.StateTransferMessage
            .ConsensusDeserializationContext(actualSender, BftOrdererLimitsView.default)
        test(bft.topology.SequencingParameters, version)
        test(BlacklistLeaderSelectionPolicyState, version)
        testContext(OrderingRequestBatch, BftOrdererLimitsView.default, version)
        testContext(
          bftmodules.ConsensusStatus.EpochStatus,
          bftmodules.ConsensusStatus
            .ConsensusStatusDeserializationContext(actualSender, BftOrdererLimitsView.default),
          version,
        )

        testContext(
          bftmodules.Availability.RemoteDissemination.RemoteBatch,
          availabilityContext,
          version,
        )
        testContext(
          bftmodules.Availability.RemoteDissemination.RemoteBatchAcknowledged,
          actualSender,
          version,
        )
        testContext(
          bftmodules.Availability.RemoteOutputFetch.RemoteBatchDataFetched,
          availabilityContext,
          version,
        )
        testContext(
          bftmodules.Availability.RemoteOutputFetch.FetchRemoteBatchData,
          actualSender,
          version,
        )

        testContext(
          bftmodules.Consensus.StateTransferMessage.BlockTransferRequest,
          actualSender,
          version,
        )
        testContext(
          bftmodules.ConsensusSegment.ConsensusMessage.Commit,
          (actualSender, Some(actualSender)),
          version,
        )(
          arb = Arbitrary(
            commitArb(Some(actualSender)).arbitrary.map(commitWithOriginator(_, actualSender))
          ),
          getByteStringValue = getByteStringId,
        )
        testContext(
          bftmodules.ConsensusSegment.ConsensusMessage.Prepare,
          (actualSender, Some(actualSender)),
          version,
        )(
          arb = Arbitrary(prepareArb.arbitrary.map(prepareWithOriginator(_, actualSender))),
          getByteStringValue = getByteStringId,
        )
        testContext(
          bftmodules.ConsensusSegment.ConsensusMessage.PrePrepare,
          consensusSegmentContext,
          version,
        )(
          arb = Arbitrary(prePrepareArb.arbitrary.map(prePrepareWithOriginator(_, actualSender))),
          getByteStringValue = getByteStringId,
        )
        testContext(
          bftmodules.ConsensusSegment.ConsensusMessage.ViewChange,
          consensusSegmentContext,
          version,
        )(
          arb = Arbitrary(viewChangeArb.arbitrary.map(viewChangeWithOriginator(_, actualSender))),
          getByteStringValue = getByteStringId,
        )
        testContext(
          bftmodules.ConsensusSegment.ConsensusMessage.NewView,
          consensusSegmentContext,
          version,
        )(
          arb = Arbitrary(newViewArb.arbitrary.map(newViewWithOriginator(_, actualSender))),
          getByteStringValue = getByteStringId,
        )

        // Hardcoded inner message for SignedMessage test because the inner message is not important here
        val signedCommit = bftmodules.ConsensusSegment.ConsensusMessage.Commit.create(
          bft.ordering.iss.BlockMetadata(
            bft.BftOrderingIdentifiers.EpochNumber(1L),
            bft.BftOrderingIdentifiers.BlockNumber(2L),
          ),
          bft.BftOrderingIdentifiers.ViewNumber(3L),
          TestHash.digest("signed-commit"),
          CantonTimestamp.Epoch,
          actualSender,
          Some(actualSender),
        )(version)
        testContext(
          bft.SignedMessage,
          bft.SignedMessageContentParser.fromCompanion(
            bftmodules.ConsensusSegment.ConsensusMessage.Commit
          )(claimedFrom => (claimedFrom, Some(actualSender))),
          version,
        )(
          arb = Arbitrary(
            Arbitrary
              .arbitrary[Signature]
              .map(signature =>
                bft.SignedMessage.create[
                  ProtocolVersionedMemoizedEvidence & bft.MessageFrom
                ](signedCommit, signature)(version)
              )
          ),
          getByteStringValue = getByteStringId,
        )
        if (version < ProtocolVersion.v37) {
          testContext(
            bftmodules.Consensus.StateTransferMessage.BlockTransferResponse30,
            consensusContext,
            version,
          )
        } else {
          testContext(
            bftmodules.Consensus.StateTransferMessage.BlockTransferResponse31,
            consensusContext,
            version,
          )
        }

        // Deserialization-only CantonBFT trait companions: every concrete subclass must
        // serialize via its own companion and deserialize via the trait companion.
        // Serializing via the trait companion must throw an exception.
        locally {
          import bftmodules.Availability.RemoteDissemination.AvailabilityDeserializationContext
          import bftmodules.Availability.{
            RemoteDissemination,
            RemoteOutputFetch,
            RemoteProtocolMessage,
          }
          import bftmodules.Consensus.StateTransferMessage
          import bftmodules.Consensus.StateTransferMessage.{
            ConsensusDeserializationContext,
            StateTransferNetworkMessage,
          }
          import bftmodules.ConsensusSegment.ConsensusMessage
          import bftmodules.ConsensusSegment.ConsensusMessage.{
            ConsensusSegmentDeserializationContext,
            PbftNetworkMessage,
          }

          def testPbftNetworkMessage[
              S <: PbftNetworkMessage & HasProtocolVersionedWrapper[S]: ClassTag
          ](arb: Arbitrary[S]): Assertion = {
            implicit val arbImplicit: Arbitrary[S] = arb
            testDeserializationOnly[
              Id,
              PbftNetworkMessage,
              S,
              ConsensusSegmentDeserializationContext,
            ](
              PbftNetworkMessage,
              consensusSegmentContext,
              version,
            )
          }

          def testRemoteProtocolMessage[
              S <: RemoteProtocolMessage & HasProtocolVersionedWrapper[S]: ClassTag: Arbitrary
          ]: Assertion =
            testDeserializationOnly[
              Id,
              RemoteProtocolMessage,
              S,
              AvailabilityDeserializationContext,
            ](
              RemoteProtocolMessage,
              availabilityContext,
              version,
            )

          def testStateTransferNetworkMessage[
              S <: StateTransferNetworkMessage & HasProtocolVersionedWrapper[S]: ClassTag: Arbitrary
          ]: Assertion =
            testDeserializationOnly[
              Id,
              StateTransferNetworkMessage,
              S,
              ConsensusDeserializationContext,
            ](StateTransferNetworkMessage, consensusContext, version)

          testPbftNetworkMessage[ConsensusMessage.PrePrepare](
            Arbitrary(prePrepareArb.arbitrary.map(prePrepareWithOriginator(_, actualSender)))
          )
          testPbftNetworkMessage[ConsensusMessage.Prepare](
            Arbitrary(prepareArb.arbitrary.map(prepareWithOriginator(_, actualSender)))
          )
          testPbftNetworkMessage[ConsensusMessage.Commit](
            Arbitrary(
              commitArb(Some(actualSender)).arbitrary.map(commitWithOriginator(_, actualSender))
            )
          )
          testPbftNetworkMessage[ConsensusMessage.ViewChange](
            Arbitrary(viewChangeArb.arbitrary.map(viewChangeWithOriginator(_, actualSender)))
          )
          testPbftNetworkMessage[ConsensusMessage.NewView](
            Arbitrary(newViewArb.arbitrary.map(newViewWithOriginator(_, actualSender)))
          )

          testRemoteProtocolMessage[RemoteDissemination.RemoteBatch]
          testRemoteProtocolMessage[RemoteDissemination.RemoteBatchAcknowledged]
          testRemoteProtocolMessage[RemoteOutputFetch.FetchRemoteBatchData]
          testRemoteProtocolMessage[RemoteOutputFetch.RemoteBatchDataFetched]

          testStateTransferNetworkMessage[StateTransferMessage.BlockTransferRequest]
          if (version < ProtocolVersion.v37)
            testStateTransferNetworkMessage[StateTransferMessage.BlockTransferResponse30]
          else
            testStateTransferNetworkMessage[StateTransferMessage.BlockTransferResponse31]
        }

        // ------------------------------------------------------------------
        // Messages extending HasVersionedWrapper and HasVersionedJsonWrapper (i.e., without rpv)
        testVersionedJson(AcsDigestTrace, version)

        testVersioned(SynchronizerConnectionConfig, version)
        testVersioned(
          StoredTopologyTransaction,
          version,
        )
        testVersioned(StoredTopologyTransactions, version)
        testVersioned(SerializableTraceContext, version)

        testVersioned(ContractCreated, version)
        testVersioned(ContractUnknown, version)
        testVersioned(ContractAssigned, version)
        testVersioned(ContractUnassigned, version)
        testVersioned(ContractArchived, version)
        testVersioned(CommitmentContractMetadata, version)

        testVersioned(ContractStateOnSynchronizer, version)
        testVersioned(CommitmentInspectContract, version)
        testVersioned(StoredParties, version)
        testVersioned(ReceivedAcsCommitments, version)

        testVersioned(EncryptionPublicKey, version)
        testVersioned(PasswordBasedEncrypted, version)
        testVersioned(Signature, version)
        testVersionedE(SigningPublicKey, version)
        testVersionedE(PublicKeyWithName, version)
        testVersioned(AsymmetricEncrypted, version)(asymmetricEncryptedArb)
        testVersioned(EncryptionPrivateKey, version)
        testVersionedE(SigningPrivateKey, version)
        testVersionedE(CryptoKeyPair, version)
      }

    }

    forAll(Table("contract ID version", CantonContractIdVersion.all*)) { contractIdVersion =>
      val generatorContract = new GeneratorsContract(contractIdVersion)
      import generatorContract.*

      s"Serialization and deserialization methods for contract ID version $contractIdVersion and protocol version $version" should {
        "compose to the identity" in {
          testContractVersion[ContractAuthenticationData](
            "ContractAuthenticationData to LfBytes",
            _.toLfBytes.toByteString,
            bytes =>
              ContractAuthenticationData.fromLfBytes(
                pvv,
                contractIdVersion,
                Bytes.fromByteString(bytes),
              ),
          )

          testContractVersion[ContractAuthenticationData](
            "ContractAuthenticationData to v30.SerializableContractId",
            _.toSerializableContractProtoV30,
            ContractAuthenticationData
              .fromSerializableContractProtoV30(
                pvv,
                contractIdVersion,
                _,
              ),
          )

          testContractVersion[ContractAuthenticationData](
            "ContractAuthenticationData to admin.SerializableContractId",
            _.toSerializableContractAdminProtoV30,
            ContractAuthenticationData
              .fromSerializableContractAdminProtoV30(
                pvv,
                contractIdVersion,
                _,
              ),
          )
        }
      }
    }
  }

  "be exhaustive" in {
    val unfilteredRequiredTests =
      findBaseVersioningCompanionSubClasses() ++ findHasVersionedMessageCompanionCommonSubclasses()

    val ignoreAnnotation = classOf[IgnoreInSerializationTestExhaustivenessCheck]
    val requiredTests =
      unfilteredRequiredTests.filterNot(ignoreAnnotation.isAssignableFrom).map(_.getName).toSet

    val exceptions = Set(
      // Parallel deserializer for the same wire format as SequencedEvent, keeping the batch
      // compressed. The wire format is already covered by the SequencedEvent round-trip above, and
      // CompressedSequencedEventTest checks that the two versioning tables stay in sync.
      "com.digitalasset.canton.sequencing.protocol.CompressedSequencedEvent$",

      // TODO(#26726) Remove this exception
      "com.digitalasset.canton.data.MerkleSeq$MerkleSeqElement$",
    )

    val untestedClasses = requiredTests.diff(testedClasses)
    val missingTests = untestedClasses
      .diff(exceptions)

    /*
        If this test fails, it means that one class inheriting from HasProtocolVersionWrapper in the
        package is not tested in the SerializationDeserializationTests
     */
    clue(s"Missing tests should be empty but found: $missingTests")(missingTests shouldBe empty)

    // Check that all exceptions are actually needed
    val unnecessaryExceptions = exceptions.diff(untestedClasses)
    clue(s"Unnecessary exceptions should be removed") {
      unnecessaryExceptions shouldBe empty
    }

    // Deserialization-only companions must be tested for all concrete subclasses of their trait
    val deserializationOnlyCompanions =
      SerializationDeserializationTestHelpers
        .findSubClassesOf(classOf[DeserializingOnlyCompanion])
        .map(_.getName)
        .toSet
    clue("Deserialization-only companions should all be tested via testDeserializationOnly") {
      deserializationOnlyCompanions shouldBe testedDeserializationOnlyTraitCompanions.keySet
    }
    forEvery(testedDeserializationOnlyTraitCompanions) {
      case (companion, (traitClass, testedSubclasses)) =>
        val missingSubclasses =
          SerializationDeserializationTestHelpers
            .findSubClassesOf(traitClass)
            .map(_.getName)
            .toSet
            .diff(testedSubclasses)
        clue(
          s"Missing subclass tests for $companion should be empty but found: $missingSubclasses"
        )(
          missingSubclasses shouldBe empty
        )
    }
  }

  // Test that it is not possible to create ViewParticipantData containing contracts
  // serialized with a LF serialization version that is not supported by the protocol version.
  // In practice this means that pv=ProtocolVersion.latest should not allow VDev contracts, while pv=dev should allow them.
  s"ViewParticipantData.tryCreate with protocol version ${ProtocolVersion.latest}" should {

    val generators = new CommonGenerators(ProtocolVersion.latest)

    def recreateWith(
        extraCoreInput: Option[InputContract],
        extraCreatedCore: Option[CreatedContract],
    ): Either[String, ViewParticipantData] = {
      val vpd = generators.data.viewParticipantDataArb.arbitrary.sample.value
      ViewParticipantData.create(vpd.hashOps)(
        coreInputs = vpd.coreInputs ++ extraCoreInput.map(i => i.contract.contractId -> i),
        createdCore = vpd.createdCore ++ extraCreatedCore,
        createdInSubviewArchivedInCore = vpd.createdInSubviewArchivedInCore,
        keyResolution = vpd.keyResolution,
        actionDescription = vpd.actionDescription,
        rollbackContext = vpd.rollbackContext,
        salt = vpd.salt,
        externalCallResults = vpd.externalCallResults,
        protocolVersion = ProtocolVersion.latest,
      )
    }

    val vDevContract = ExampleContractFactory.build(
      keyOpt = Some(ExampleContractFactory.buildKeyWithMaintainers()),
      overrideSerializationVersion = Some(LfSerializationVersion.VDev),
    )
    vDevContract.inst.version shouldBe LfSerializationVersion.VDev

    s"allow ${LfSerializationVersion.V3} contracts" in {
      recreateWith(None, None).isRight shouldBe true
    }

    s"disallow ${LfSerializationVersion.VDev} input contracts" in {
      inside(
        recreateWith(
          Some(InputContract(vDevContract, consumed = false)),
          None,
        )
      ) { case Left(err) =>
        err should include(
          "ViewParticipantData contains contract serialization versions not supported by protocol version"
        )
      }
    }

    s"disallow ${LfSerializationVersion.VDev} created contracts" in {
      inside(
        recreateWith(
          None,
          Some(CreatedContract.tryCreate(vDevContract, consumedInCore = false)),
        )
      ) { case Left(err) =>
        err should include(
          "ViewParticipantData contains contract serialization versions not supported by protocol version"
        )
      }
    }

  }

  private def testContractVersion[T](
      name: String,
      toByteString: T => ByteString,
      fromByteString: ByteString => ParsingResult[T],
  )(implicit arb: Arbitrary[T]): Unit =
    forAll { (instance: T) =>
      val byteString = toByteString(instance)

      val deserializedInstance = clue(s"Deserializing serialized $name")(
        fromByteString(byteString).value
      )

      withClue(s"Comparing $name with (de)serialization") {
        instance shouldBe deserializedInstance
      }
    }

}
