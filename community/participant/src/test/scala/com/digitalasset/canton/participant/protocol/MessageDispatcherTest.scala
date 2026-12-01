// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol

import cats.syntax.option.*
import com.digitalasset.canton.config.RequireTypes.{NonNegativeLong, PositiveInt}
import com.digitalasset.canton.crypto.provider.symbolic.SymbolicCrypto
import com.digitalasset.canton.crypto.{
  AsymmetricEncrypted,
  EncryptionAlgorithmSpec,
  Fingerprint,
  SecureRandomness,
  SymmetricKeyScheme,
  TestHash,
}
import com.digitalasset.canton.data.*
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.error.MediatorError
import com.digitalasset.canton.ledger.participant.state.Update.ReceivedAcsCommitment
import com.digitalasset.canton.ledger.participant.state.{SequencedEventUpdate, SequencedUpdate}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{FutureUnlessShutdown, UnlessShutdown}
import com.digitalasset.canton.logging.pretty.{Pretty, PrettyPrintingCompanion, PrettyUtil}
import com.digitalasset.canton.logging.{LogEntry, NamedLoggerFactory}
import com.digitalasset.canton.participant.commitment.ReceivedAcsCommitmentValidator
import com.digitalasset.canton.participant.event.RecordOrderPublisher
import com.digitalasset.canton.participant.metrics.{
  ConnectedSynchronizerMetrics,
  ParticipantTestMetrics,
}
import com.digitalasset.canton.participant.protocol.MessageDispatcher.{AcsCommitment as _, *}
import com.digitalasset.canton.participant.protocol.conflictdetection.RequestTracker
import com.digitalasset.canton.participant.protocol.submission.{
  InFlightSubmissionSynchronizerTracker,
  SequencedSubmission,
}
import com.digitalasset.canton.participant.pruning.AcsCommitmentProcessor
import com.digitalasset.canton.participant.sync.SyncServiceError.SyncServiceAlarm
import com.digitalasset.canton.protocol.Phase37Processor.PublishUpdateViaRecordOrderPublisher
import com.digitalasset.canton.protocol.messages.*
import com.digitalasset.canton.protocol.messages.Verdict.MediatorReject
import com.digitalasset.canton.protocol.{
  AcsCommitmentLimits,
  LocalRejectError,
  RequestAndRootHashMessage,
  RequestId,
  RequestProcessor,
  RootHash,
  ViewHash,
  v30 as protocolv30,
}
import com.digitalasset.canton.sequencing.protocol.*
import com.digitalasset.canton.sequencing.traffic.{TrafficControlProcessor, TrafficReceipt}
import com.digitalasset.canton.sequencing.{
  HandlerResult,
  PossiblyIgnoredProtocolEvent,
  RawProtocolEvent,
  SequencerTestUtils,
}
import com.digitalasset.canton.store.SequencedEventStore.OrdinarySequencedEvent
import com.digitalasset.canton.time.PositiveSeconds
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.MediatorGroup.MediatorGroupIndex
import com.digitalasset.canton.topology.processing.{SequencedTime, TopologyTransactionTestFactory}
import com.digitalasset.canton.tracing.{TraceContext, Traced}
import com.digitalasset.canton.util.ShowUtil.*
import com.digitalasset.canton.util.{ErrorUtil, MonadUtil}
import com.digitalasset.canton.version.*
import com.digitalasset.canton.{BaseTest, HasExecutorService, RequestCounter, SequencerCounter}
import com.digitalasset.nonempty.NonEmpty
import com.google.protobuf.ByteString
import org.mockito.ArgumentCaptor
import org.mockito.ArgumentMatchers.eq as isEq
import org.scalatest.Assertion
import org.scalatest.wordspec.AnyWordSpec

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

trait MessageDispatcherTest {
  this: AnyWordSpec & BaseTest & HasExecutorService =>

  implicit lazy val executionContext: ExecutionContext = executorService

  import MessageDispatcherTest.*

  private val psid =
    SynchronizerId.tryFromString("messageDispatcher::synchronizer").toPhysical
  private val testTopologyTimestamp = CantonTimestamp.Epoch
  private val participantId =
    ParticipantId.tryFromProtoPrimitive("PAR::messageDispatcher::participant")
  private val otherParticipant = ParticipantId.tryFromProtoPrimitive("PAR::other::participant")
  private val mediatorGroup = MediatorGroupRecipient(MediatorGroupIndex.zero)
  private val mediatorGroup2 = MediatorGroupRecipient(MediatorGroupIndex.one)

  private val sessionKeyMapTest = NonEmpty(
    Seq,
    new AsymmetricEncrypted[SecureRandomness](
      ByteString.EMPTY,
      // this is only a placeholder, the data is not encrypted
      EncryptionAlgorithmSpec.RsaOaepSha256,
      Fingerprint.tryFromString("dummy"),
    ),
  )

  case class Fixture(
      messageDispatcher: MessageDispatcher,
      requestTracker: RequestTracker,
      testProcessor: RequestProcessor[TestViewType, SequencedEventUpdate],
      otherTestProcessor: RequestProcessor[OtherTestViewType, SequencedEventUpdate],
      topologyProcessor: ParticipantTopologyProcessor,
      trafficProcessor: TrafficControlProcessor,
      legacyAcsCommitmentProcessor: AcsCommitmentProcessor.ProcessorType,
      acsCommitmentValidator: ReceivedAcsCommitmentValidator,
      requestCounterAllocator: RequestCounterAllocator,
      recordOrderPublisher: RecordOrderPublisher,
      badRootHashMessagesRequestProcessor: BadRootHashMessagesRequestProcessor,
      inFlightSubmissionSynchronizerTracker: InFlightSubmissionSynchronizerTracker,
  )

  object Fixture {
    def mk(
        mkMd: (
            PhysicalSynchronizerId,
            ParticipantId,
            RequestTracker,
            RequestProcessors,
            ParticipantTopologyProcessor,
            TrafficControlProcessor,
            Option[AcsCommitmentProcessor.ProcessorType],
            ReceivedAcsCommitmentValidator,
            RequestCounterAllocator,
            RecordOrderPublisher,
            BadRootHashMessagesRequestProcessor,
            InFlightSubmissionSynchronizerTracker,
            NamedLoggerFactory,
            ConnectedSynchronizerMetrics,
        ) => MessageDispatcher,
        initRc: RequestCounter = RequestCounter(0),
        cleanReplaySequencerCounter: SequencerCounter = SequencerCounter(0),
        badRootHashMessagesRequestProcessorF: => FutureUnlessShutdown[Unit] =
          FutureUnlessShutdown.unit,
        processingRequestHandlerF: => HandlerResult = HandlerResult.done,
        processingResultHandlerF: => HandlerResult = HandlerResult.done,
    ): Fixture = {
      val requestTracker = mock[RequestTracker]

      def mockMethods[VT <: ViewType](
          processor: RequestProcessor[VT, SequencedEventUpdate]
      ): Unit = {
        when(
          processor.processRequest(
            any[CantonTimestamp],
            any[RequestCounter],
            any[SequencerCounter],
            any[RequestAndRootHashMessage[OpenEnvelope[EncryptedViewMessage[VT]]]],
            any[PublishUpdateViaRecordOrderPublisher[SequencedEventUpdate]],
            any[NonNegativeLong],
          )(anyTraceContext)
        )
          .thenReturn(processingRequestHandlerF)
        when(
          processor.processResult(
            any[SequencerCounter],
            any[CantonTimestamp],
            any[OpenEnvelope[SignedProtocolMessage[ConfirmationResultMessage]]],
          )(anyTraceContext)
        )
          .thenReturn(processingResultHandlerF)
      }

      val testViewProcessor = mock[RequestProcessor[TestViewType, SequencedEventUpdate]]
      mockMethods(testViewProcessor)

      val otherTestViewProcessor = mock[RequestProcessor[OtherTestViewType, SequencedEventUpdate]]
      mockMethods(otherTestViewProcessor)

      val identityProcessor = mock[ParticipantTopologyProcessor]
      when(
        identityProcessor.apply(
          any[SequencerCounter],
          any[SequencedTime],
          any[Traced[List[DefaultOpenEnvelope]]],
        )
      )
        .thenReturn(HandlerResult.done)

      val trafficProcessor = mock[TrafficControlProcessor]
      when(
        trafficProcessor.processSetTrafficPurchasedEnvelopes(
          any[CantonTimestamp],
          any[List[DefaultOpenEnvelope]],
        )(anyTraceContext)
      ).thenReturn(FutureUnlessShutdown.unit)

      val legacyAcsCommitmentProcessor = mock[AcsCommitmentProcessor.ProcessorType]
      when(
        legacyAcsCommitmentProcessor.apply(
          any[CantonTimestamp],
          any[Traced[List[OpenEnvelope[SignedProtocolMessage[LegacyAcsCommitment]]]]],
        )
      )
        .thenReturn(HandlerResult.done)

      val acsCommitmentValidator = mock[ReceivedAcsCommitmentValidator]
      when(
        acsCommitmentValidator.validateAndPublish(
          any[CantonTimestamp],
          any[NonEmpty[Seq[OpenEnvelope[AcsCommitmentProtocolMessage]]]],
          any[PublishUpdateViaRecordOrderPublisher[ReceivedAcsCommitment]],
        )(anyTraceContext)
      ).thenAnswer {
        (
            _: CantonTimestamp,
            _: NonEmpty[Seq[OpenEnvelope[AcsCommitmentProtocolMessage]]],
            handle: PublishUpdateViaRecordOrderPublisher[ReceivedAcsCommitment],
            _: TraceContext,
        ) =>
          handle(None)
          HandlerResult.done
      }

      val requestCounterAllocator =
        new RequestCounterAllocatorImpl(initRc, cleanReplaySequencerCounter, loggerFactory)
      val recordOrderPublisher = mock[RecordOrderPublisher]
      when(
        recordOrderPublisher.tick(
          any[SequencedUpdate],
          any[SequencerCounter],
          any[Option[RequestCounter]],
        )(any[TraceContext])
      ).thenAnswer(UnlessShutdown.unit)
      when(
        recordOrderPublisher.scheduleEmptyAcsChangePublication(
          any[SequencerCounter],
          any[CantonTimestamp],
        )(any[TraceContext])
      ).thenAnswer(UnlessShutdown.unit)
      when(recordOrderPublisher.backpressure()).thenAnswer(FutureUnlessShutdown.unit)

      val badRootHashMessagesRequestProcessor = mock[BadRootHashMessagesRequestProcessor]
      when(
        badRootHashMessagesRequestProcessor.sendRejectionAndTerminate(
          any[CantonTimestamp],
          any[RootHash],
          any[MediatorGroupRecipient],
          any[LocalRejectError],
        )(anyTraceContext)
      )
        .thenReturn(badRootHashMessagesRequestProcessorF)

      val inFlightSubmissionSynchronizerTracker = mock[InFlightSubmissionSynchronizerTracker]
      when(
        inFlightSubmissionSynchronizerTracker.observeSequencing(
          any[Map[MessageId, SequencedSubmission]]
        )(anyTraceContext)
      )
        .thenReturn(FutureUnlessShutdown.unit)
      when(
        inFlightSubmissionSynchronizerTracker.observeDeliverError(any[DeliverError])(
          anyTraceContext
        )
      )
        .thenReturn(FutureUnlessShutdown.unit)

      val protocolProcessors = new RequestProcessors {
        override protected def getInternal[P[_]](
            viewType: ViewType { type Processor[Event] = P[Event] }
        ): Option[P[SequencedEventUpdate]] = viewType match {
          case TestViewType => Some(testViewProcessor)
          case OtherTestViewType => Some(otherTestViewProcessor)
          case _ => None
        }
      }

      val connectedSynchronizerMetrics = ParticipantTestMetrics.synchronizer

      val messageDispatcher = mkMd(
        psid,
        participantId,
        requestTracker,
        protocolProcessors,
        identityProcessor,
        trafficProcessor,
        Some(legacyAcsCommitmentProcessor),
        acsCommitmentValidator,
        requestCounterAllocator,
        recordOrderPublisher,
        badRootHashMessagesRequestProcessor,
        inFlightSubmissionSynchronizerTracker,
        loggerFactory,
        connectedSynchronizerMetrics,
      )

      Fixture(
        messageDispatcher,
        requestTracker,
        testViewProcessor,
        otherTestViewProcessor,
        identityProcessor,
        trafficProcessor,
        legacyAcsCommitmentProcessor,
        acsCommitmentValidator,
        requestCounterAllocator,
        recordOrderPublisher,
        badRootHashMessagesRequestProcessor,
        inFlightSubmissionSynchronizerTracker,
      )
    }
  }

  private def mkDeliver(
      batch: Batch[DefaultOpenEnvelope],
      ts: CantonTimestamp = CantonTimestamp.Epoch,
      messageId: Option[MessageId] = None,
  ): Deliver[Batch[DefaultOpenEnvelope]] =
    Deliver.create(
      None,
      ts,
      psid,
      messageId,
      batch,
      Option.empty[TrafficReceipt],
      testedProtocolVersion,
    )

  private def rootHash(index: Int): RootHash = RootHash(TestHash.digest(index))

  private def signEvent[Env <: Envelope[?]](
      event: DecompressedSequencedEvent[Env]
  ): SignedContent[DecompressedSequencedEvent[Env]] =
    SequencerTestUtils.sign(event)

  private val dummySignature = SymbolicCrypto.emptySignature

  private val encryptedTestViewMessage: EncryptedViewMessage[TestViewType] =
    EncryptedViewMessageUtils.exampleEncryptedSingleView(TestViewType)(
      submittingParticipantSignature = None,
      viewHash = ViewHash(TestHash.digest(9000)),
      viewEncryptionKeyRandomness = sessionKeyMapTest,
      encryptedViewBytes = ByteString.EMPTY,
      synchronizerId = psid,
      viewEncryptionScheme = SymmetricKeyScheme.Aes128Gcm,
      protocolVersion = testedProtocolVersion,
    )

  private val encryptedOtherTestViewMessage: EncryptedViewMessage[OtherTestViewType] =
    EncryptedViewMessageUtils.exampleEncryptedSingleView(OtherTestViewType)(
      submittingParticipantSignature = None,
      viewHash = ViewHash(TestHash.digest(9001)),
      viewEncryptionKeyRandomness = sessionKeyMapTest,
      encryptedViewBytes = ByteString.EMPTY,
      synchronizerId = psid,
      viewEncryptionScheme = SymmetricKeyScheme.Aes128Gcm,
      protocolVersion = testedProtocolVersion,
    )

  private val requestId = RequestId(CantonTimestamp.Epoch)
  private val testMediatorResult =
    SignedProtocolMessage.from(
      ConfirmationResultMessage.create(
        psid,
        TestViewType,
        requestId,
        TestHash.dummyRootHash,
        Verdict.Approve.create(testedProtocolVersion),
        testedProtocolVersion,
      ),
      testedProtocolVersion,
      dummySignature,
    )
  private val otherTestMediatorResult =
    SignedProtocolMessage.from(
      ConfirmationResultMessage.create(
        psid,
        OtherTestViewType,
        requestId,
        TestHash.dummyRootHash,
        Verdict.Approve.create(testedProtocolVersion),
        testedProtocolVersion,
      ),
      testedProtocolVersion,
      dummySignature,
    )

  protected def messageDispatcher(
      mkMd: (
          PhysicalSynchronizerId,
          ParticipantId,
          RequestTracker,
          RequestProcessors,
          ParticipantTopologyProcessor,
          TrafficControlProcessor,
          Option[AcsCommitmentProcessor.ProcessorType],
          ReceivedAcsCommitmentValidator,
          RequestCounterAllocator,
          RecordOrderPublisher,
          BadRootHashMessagesRequestProcessor,
          InFlightSubmissionSynchronizerTracker,
          NamedLoggerFactory,
          ConnectedSynchronizerMetrics,
      ) => MessageDispatcher
  ) = {

    type AnyProcessor = RequestProcessor[? <: ViewType, SequencedEventUpdate]
    type ProcessorOfFixture = Fixture => AnyProcessor

    def mk(
        initRc: RequestCounter = RequestCounter(0),
        cleanReplaySequencerCounter: SequencerCounter = SequencerCounter(0),
    ): Fixture =
      Fixture.mk(mkMd, initRc, cleanReplaySequencerCounter)

    val factory =
      new TopologyTransactionTestFactory(loggerFactory, initEc = executionContext)
    val idTx = TopologyTransactionsBroadcast(
      psid,
      List(factory.ns1k1_k1),
      testedProtocolVersion,
    )

    val legacyRawCommitment = mock[LegacyAcsCommitment]
    when(legacyRawCommitment.psid).thenReturn(psid)
    when(legacyRawCommitment.representativeProtocolVersion).thenReturn(
      LegacyAcsCommitment.protocolVersionRepresentativeFor(testedProtocolVersion)
    )
    when(legacyRawCommitment.prettyCompanion).thenReturn(
      new PrettyPrintingCompanion[LegacyAcsCommitment] {
        override protected val pretty: Pretty[LegacyAcsCommitment] =
          PrettyUtil.prettyOfString(_ => "test")
      }
    )
    when(legacyRawCommitment.period).thenReturn(
      LegacyCommitmentPeriod(
        CantonTimestampSecond.ofEpochSecond(10),
        PositiveSeconds.tryOfSeconds(10),
      )
    )

    val legacyCommitment =
      SignedProtocolMessage.from(legacyRawCommitment, testedProtocolVersion, dummySignature)

    // AcsCommitment is a PV36+ feature (PV35 uses LegacyAcsCommitment).
    // Hardcoding v36 instead of testedProtocolVersion prevents AcsCommitmentProtocolMessage.create from
    // attempting to serialize AcsCommitment under PV35, which throws an UnsupportedOperationException.
    val rawCommitment = AcsCommitment
      .create(
        psid,
        DefaultTestIdentities.participant4.toLf,
        DefaultTestIdentities.participant1.toLf,
        CommitmentPeriod
          .tryCreate(CantonTimestamp.ofEpochSecond(5), CantonTimestamp.ofEpochSecond(15)),
        Digest.hashDigest(ByteString.empty).getCryptographicEvidence,
        ProtocolVersion.v36,
      )
      .value
    val commitment = AcsCommitmentProtocolMessage
      .create(
        rawCommitment,
        dummySignature,
        AcsCommitmentLimits.default.maxCommitmentSizeBytes,
        testedProtocolVersion,
      )
      .value

    def malformedVerdict(protocolVersion: ProtocolVersion): Verdict.MediatorReject =
      MediatorReject.fromMediatorError(MediatorError.MalformedMessage.Reject(""), protocolVersion)

    val reject = malformedVerdict(testedProtocolVersion)
    val MalformedMediatorConfirmationRequestResult =
      SignedProtocolMessage.from(
        ConfirmationResultMessage.create(
          psid,
          TestViewType,
          RequestId(CantonTimestamp.MinValue),
          TestHash.dummyRootHash,
          reject,
          testedProtocolVersion,
        ),
        testedProtocolVersion,
        dummySignature,
      )

    val setTrafficPurchasedMsg = SignedProtocolMessage.from(
      SetTrafficPurchasedMessage(
        participantId,
        PositiveInt.one,
        NonNegativeLong.tryCreate(1000),
        psid,
        testedProtocolVersion,
      ),
      testedProtocolVersion,
      dummySignature,
    )

    def checkTickTopologyProcessor(
        sut: Fixture,
        sc: SequencerCounter = SequencerCounter(0),
        ts: CantonTimestamp = CantonTimestamp.Epoch,
    ): Assertion = {
      // For topology transactions, the topology processor may be ticked multiple times
      verify(sut.topologyProcessor, atLeastOnce).apply(
        isEq(sc),
        isEq(SequencedTime(ts)),
        any[Traced[List[DefaultOpenEnvelope]]],
      )
      succeed
    }

    def checkTickRequestTracker(
        sut: Fixture,
        sc: SequencerCounter = SequencerCounter(0),
        ts: CantonTimestamp = CantonTimestamp.Epoch,
    ): Assertion = {
      verify(sut.requestTracker).tick(isEq(sc), isEq(ts))(anyTraceContext)
      succeed
    }

    def checkTickRecordOrderPublisher(
        sut: Fixture,
        sc: SequencerCounter,
        ts: CantonTimestamp,
    ): Assertion = {
      verify(sut.recordOrderPublisher).tick(
        argThat[SequencedUpdate](_.recordTime == ts),
        argThat[SequencerCounter](_ == sc),
        argThat[Option[RequestCounter]](_.isEmpty),
      )(anyTraceContext)
      succeed
    }

    def checkObserveSequencing(
        sut: Fixture,
        expected: Map[MessageId, SequencedSubmission],
    ): Assertion = {
      verify(sut.inFlightSubmissionSynchronizerTracker).observeSequencing(isEq(expected))(
        anyTraceContext
      )
      succeed
    }

    def checkObserveDeliverError(sut: Fixture, expected: DeliverError): Assertion = {
      verify(sut.inFlightSubmissionSynchronizerTracker).observeDeliverError(isEq(expected))(
        anyTraceContext
      )
      succeed
    }

    def checkTicks(
        sut: Fixture,
        sc: SequencerCounter = SequencerCounter(0),
        ts: CantonTimestamp = CantonTimestamp.Epoch,
    ): Assertion = {
      checkTickTopologyProcessor(sut, sc, ts)
      checkTickRequestTracker(sut, sc, ts)
      checkTickRecordOrderPublisher(sut, sc, ts)
    }

    def checkProcessRequest[VT <: ViewType](
        processor: RequestProcessor[VT, SequencedEventUpdate],
        ts: CantonTimestamp,
        rc: RequestCounter,
        sc: SequencerCounter,
    ): Assertion = {
      verify(processor).processRequest(
        isEq(ts),
        isEq(rc),
        isEq(sc),
        any[RequestAndRootHashMessage[OpenEnvelope[EncryptedViewMessage[VT]]]],
        any[PublishUpdateViaRecordOrderPublisher[SequencedEventUpdate]],
        any[NonNegativeLong],
      )(anyTraceContext)
      succeed
    }

    def checkNotProcessRequest[VT <: ViewType](
        processor: RequestProcessor[VT, SequencedEventUpdate]
    ): Assertion = {
      verify(processor, never).processRequest(
        any[CantonTimestamp],
        any[RequestCounter],
        any[SequencerCounter],
        any[RequestAndRootHashMessage[OpenEnvelope[EncryptedViewMessage[VT]]]],
        any[PublishUpdateViaRecordOrderPublisher[SequencedEventUpdate]],
        any[NonNegativeLong],
      )(anyTraceContext)
      succeed
    }

    def checkProcessResult(processor: AnyProcessor): Assertion = {
      verify(processor).processResult(
        any[SequencerCounter],
        any[CantonTimestamp],
        any[OpenEnvelope[SignedProtocolMessage[ConfirmationResultMessage]]],
      )(anyTraceContext)
      succeed
    }

    def signAddCounterAndTrace(
        counter: SequencerCounter,
        event: RawProtocolEvent,
    ): Traced[Seq[WithOpeningErrors[PossiblyIgnoredProtocolEvent]]] =
      Traced(Seq(NoOpeningErrors(OrdinarySequencedEvent(counter, signEvent(event))(traceContext))))

    def handle(sut: Fixture, counter: SequencerCounter, event: RawProtocolEvent)(
        checks: => Assertion
    ): Future[Assertion] =
      for {
        _ <- sut.messageDispatcher
          .handleAll(signAddCounterAndTrace(counter, event))
          .flatMap(_.unwrap)
          .onShutdown(
            fail(s"Encountered shutdown while handling $event with sequencer counter $counter")
          )
      } yield {
        checks
      }

    "handling a deliver event" should {
      "call the transaction processor after having informed the identity processor and tick the request tracker" in {
        val sut = mk()
        val sc = SequencerCounter(1)
        val ts = CantonTimestamp.Epoch
        val prefix = TimeProof.timeEventMessageIdPrefix
        val deliver = SequencerTestUtils.mockDeliver(
          timestamp = ts,
          synchronizerId = psid,
          messageId = Some(MessageId.tryCreate(s"$prefix testing")),
        )
        // Check that we're calling the topology manager before we're publishing the deliver event and ticking the
        // request tracker
        when(sut.requestTracker.tick(any[SequencerCounter], any[CantonTimestamp])(anyTraceContext))
          .thenAnswer {
            checkTickTopologyProcessor(sut, sc, ts).discard
          }

        handle(sut, sc, deliver) {
          checkTicks(sut, sc, ts)
        }.futureValue
      }

      "call the topology processor before calling the traffic control processor" in {
        val sut = mk()
        val sc = SequencerCounter(1)
        val ts = CantonTimestamp.Epoch

        val event =
          mkDeliver(
            Batch.of(testedProtocolVersion, setTrafficPurchasedMsg -> Recipients.cc(participantId)),
            ts,
          )

        when(
          sut.trafficProcessor.processSetTrafficPurchasedEnvelopes(
            any[CantonTimestamp],
            any[Seq[DefaultOpenEnvelope]],
          )(anyTraceContext)
        ).thenAnswer {
          checkTickTopologyProcessor(sut, sc, ts).discard
          FutureUnlessShutdown.unit
        }

        handle(sut, sc, event) {
          verify(sut.trafficProcessor).processSetTrafficPurchasedEnvelopes(
            isEq(ts),
            any[Seq[DefaultOpenEnvelope]],
          )(anyTraceContext)
          succeed
        }.futureValue
      }
    }

    "topology transactions" should {
      "be passed to the transaction processor" in {
        val sut = mk()
        val sc = SequencerCounter(1)
        val ts = CantonTimestamp.ofEpochSecond(1)
        val event =
          mkDeliver(Batch.of(testedProtocolVersion, idTx -> Recipients.cc(participantId)), ts)
        handle(sut, sc, event) {
          checkTicks(sut, sc, ts)
        }.futureValue
      }
    }

    "legacy ACS commitments" should {
      "be passed to the ACS commitment processor" in {
        val sut = mk()
        val sc = SequencerCounter(2)
        val ts = CantonTimestamp.ofEpochSecond(2)
        val event = mkDeliver(
          Batch.of(testedProtocolVersion, legacyCommitment -> Recipients.cc(participantId)),
          ts,
        )
        handle(sut, sc, event) {
          verify(sut.legacyAcsCommitmentProcessor)
            .apply(
              isEq(ts),
              any[Traced[List[OpenEnvelope[SignedProtocolMessage[LegacyAcsCommitment]]]]],
            )
          checkTicks(sut, sc, ts)
        }
      }.futureValue
    }

    "ACS commitments" should {
      "be passed to the ACS commitment validator" in {
        val sut = mk()
        val sc = SequencerCounter(2)
        val ts = CantonTimestamp.ofEpochSecond(2)
        val event = mkDeliver(
          Batch.of(testedProtocolVersion, commitment -> Recipients.cc(participantId)),
          ts,
        )
        handle(sut, sc, event) {
          verify(sut.acsCommitmentValidator)
            .validateAndPublish(
              isEq(ts),
              any[NonEmpty[Seq[OpenEnvelope[AcsCommitmentProtocolMessage]]]],
              any[PublishUpdateViaRecordOrderPublisher[ReceivedAcsCommitment]],
            )(anyTraceContext)
          checkTicks(sut, sc, ts)
        }
      }.futureValue
    }

    "synchronous shutdown propagates" in {
      val sut = mk()
      val sc = SequencerCounter(3)
      val ts = CantonTimestamp.ofEpochSecond(3)

      // Overwrite the mocked identity processor so that it aborts synchronously
      when(
        sut.topologyProcessor
          .apply(
            any[SequencerCounter],
            any[SequencedTime],
            any[Traced[List[DefaultOpenEnvelope]]],
          )
      )
        .thenReturn(HandlerResult.synchronous(FutureUnlessShutdown.abortedDueToShutdown))
      when(
        sut.legacyAcsCommitmentProcessor.apply(
          any[CantonTimestamp],
          any[Traced[List[OpenEnvelope[SignedProtocolMessage[LegacyAcsCommitment]]]]],
        )
      )
        .thenReturn(HandlerResult.done)

      val event = mkDeliver(
        Batch.of[ProtocolMessage](testedProtocolVersion, idTx -> Recipients.cc(participantId)),
        ts,
      )

      val result =
        sut.messageDispatcher.handleAll(signAddCounterAndTrace(sc, event)).unwrap.futureValue

      result shouldBe UnlessShutdown.AbortedDueToShutdown
      verify(sut.legacyAcsCommitmentProcessor, never)
        .apply(
          any[CantonTimestamp],
          any[Traced[List[OpenEnvelope[SignedProtocolMessage[LegacyAcsCommitment]]]]],
        )
      succeed
    }

    "asynchronous shutdown propagates" in {
      val sut = mk()
      val sc = SequencerCounter(3)
      val ts = CantonTimestamp.ofEpochSecond(3)

      // Overwrite the mocked identity processor so that it aborts asynchronously
      when(
        sut.topologyProcessor
          .apply(
            any[SequencerCounter],
            any[SequencedTime],
            any[Traced[List[DefaultOpenEnvelope]]],
          )
      )
        .thenReturn(HandlerResult.asynchronous(FutureUnlessShutdown.abortedDueToShutdown))

      val event = mkDeliver(
        Batch.of[ProtocolMessage](testedProtocolVersion, idTx -> Recipients.cc(participantId)),
        ts,
      )

      val result =
        sut.messageDispatcher.handleAll(signAddCounterAndTrace(sc, event)).unwrap.futureValue
      val abort = result.traverse(_.unwrap).unwrap.futureValue

      abort.flatten shouldBe UnlessShutdown.AbortedDueToShutdown
      // Since the shutdown happened asynchronously, we cannot enforce whether the other handlers are called.

    }

    "complain about unknown view types in a request" in {
      val sut = mk(initRc = RequestCounter(-12))

      val encryptedUnknownTestViewMessage =
        EncryptedViewMessageUtils.exampleEncryptedSingleView(UnknownTestViewType)(
          submittingParticipantSignature = None,
          viewHash = ViewHash(TestHash.digest(9002)),
          viewEncryptionKeyRandomness = sessionKeyMapTest,
          encryptedViewBytes = ByteString.EMPTY,
          synchronizerId = psid,
          viewEncryptionScheme = SymmetricKeyScheme.Aes128Gcm,
          protocolVersion = testedProtocolVersion,
        )

      val rootHashMessage =
        RootHashMessage(
          rootHash(1),
          psid,
          UnknownTestViewType,
          testTopologyTimestamp,
          SerializedRootHashMessagePayload.empty,
          testedProtocolVersion,
        )
      val event = mkDeliver(
        Batch.of[ProtocolMessage](
          testedProtocolVersion,
          encryptedUnknownTestViewMessage -> Recipients.cc(participantId),
          rootHashMessage -> Recipients.cc(MemberRecipient(participantId), mediatorGroup),
        ),
        CantonTimestamp.ofEpochSecond(11),
      )

      val error = loggerFactory
        .assertLogs(
          sut.messageDispatcher
            .handleAll(signAddCounterAndTrace(SequencerCounter(11), event))
            .failed,
          loggerFactory.checkLogsInternalError[IllegalArgumentException](
            _.getMessage should include(show"No processor for view type $UnknownTestViewType")
          ),
          _.errorMessage should include("event processing failed."),
        )
        .futureValueUS

      error shouldBe a[IllegalArgumentException]
      error.getMessage should include(show"No processor for view type $UnknownTestViewType")
    }

    "complain about unknown view types in a result" in {
      val sut = mk(initRc = RequestCounter(-11))
      val unknownTestMediatorResult =
        SignedProtocolMessage.from(
          ConfirmationResultMessage.create(
            psid,
            UnknownTestViewType,
            requestId,
            TestHash.dummyRootHash,
            Verdict.Approve.create(testedProtocolVersion),
            testedProtocolVersion,
          ),
          testedProtocolVersion,
          dummySignature,
        )
      val event =
        mkDeliver(
          Batch.of[ProtocolMessage](
            testedProtocolVersion,
            unknownTestMediatorResult -> Recipients.cc(participantId),
          ),
          CantonTimestamp.ofEpochSecond(11),
        )

      val error = loggerFactory
        .assertLogs(
          sut.messageDispatcher
            .handleAll(signAddCounterAndTrace(SequencerCounter(12), event))
            .failed,
          loggerFactory.checkLogsInternalError[IllegalArgumentException](
            _.getMessage should include(show"No processor for view type $UnknownTestViewType")
          ),
          _.errorMessage should include("processing failed"),
        )
        .futureValueUS

      error shouldBe a[IllegalArgumentException]
      error.getMessage should include(show"No processor for view type $UnknownTestViewType")

    }

    "ignore protocol messages for foreign synchronizers" in {
      val sut = mk()
      val sc = SequencerCounter(1)
      val ts = CantonTimestamp.ofEpochSecond(1)
      val txForeignSynchronizer = TopologyTransactionsBroadcast(
        SynchronizerId.tryFromString("foo::bar").toPhysical,
        List(factory.ns1k1_k1),
        testedProtocolVersion,
      )
      val event =
        mkDeliver(
          Batch.of(testedProtocolVersion, txForeignSynchronizer -> Recipients.cc(participantId)),
          ts,
        )

      loggerFactory.assertLoggedWarningsAndErrorsSeq(
        handle(sut, sc, event) {
          verify(sut.topologyProcessor, atLeastOnce).apply(
            isEq(sc),
            isEq(SequencedTime(ts)),
            isEq(Traced(List.empty)),
          )

          checkTicks(sut, sc, ts)
        }.futureValue,
        logEntries => {
          logEntries should not be empty
          forEvery(logEntries) {
            _.warningMessage should include("Received messages with wrong synchronizer ids")
          }
        },
      )
    }

    def request(
        view: EncryptedViewMessage[ViewType],
        processor: ProcessorOfFixture,
        wrongView: EncryptedViewMessage[ViewType],
    ): Unit = {
      val viewType = view.viewType
      val wrongViewType = wrongView.viewType

      s"be passed to the $viewType processor" in {
        val initRc = RequestCounter(2)
        val sut = mk(initRc = initRc)
        val sc = SequencerCounter(2)
        val ts = CantonTimestamp.ofEpochSecond(2)
        val rootHashMessage =
          RootHashMessage(
            rootHash(1),
            psid,
            viewType,
            testTopologyTimestamp,
            SerializedRootHashMessagePayload.empty,
            testedProtocolVersion,
          )
        val event =
          mkDeliver(
            Batch.of[ProtocolMessage](
              testedProtocolVersion,
              view -> Recipients.cc(participantId),
              rootHashMessage -> Recipients.cc(MemberRecipient(participantId), mediatorGroup),
            ),
            ts,
          )
        handle(sut, sc, event) {
          checkProcessRequest(processor(sut), ts, initRc, sc)
          checkTickTopologyProcessor(sut, sc, ts)
          checkTickRequestTracker(sut, sc, ts)
          sut.requestCounterAllocator.peek shouldBe initRc + 1
        }.futureValue
      }

      "expect a valid root hash message" in {
        val rootHashMessage =
          RootHashMessage(
            rootHash(1),
            psid,
            viewType,
            testTopologyTimestamp,
            SerializedRootHashMessagePayload.empty,
            testedProtocolVersion,
          )
        // Batch -> expected alarms -> expected reaction
        val badBatches = List(
          Batch.of[ProtocolMessage](testedProtocolVersion, view -> Recipients.cc(participantId)) ->
            Seq("No valid root hash message in batch") -> DoNotExpectMediatorResult,
          Batch.of[ProtocolMessage](
            testedProtocolVersion,
            view -> Recipients.cc(participantId),
            rootHashMessage -> Recipients.cc(participantId),
          ) -> Seq(
            "Received root hash messages that were not sent to a mediator",
            "No valid root hash message in batch",
          ) -> DoNotExpectMediatorResult,
          Batch.of[ProtocolMessage](
            testedProtocolVersion,
            view -> Recipients.cc(participantId),
            rootHashMessage -> Recipients.cc(
              MemberRecipient(participantId),
              MemberRecipient(otherParticipant),
              mediatorGroup2,
            ),
            rootHashMessage -> Recipients.cc(MemberRecipient(participantId), mediatorGroup2),
          ) -> Seq(
            "Multiple root hash messages in batch"
          ) -> ExpectMalformedMediatorConfirmationRequestResult,
          Batch.of[ProtocolMessage](
            testedProtocolVersion,
            view -> Recipients.cc(participantId),
            rootHashMessage
              .copy(viewType = wrongViewType) -> Recipients
              .cc(MemberRecipient(participantId), mediatorGroup),
          ) -> Seq(
            show"Received no encrypted view message of type $wrongViewType",
            show"Expected view type $wrongViewType, but received view types $viewType",
          ) -> SendMalformedAndExpectMediatorResult(
            rootHashMessage.rootHash,
            mediatorGroup,
            show"Received no encrypted view message of type $wrongViewType",
          ),
          Batch.of[ProtocolMessage](
            testedProtocolVersion,
            rootHashMessage -> Recipients.cc(MemberRecipient(participantId), mediatorGroup),
          ) -> Seq(
            show"Received no encrypted view message of type $viewType"
          ) -> SendMalformedAndExpectMediatorResult(
            rootHashMessage.rootHash,
            mediatorGroup,
            show"Received no encrypted view message of type $viewType",
          ),
          Batch.of[ProtocolMessage](
            testedProtocolVersion,
            wrongView -> Recipients.cc(participantId),
            rootHashMessage -> Recipients.cc(MemberRecipient(participantId), mediatorGroup),
          ) -> Seq(
            show"Expected view type $viewType, but received view types $wrongViewType",
            show"Received no encrypted view message of type $viewType",
          ) -> SendMalformedAndExpectMediatorResult(
            rootHashMessage.rootHash,
            mediatorGroup,
            show"Received no encrypted view message of type $viewType",
          ),
        )

        // sequentially process the test cases so that the log messages don't interfere
        forAll(badBatches.zipWithIndex) { case (((batch, alarms), reaction), index) =>
          val initRc = RequestCounter(index)
          val sut = mk(initRc = initRc)
          val sc = SequencerCounter(index)
          val ts = CantonTimestamp.ofEpochSecond(index.toLong)
          withClueF(s"at batch $index:") {
            loggerFactory.assertLogsUnordered(
              handle(sut, sc, mkDeliver(batch, ts)) {
                // never tick the request counter
                sut.requestCounterAllocator.peek shouldBe initRc
                checkNotProcessRequest(processor(sut))
                reaction match {
                  case DoNotExpectMediatorResult => checkTicks(sut, sc, ts)
                  case ExpectMalformedMediatorConfirmationRequestResult => checkTicks(sut, sc, ts)
                  case SendMalformedAndExpectMediatorResult(rootHash, mediatorId, reason) =>
                    verify(sut.badRootHashMessagesRequestProcessor)
                      .sendRejectionAndTerminate(
                        eqTo(ts),
                        eqTo(rootHash),
                        eqTo(mediatorId),
                        eqTo(
                          LocalRejectError.MalformedRejects.BadRootHashMessages
                            .Reject(reason)
                        ),
                      )(anyTraceContext)
                    checkTickTopologyProcessor(sut, sc, ts)
                    checkTickRequestTracker(sut, sc, ts)
                }
                succeed
              },
              alarms.map(alarm =>
                (entry: LogEntry) => {
                  entry.shouldBeCantonErrorCode(SyncServiceAlarm)
                  entry.warningMessage should include(alarm)
                }
              )*
            )
          }.futureValue
        }
      }

      "crash upon root hash messages for multiple mediators" in {
        val rootHashMessage =
          RootHashMessage(
            rootHash(1),
            psid,
            viewType,
            testTopologyTimestamp,
            SerializedRootHashMessagePayload.empty,
            testedProtocolVersion,
          )
        val fatalBatches = List(
          Batch.of[ProtocolMessage](
            testedProtocolVersion,
            view -> Recipients.cc(participantId),
            rootHashMessage -> Recipients.cc(MemberRecipient(participantId), mediatorGroup),
            rootHashMessage -> Recipients.cc(MemberRecipient(participantId), mediatorGroup2),
          ),
          Batch.of[ProtocolMessage](
            testedProtocolVersion,
            view -> Recipients.cc(participantId),
            rootHashMessage -> Recipients
              .cc(MemberRecipient(participantId), mediatorGroup, mediatorGroup2),
          ),
          Batch.of[ProtocolMessage](
            testedProtocolVersion,
            view -> Recipients.cc(participantId),
            rootHashMessage -> Recipients.recipientGroups(
              NonEmpty.mk(
                Seq,
                NonEmpty.mk(Set, MemberRecipient(participantId), mediatorGroup),
                NonEmpty.mk(Set, MemberRecipient(participantId), mediatorGroup2),
              )
            ),
          ),
        )

        // sequentially process the test cases so that the log messages don't interfere
        MonadUtil
          .sequentialTraverse_(fatalBatches.zipWithIndex) { case (batch, index) =>
            val initRc = RequestCounter(index.toLong)
            val sut = mk(initRc = initRc)
            val sc = SequencerCounter(index.toLong)
            val ts = CantonTimestamp.ofEpochSecond(index.toLong)
            withClueF(s"at batch $index") {
              loggerFactory.assertThrowsAndLogsAsync[IllegalArgumentException](
                handle(sut, sc, mkDeliver(batch, ts))(succeed),
                _.getMessage should include(
                  "Received batch with encrypted views and root hash messages addressed to multiple mediators"
                ),
                _.errorMessage should include(ErrorUtil.internalErrorMessage),
                _.errorMessage should include("event processing failed."),
              )
            }
          }
          .futureValue
      }

      "not get confused about additional envelopes" in {
        val rootHashMessage =
          RootHashMessage(
            rootHash(1),
            psid,
            viewType,
            testTopologyTimestamp,
            SerializedRootHashMessagePayload.empty,
            testedProtocolVersion,
          )

        val goodBatches = List(
          Batch.of[ProtocolMessage](
            testedProtocolVersion,
            view -> Recipients.cc(participantId),
            rootHashMessage -> Recipients.cc(MemberRecipient(participantId), mediatorGroup),
            legacyCommitment -> Recipients.cc(participantId),
          ) -> Seq()
        )

        val badBatches = List(
          Batch.of[ProtocolMessage](
            testedProtocolVersion,
            view -> Recipients.cc(participantId),
            rootHashMessage -> Recipients.cc(participantId),
            rootHashMessage -> Recipients.cc(MemberRecipient(participantId), mediatorGroup),
          ) -> Seq("Received root hash messages that were not sent to a mediator"),
          Batch.of[ProtocolMessage](
            testedProtocolVersion,
            view -> Recipients.cc(participantId),
            rootHashMessage -> Recipients.cc(MemberRecipient(participantId), mediatorGroup),
            wrongView -> Recipients.cc(participantId),
          ) -> Seq(show"Expected view type $viewType, but received view types $wrongViewType"),
          Batch.of[ProtocolMessage](
            testedProtocolVersion,
            view -> Recipients.cc(participantId),
            rootHashMessage -> Recipients.cc(MemberRecipient(participantId), mediatorGroup),
            MalformedMediatorConfirmationRequestResult -> Recipients.cc(participantId),
          ) -> Seq(
            show"Received unexpected ${MalformedMediatorConfirmationRequestResult.message.viewType} for ${MalformedMediatorConfirmationRequestResult.message.requestId}"
          ),
          Batch.of[ProtocolMessage](
            testedProtocolVersion,
            view -> Recipients.cc(participantId),
            rootHashMessage -> Recipients
              .cc(MemberRecipient(participantId), MemberRecipient(otherParticipant), mediatorGroup2),
          ) -> Seq(
            "The root hash message has invalid recipient groups."
          ),
          Batch.of[ProtocolMessage](
            testedProtocolVersion,
            view -> Recipients.cc(participantId),
            rootHashMessage -> Recipients.cc(MemberRecipient(participantId), mediatorGroup),
            commitment -> Recipients.cc(participantId),
          ) -> Seq(
            s"Received ACS commitment envelopes bundled up with a root hash message at ${CantonTimestamp
                .ofEpochSecond(5)}. Discarding the ACS commitment envelopes. Purported senders: ${DefaultTestIdentities.participant4.toLf}"
          ),
        )

        val batchesToTest = goodBatches ++ badBatches

        // sequentially process the test cases so that the log messages don't interfere
        MonadUtil
          .sequentialTraverse_(batchesToTest.zipWithIndex) { case ((batch, alarms), index) =>
            val initRc = RequestCounter(index)
            val sut = mk(initRc = initRc)
            val sc = SequencerCounter(index)
            val ts = CantonTimestamp.ofEpochSecond(index.toLong)
            withClueF(s"at batch $index") {
              loggerFactory.assertLogsUnordered(
                handle(sut, sc, mkDeliver(batch, ts)) {
                  checkProcessRequest(processor(sut), ts, initRc, sc)
                  checkTickTopologyProcessor(sut, sc, ts)
                  checkTickRequestTracker(sut, sc, ts)
                  // do tick the request counter
                  sut.requestCounterAllocator.peek shouldBe initRc + 1
                },
                alarms.map(alarm =>
                  (_: LogEntry).shouldBeCantonError(SyncServiceAlarm, _ should include(alarm))
                )*
              )
            }
          }
          .futureValue
      }

      "be skipped if they precede the clean replay starting point" in {
        val initRc = RequestCounter(2)
        val initSc = SequencerCounter(50)
        val sut = mk(initRc = initRc, cleanReplaySequencerCounter = initSc)
        val sc = initSc - 1L
        val ts = CantonTimestamp.ofEpochSecond(2)
        val rootHashMessage =
          RootHashMessage(
            rootHash(1),
            psid,
            viewType,
            testTopologyTimestamp,
            SerializedRootHashMessagePayload.empty,
            testedProtocolVersion,
          )
        val event =
          mkDeliver(
            Batch.of[ProtocolMessage](
              testedProtocolVersion,
              view -> Recipients.cc(participantId),
              rootHashMessage -> Recipients.cc(MemberRecipient(participantId), mediatorGroup),
            ),
            ts,
          )
        handle(sut, sc, event) {
          checkNotProcessRequest(processor(sut))
          checkTickTopologyProcessor(sut, sc, ts)
          checkTickRequestTracker(sut, sc, ts)
          sut.requestCounterAllocator.peek shouldBe initRc
        }.futureValue
      }
    }

    "Test requests" should {
      behave like request(encryptedTestViewMessage, _.testProcessor, encryptedOtherTestViewMessage)
    }

    "Other test requests" should {
      behave like request(
        encryptedOtherTestViewMessage,
        _.otherTestProcessor,
        encryptedTestViewMessage,
      )
    }

    "Confirmation results" should {
      "be sent to the right processor" in {
        def check(result: ProtocolMessage, processor: ProcessorOfFixture): Future[Assertion] = {
          val sut = mk()
          val batch = Batch.of(testedProtocolVersion, result -> Recipients.cc(participantId))
          handle(sut, SequencerCounter.Genesis, mkDeliver(batch)) {
            checkTickTopologyProcessor(sut)
            checkTickRequestTracker(sut)
            checkProcessResult(processor(sut))
          }
        }

        (for {
          _ <- check(testMediatorResult, _.testProcessor)
          _ <- check(otherTestMediatorResult, _.otherTestProcessor)
        } yield succeed).futureValue
      }

      "come one at a time" in {
        val batch = Batch.of[ProtocolMessage](
          testedProtocolVersion,
          testMediatorResult -> Recipients.cc(participantId),
          otherTestMediatorResult -> Recipients.cc(participantId),
        )
        val sut = mk()
        loggerFactory
          .assertLogsUnordered(
            handle(sut, SequencerCounter.Genesis, mkDeliver(batch)) {
              checkTicks(sut)
            },
            _.warningMessage should include(
              show"Received unexpected ${RequestKind(TestViewType, FutureUnlessShutdown.failed(new Exception), () => ???)} for $requestId"
            ),
            _.warningMessage should include(
              show"Received unexpected ${RequestKind(OtherTestViewType, FutureUnlessShutdown.failed(new Exception), () => ???)} for $requestId"
            ),
          )
          .futureValue
      }

      "not be confused by results for foreign synchronizers" in {
        // Regression test: the dispatcher filters out envelopes for foreign synchronizers before
        // deciding that a batch contains a single result. The processor must be handed that
        // single result.
        val foreignMediatorResult = SignedProtocolMessage.from(
          testMediatorResult.typedMessage.content.copy(
            synchronizerId = SynchronizerId.tryFromString("foo::bar").toPhysical
          ),
          testedProtocolVersion,
          dummySignature,
        )
        val batch = Batch.of[ProtocolMessage](
          testedProtocolVersion,
          testMediatorResult -> Recipients.cc(participantId),
          foreignMediatorResult -> Recipients.cc(participantId),
        )
        val sut = mk()

        loggerFactory.assertLoggedWarningsAndErrorsSeq(
          handle(sut, SequencerCounter.Genesis, mkDeliver(batch)) {
            checkTicks(sut)

            @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
            val envelopeCaptor = ArgumentCaptor
              .forClass(classOf[OpenEnvelope[?]])
              .asInstanceOf[ArgumentCaptor[
                OpenEnvelope[SignedProtocolMessage[ConfirmationResultMessage]]
              ]]
            verify(sut.testProcessor).processResult(
              isEq(SequencerCounter.Genesis),
              isEq(CantonTimestamp.Epoch),
              envelopeCaptor.capture(),
            )(anyTraceContext)

            envelopeCaptor.getValue.protocolMessage shouldBe testMediatorResult
          }.futureValue,
          logEntries => {
            logEntries should not be empty
            forEvery(logEntries) {
              _.warningMessage should include("Received messages with wrong synchronizer ids")
            }
          },
        )
      }
    }

    "receipts and deliver errors" should {
      "trigger in-flight submission tracking" in {
        val sut = mk()
        val messageId1 = MessageId.fromUuid(new UUID(0, 1))
        val messageId2 = MessageId.fromUuid(new UUID(0, 2))
        val messageId3 = MessageId.fromUuid(new UUID(0, 3))

        val dummyBatch = Batch.of(
          testedProtocolVersion,
          MalformedMediatorConfirmationRequestResult -> Recipients.cc(participantId),
        )
        val consumedCost = NonNegativeLong.tryCreate(12453)
        val trafficReceipt = TrafficReceipt(
          consumedCost = consumedCost,
          extraTrafficConsumed = NonNegativeLong.zero,
          baseTrafficRemainder = NonNegativeLong.zero,
        )
        val deliver1 = SequencerCounter(0) ->
          mkDeliver(dummyBatch, CantonTimestamp.Epoch, messageId1.some)
        val deliver2 = SequencerCounter(1) -> mkDeliver(
          dummyBatch,
          CantonTimestamp.ofEpochSecond(1),
          messageId2.some,
        )
        val deliver3 =
          SequencerCounter(2) -> mkDeliver(dummyBatch, CantonTimestamp.ofEpochSecond(2))
        val deliverError4 = SequencerCounter(3) -> DeliverError.create(
          None,
          CantonTimestamp.ofEpochSecond(3),
          psid,
          messageId3,
          SequencerErrors.SubmissionRequestRefused("invalid batch"),
          Some(trafficReceipt),
          testedProtocolVersion,
        )

        val sequencedEvents = Seq(deliver1, deliver2, deliver3, deliverError4).map {
          case (counter, event) =>
            NoOpeningErrors(OrdinarySequencedEvent(counter, signEvent(event))(traceContext))
        }

        sut.messageDispatcher
          .handleAll(Traced(sequencedEvents))
          .onShutdown(fail("Encountered shutdown while handling batch of sequenced events"))
          .futureValue
          .discard

        checkObserveSequencing(
          sut,
          Map(
            messageId1 -> SequencedSubmission(CantonTimestamp.Epoch),
            messageId2 -> SequencedSubmission(CantonTimestamp.ofEpochSecond(1)),
          ),
        )
        checkObserveDeliverError(sut, deliverError4._2)

      }

      "handle duplicate messageIds properly" in {
        val sut = mk()
        val messageId1 = MessageId.fromUuid(new UUID(0, 1))
        val messageId2 = MessageId.fromUuid(new UUID(0, 2))

        val dummyBatch = Batch.of(
          testedProtocolVersion,
          MalformedMediatorConfirmationRequestResult -> Recipients.cc(participantId),
        )
        val deliver1 = SequencerCounter(0) -> mkDeliver(
          dummyBatch,
          CantonTimestamp.Epoch,
          messageId1.some,
        )
        val deliver2 = SequencerCounter(1) -> mkDeliver(
          dummyBatch,
          CantonTimestamp.ofEpochSecond(1),
          messageId2.some,
        )

        // Same messageId as `deliver1` but sequenced later
        val deliver3 = SequencerCounter(2) -> mkDeliver(
          dummyBatch,
          CantonTimestamp.ofEpochSecond(2),
          messageId1.some,
        )

        val sequencedEvents = Seq(deliver1, deliver2, deliver3).map { case (counter, event) =>
          NoOpeningErrors(OrdinarySequencedEvent(counter, signEvent(event))(traceContext))
        }

        loggerFactory
          .assertLogs(
            sut.messageDispatcher
              .handleAll(Traced(sequencedEvents))
              .onShutdown(fail("Encountered shutdown while handling batch of sequenced events")),
            _.warningMessage should include("Ignoring duplicate"),
          )
          .futureValue
          .discard

        checkObserveSequencing(
          sut,
          Map(
            messageId1 -> SequencedSubmission(CantonTimestamp.Epoch),
            messageId2 -> SequencedSubmission(CantonTimestamp.ofEpochSecond(1)),
          ),
        )

      }
    }

    "multiple strands of envelopes" should {
      "be processed correctly and tick all trackers" in {
        val sut = mk()

        val viewType = encryptedTestViewMessage.viewType
        val rootHashMessage = RootHashMessage(
          rootHash(1),
          psid,
          viewType,
          testTopologyTimestamp,
          SerializedRootHashMessagePayload.empty,
          testedProtocolVersion,
        )

        val envelopes = Seq[(ProtocolMessage, Recipients)](
          idTx -> Recipients.cc(TopologyBroadcastAddress.recipient),
          legacyCommitment -> Recipients.cc(participantId),
          commitment -> Recipients.cc(participantId),
          MalformedMediatorConfirmationRequestResult -> Recipients.cc(participantId),
          testMediatorResult -> Recipients.cc(participantId),
          setTrafficPurchasedMsg -> Recipients.cc(participantId),
          encryptedTestViewMessage -> Recipients.cc(participantId),
          rootHashMessage -> Recipients.cc(MemberRecipient(participantId), mediatorGroup),
        )

        def allSubsequences[A](xs: Seq[A]): Seq[Seq[A]] =
          NonEmpty.from(xs) match {
            case None => Seq(Seq.empty)
            case Some(xsNE) =>
              val tailSubsequences = allSubsequences(xsNE.tail1)
              tailSubsequences ++ tailSubsequences.map(xsNE.head1 +: _)
          }

        val allEnvelopeSubsets = allSubsequences(envelopes).zipWithIndex.map { case (batch, idx) =>
          val sc = SequencerCounter(idx.toLong)
          val ts = CantonTimestamp.ofEpochSecond(idx.toLong)
          val event = mkDeliver(Batch.of[ProtocolMessage](testedProtocolVersion, batch*), ts)
          val signed = signEvent(event)
          NoOpeningErrors(OrdinarySequencedEvent(sc, signed)(traceContext))
        }

        loggerFactory.assertLoggedWarningsAndErrorsSeq(
          for {
            asyncF <- sut.messageDispatcher.handleAll(Traced(allEnvelopeSubsets))
            _ <- asyncF.unwrap
          } yield {
            forAll(allEnvelopeSubsets.indices.toSeq) { idx =>
              val sc = SequencerCounter(idx.toLong)
              val ts = CantonTimestamp.ofEpochSecond(idx.toLong)
              checkTicks(sut, sc, ts)
            }
          },
          LogEntry.assertLogSeq(
            Seq(
              (
                _.warningMessage should include("Received no encrypted view message of type"),
                "missing view message",
              ),
              (
                _.warningMessage should include("No valid root hash message in batch "),
                "missing root hash message",
              ),
              (
                _.warningMessage should include(show"Received unexpected $viewType for "),
                "unexpected view message",
              ),
              (
                _.warningMessage should include(
                  "Invalid batch containing both a request and topology transaction"
                ),
                "mixed request and topology",
              ),
            ),
            Seq.empty,
          ),
        )
      }
    }
  }
}

private[protocol] object MessageDispatcherTest {

  final case class DisabledReassignmentTestData[A <: ViewType](
      inOut: String,
      viewType: ViewType.ReassignmentViewType,
      view: EncryptedView[A],
  )

  // The message dispatcher only sees encrypted view trees, so there's no point in implementing the methods.
  sealed trait MockViewTree extends ViewTree with HasToByteString

  trait AbstractTestViewType extends ViewTypeTest {
    override type View = MockViewTree

    override def toProtoEnum: protocolv30.ViewType =
      throw new UnsupportedOperationException(
        s"${this.getClass.getSimpleName} cannot be serialized"
      )
  }

  case object TestViewType extends AbstractTestViewType
  type TestViewType = TestViewType.type

  case object OtherTestViewType extends AbstractTestViewType
  type OtherTestViewType = OtherTestViewType.type

  case object UnknownTestViewType extends AbstractTestViewType
  type UnknownTestViewType = OtherTestViewType.type

}
