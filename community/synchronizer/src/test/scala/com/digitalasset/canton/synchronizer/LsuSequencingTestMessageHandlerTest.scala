// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer

import cats.data.EitherT
import cats.syntax.option.*
import com.daml.metrics.api.testing.InMemoryMetricsFactory
import com.daml.metrics.api.{HistogramInventory, MetricName, MetricsContext}
import com.digitalasset.canton.config.DefaultProcessingTimeouts
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveInt}
import com.digitalasset.canton.crypto.provider.symbolic.SymbolicCrypto
import com.digitalasset.canton.crypto.verifier.SyncCryptoVerifier
import com.digitalasset.canton.crypto.{
  Hash,
  HashPurpose,
  Signature,
  SignatureCheckError,
  SigningKeyUsage,
  SynchronizerCryptoClient,
  SynchronizerSnapshotSyncCryptoApi,
  TestSignatures,
}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.protocol.TestSynchronizerParameters
import com.digitalasset.canton.protocol.messages.{
  LsuSequencingTestMessage,
  LsuSequencingTestMessageContent,
}
import com.digitalasset.canton.sequencing.WithCounter
import com.digitalasset.canton.sequencing.client.SendAsyncClientError.ErrorCode
import com.digitalasset.canton.sequencing.client.{RequestSigner, SendAsyncClientError}
import com.digitalasset.canton.sequencing.protocol.{
  Batch,
  Deliver,
  MediatorGroupRecipient,
  MessageId,
  OpenEnvelope,
  Recipients,
  SignedContent,
}
import com.digitalasset.canton.serialization.HasCryptographicEvidence
import com.digitalasset.canton.synchronizer.metrics.{MediatorHistograms, MediatorMetrics}
import com.digitalasset.canton.topology.client.{SynchronizerTopologyClient, TopologySnapshot}
import com.digitalasset.canton.topology.{
  DefaultTestIdentities,
  MediatorId,
  Member,
  PhysicalSynchronizerId,
  SequencerGroup,
  SequencerId,
  TestingIdentityFactory,
  TestingTopology,
  UniqueIdentifier,
}
import com.digitalasset.canton.tracing.{TraceContext, Traced}
import com.digitalasset.canton.{BaseTest, HasExecutionContext, SequencerCounter}
import com.digitalasset.nonempty.NonEmpty
import org.scalatest.wordspec.AnyWordSpec

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Promise

import DefaultTestIdentities.{mediatorId, namespace, physicalSynchronizerId, sequencerId}

final class LsuSequencingTestMessageHandlerTest
    extends AnyWordSpec
    with BaseTest
    with HasExecutionContext {

  private lazy val testingIdentityFactory = TestingIdentityFactory(
    TestingTopology.from(sequencerGroup =
      SequencerGroup(
        active = NonEmpty(Seq, sequencerId, sequencerId2),
        passive = Nil,
        threshold = PositiveInt.one,
      )
    ),
    loggerFactory,
    TestSynchronizerParameters.defaultDynamic,
    SymbolicCrypto
      .create(testedReleaseProtocolVersion, DefaultProcessingTimeouts.testing, loggerFactory),
  )
  private lazy val mediatorId2: MediatorId = MediatorId(
    UniqueIdentifier.tryCreate("mediator2", namespace)
  )
  private lazy val sequencerId2: SequencerId = SequencerId(
    UniqueIdentifier.tryCreate("sequencer2", namespace)
  )

  private lazy val metricsFactory = new InMemoryMetricsFactory
  private lazy val histogramInventory = new HistogramInventory
  private lazy val mediatorHistograms = new MediatorHistograms(MetricName.Daml)(
    histogramInventory
  )

  private lazy val metrics = new MediatorMetrics(mediatorHistograms, metricsFactory)
  private lazy val cryptoApi = testingIdentityFactory.forOwnerAndSynchronizer(
    sequencerId,
    physicalSynchronizerId,
  )

  private lazy val handler =
    new LsuSequencingTestMessageHandler(metrics, cryptoApi, loggerFactory)

  private def getLsuSequencingTestMetricValuesFrom(
      factory: InMemoryMetricsFactory
  ): Map[Member, Long] = factory.metrics.meters
    .get(MetricName.Daml :+ "received-lsu-sequencing-test-messages")
    .value
    .get(MetricsContext())
    .value
    .markers
    .map { case (ctx, value) =>
      Member.fromProtoPrimitive_(ctx.labels("sender")).value -> value.get()
    }
    .toMap

  private def getLsuSequencingTestMetricValues: Map[Member, Long] =
    getLsuSequencingTestMetricValuesFrom(metricsFactory)

  private def createAndHandleMessage(
      psid: PhysicalSynchronizerId = physicalSynchronizerId,
      sender: Member = sequencerId,
      signatureOverride: Option[Signature] = None,
  ): FutureUnlessShutdown[Unit] = {
    val cryptoClient =
      testingIdentityFactory.forOwnerAndSynchronizer(sender, physicalSynchronizerId)

    for {
      snapshot <- cryptoClient.currentSnapshotApproximation

      content = LsuSequencingTestMessageContent.create(
        psid = psid,
        sender = sender,
        testedProtocolVersion,
      )
      signedContent <- sign(
        cryptoClient,
        snapshot,
        HashPurpose.LsuSequencingTestMessageContent,
        content,
      ).value.map(_.value)

      message = LsuSequencingTestMessage(
        signedContent.content,
        signatureOverride.getOrElse(signedContent.signature),
        testedProtocolVersion,
      )

      openEnvelope: OpenEnvelope[LsuSequencingTestMessage] = OpenEnvelope(
        message,
        Recipients.cc(MediatorGroupRecipient(NonNegativeInt.zero)),
      )(testedProtocolVersion)

      deliver: Deliver[Batch[OpenEnvelope[LsuSequencingTestMessage]]] = Deliver.create(
        previousTimestamp = None,
        timestamp = CantonTimestamp.Epoch,
        psid,
        MessageId.tryCreate("test").some,
        Batch(List(openEnvelope), testedProtocolVersion),
        trafficReceipt = None,
        testedProtocolVersion,
      )

      tracedBatch = Traced(Seq(WithCounter(SequencerCounter(42), Traced(deliver))))

      _ <- handler(tracedBatch).futureValueUS.unwrap
    } yield ()
  }

  private def sign[A <: HasCryptographicEvidence](
      cryptoClient: SynchronizerCryptoClient,
      syncCryptoApi: SynchronizerSnapshotSyncCryptoApi,
      hashPurpose: HashPurpose,
      request: A,
  ): EitherT[FutureUnlessShutdown, ErrorCode.Wrap, SignedContent[A]] =
    RequestSigner(cryptoClient, loggerFactory)
      .signRequest(
        request = request,
        hashPurpose = hashPurpose,
        snapshot = syncCryptoApi,
        signingTimestampOverrides = None,
      )
      .leftMap { err =>
        val message = s"Error signing submission request $err"
        logger.error(message)
        SendAsyncClientError.ErrorCode
          .Wrap(SendAsyncClientError.RequestFailed(message))
      }

  "LsuSequencingTestMessageHandler" should {
    "update received-lsu-sequencing-test-messages metric for correct messages" in {
      mediatorId should not be mediatorId2
      sequencerId should not be sequencerId2

      val wrongPsid = physicalSynchronizerId.incrementSerial.value

      // first message -> value is 1
      createAndHandleMessage().futureValueUS
      getLsuSequencingTestMetricValues shouldBe Map(sequencerId -> 1)

      // second message -> value is 2
      createAndHandleMessage().futureValueUS
      getLsuSequencingTestMetricValues shouldBe Map(sequencerId -> 2)

      // wrong psid
      loggerFactory.assertLogs(
        createAndHandleMessage(psid = wrongPsid).futureValueUS,
        _.errorMessage should include(
          s"Received test lsu sequencing messages with wrong synchronizer ids: List($wrongPsid)"
        ),
      )
      // metric is not changed
      getLsuSequencingTestMetricValues shouldBe Map(sequencerId -> 2)

      // different sender
      createAndHandleMessage(sender = sequencerId2).futureValueUS
      getLsuSequencingTestMetricValues shouldBe Map(sequencerId -> 2, sequencerId2 -> 1)

      // incorrect signature
      loggerFactory.assertLogs(
        createAndHandleMessage(signatureOverride = Some(TestSignatures.noSignature)).futureValueUS,
        _.warningMessage should include("INVALID_LSU_SEQUENCING_TEST_MESSAGE_SIGNATURE"),
      )
      // metric is not changed
      getLsuSequencingTestMetricValues shouldBe Map(sequencerId -> 2, sequencerId2 -> 1)
    }

    "verify at most signatureVerificationParallelism signatures at a time and filter invalid ones" in {
      val limit = cryptoApi.pureCrypto.signatureVerificationParallelism.value
      val total = 2 * limit + 2 // two full waves + a partial final wave of 2

      val started = new AtomicInteger(0)
      val pending = new ConcurrentLinkedQueue[Promise[Unit]]()

      val mockSnapshot = mock[TopologySnapshot]
      val mockIps = mock[SynchronizerTopologyClient]
      when(mockIps.awaitSnapshot(any[CantonTimestamp])(any[TraceContext]))
        .thenReturn(FutureUnlessShutdown.pure(mockSnapshot))

      val mockVerifier = mock[SyncCryptoVerifier]
      when(
        mockVerifier.verifySignature(
          any[TopologySnapshot],
          any[Hash],
          any[Member],
          any[Signature],
          any[NonEmpty[Set[SigningKeyUsage]]],
        )(any[TraceContext])
      ).thenAnswer {
        (
            _: TopologySnapshot,
            _: Hash,
            signer: Member,
            _: Signature,
            _: NonEmpty[Set[SigningKeyUsage]],
            _: TraceContext,
        ) =>
          val promise = Promise[Unit]()
          // Enqueue before incrementing `started` so draining never misses a started promise
          pending.add(promise)
          started.incrementAndGet().discard
          val outcome: Either[SignatureCheckError, Unit] =
            if (signer == sequencerId2)
              Left(SignatureCheckError.InvalidKeyError("invalid test signature"))
            else Right(())
          EitherT(FutureUnlessShutdown.outcomeF(promise.future.map(_ => outcome)))
      }

      val mockCryptoApi = mock[SynchronizerCryptoClient]
      when(mockCryptoApi.psid).thenReturn(physicalSynchronizerId)
      when(mockCryptoApi.ips).thenReturn(mockIps)
      when(mockCryptoApi.pureCrypto).thenReturn(cryptoApi.pureCrypto)
      when(mockCryptoApi.syncCryptoVerifier).thenReturn(mockVerifier)

      val localMetricsFactory = new InMemoryMetricsFactory
      val localMetrics = new MediatorMetrics(mediatorHistograms, localMetricsFactory)
      val testHandler =
        new LsuSequencingTestMessageHandler(localMetrics, mockCryptoApi, loggerFactory)

      def envelope(sender: Member): OpenEnvelope[LsuSequencingTestMessage] = {
        val content = LsuSequencingTestMessageContent.create(
          psid = physicalSynchronizerId,
          sender = sender,
          testedProtocolVersion,
        )
        val message = LsuSequencingTestMessage(
          content,
          TestSignatures.noSignature,
          testedProtocolVersion,
        )
        OpenEnvelope(
          message,
          Recipients.cc(MediatorGroupRecipient(NonNegativeInt.zero)),
        )(testedProtocolVersion)
      }

      // Put an invalid message in wave 1 and in the final wave; all others (spanning all waves) are valid
      val envelopes = List.tabulate(total)(i =>
        envelope(if (i == 0 || i == total - 1) sequencerId2 else sequencerId)
      )
      val deliver = Deliver.create(
        previousTimestamp = None,
        timestamp = CantonTimestamp.Epoch,
        physicalSynchronizerId,
        MessageId.tryCreate("test-multi").some,
        Batch(envelopes, testedProtocolVersion),
        trafficReceipt = None,
        testedProtocolVersion,
      )
      val tracedBatch = Traced(Seq(WithCounter(SequencerCounter(42), Traced(deliver))))

      def completeWave(expectedWaveSize: Int): Unit = {
        val wave = Iterator
          .continually(pending.poll())
          .takeWhile(_ != null)
          .toList
        wave.size shouldBe expectedWaveSize
        wave.foreach(_.success(()))
      }

      loggerFactory.assertLogs(
        {
          val resultF: FutureUnlessShutdown[Unit] =
            testHandler(tracedBatch).futureValueUS.unwrap.map(_ => ())

          Range(0, total, limit).foreach { previousStarted =>
            val waveSize = math.min(limit, total - previousStarted)
            val expectedStarted = previousStarted + waveSize
            eventually()(started.get() should be >= expectedStarted)
            started.get() shouldBe expectedStarted
            resultF.unwrap.isCompleted shouldBe false
            completeWave(waveSize)
          }

          resultF.futureValueUS
        },
        _.warningMessage should include("INVALID_LSU_SEQUENCING_TEST_MESSAGE_SIGNATURE"),
        _.warningMessage should include("INVALID_LSU_SEQUENCING_TEST_MESSAGE_SIGNATURE"),
      )

      getLsuSequencingTestMetricValuesFrom(localMetricsFactory) shouldBe Map(
        sequencerId -> (total - 2L)
      )
    }
  }
}
