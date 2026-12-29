// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.block.update

import cats.data.EitherT
import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.crypto.{
  Hash,
  HashPurpose,
  Signature,
  SignatureCheckError,
  SigningKeyUsage,
  SynchronizerCryptoClient,
  SynchronizerSnapshotSyncCryptoApi,
}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.lifecycle.{CloseContext, FlagCloseable, FutureUnlessShutdown}
import com.digitalasset.canton.sequencing.client.RequestSigner
import com.digitalasset.canton.sequencing.protocol.{
  AcknowledgeRequest,
  AllMembersOfSynchronizer,
  MemberRecipient,
  MessageId,
  SequencersOfSynchronizer,
  SubmissionRequest,
}
import com.digitalasset.canton.synchronizer.block.LedgerBlockEvent
import com.digitalasset.canton.synchronizer.block.LedgerBlockEvent.Acknowledgment
import com.digitalasset.canton.synchronizer.metrics.SequencerTestMetrics
import com.digitalasset.canton.synchronizer.sequencer.*
import com.digitalasset.canton.synchronizer.sequencer.block.BlockSequencerFactory.OrderingTimeFixMode
import com.digitalasset.canton.synchronizer.sequencer.store.SequencerMemberValidator
import com.digitalasset.canton.synchronizer.sequencer.traffic.SequencerRateLimitManager
import com.digitalasset.canton.topology.DefaultTestIdentities.{physicalSynchronizerId, sequencerId}
import com.digitalasset.canton.topology.client.TopologySnapshot
import com.digitalasset.canton.topology.{Member, TestingIdentityFactory}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.TracedPossiblyPrevalidated
import com.digitalasset.canton.{BaseTest, HasExecutionContext}
import com.digitalasset.nonempty.NonEmpty
import org.scalatest.wordspec.AnyWordSpec

import java.time.Instant
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Promise

class BlockChunkProcessorTest extends AnyWordSpec with BaseTest with HasExecutionContext {

  implicit val closeContext: CloseContext = CloseContext(
    FlagCloseable.withCloseContext(logger, ProcessingTimeout())
  )

  private val aTimestamp =
    CantonTimestamp.assertFromInstant(Instant.parse("2024-03-08T12:00:00.000Z"))
  private val aHeight = 42L
  private val aMessageId = MessageId.tryCreate(s"topology-tick-$aHeight")

  "BlockChunkProcessor.processBlockChunk" should {

    "create the correct chunked update for the tick" when {
      "processing a tick chunk" in {
        val tickSequencingTimestamp = aTimestamp.immediateSuccessor
        val syncCryptoApiFake =
          TestingIdentityFactory(loggerFactory).forOwnerAndSynchronizer(
            sequencerId,
            physicalSynchronizerId,
            tickSequencingTimestamp,
          )
        val rateLimitManagerMock = mock[SequencerRateLimitManager]
        val memberValidatorMock = mock[SequencerMemberValidator]

        val blockChunkProcessor =
          new BlockChunkProcessor(
            syncCryptoApiFake,
            sequencerId,
            rateLimitManagerMock,
            BlockProcessingParameters(
              OrderingTimeFixMode.ValidateOnly,
              None,
              parallelism = PositiveInt.two,
              enablePrevalidation = true,
              enableAsyncLoggingWithOutcome = false,
            ),
            SequencerTestMetrics(this.getClass.getSimpleName),
            memberValidatorMock,
            loggerFactory,
          )

        def emitTick(
            recipient: Either[AllMembersOfSynchronizer.type, SequencersOfSynchronizer.type]
        ) =
          blockChunkProcessor
            .emitTick(
              state = BlockUpdateGenerator.AccumulatedStateProcessingBlocks(
                lastBlockTs = aTimestamp,
                lastChunkTs = aTimestamp,
                latestSequencerEventTimestamp = None,
                inFlightAggregations = InFlightAggregations.empty,
                latestPendingTopologyTransactionTimestamp = None,
              ),
              height = aHeight,
              tickAtLeastAt = tickSequencingTimestamp,
              groupRecipient = recipient,
            )

        (for {
          (state1, update1) <- emitTick(Right(SequencersOfSynchronizer))
          (state2, update2) <- emitTick(Left(AllMembersOfSynchronizer))
        } yield {
          Table(
            ("state", "update", "expected tick recipients"),
            (state1, update1, Set(MemberRecipient(sequencerId))),
            (
              state2,
              update2,
              Set(AllMembersOfSynchronizer),
            ),
          ).forEvery { case (state, update, expectedTickRecipients) =>
            state.lastChunkTs shouldBe tickSequencingTimestamp
            state.latestSequencerEventTimestamp shouldBe Some(tickSequencingTimestamp)
            update.submissionsOutcomes should matchPattern {
              case Seq(
                    SubmissionOutcome.Deliver(
                      SubmissionRequest(
                        `sequencerId`,
                        `aMessageId`,
                        _,
                        `tickSequencingTimestamp`,
                        None,
                        None,
                      ),
                      `tickSequencingTimestamp`,
                      recipients,
                      batch,
                      _,
                      _,
                      None,
                    )
                  )
                  if recipients == expectedTickRecipients &&
                    batch.envelopes.isEmpty =>
            }
          }
        }).failOnShutdown.futureValue
      }
    }

    "verify acknowledgements in waves bounded by parameters.parallelism" in {
      val parallelism = PositiveInt.two
      val limit = parallelism.value
      val totalAcks = 2 * limit + 1 // 5 acks -> waves of 2, 2, 1

      val syncCryptoApiFake =
        TestingIdentityFactory(loggerFactory).forOwnerAndSynchronizer(
          sequencerId,
          physicalSynchronizerId,
          aTimestamp,
        )
      val ackContent = AcknowledgeRequest(
        member = sequencerId,
        timestamp = aTimestamp,
        protocolVersion = testedProtocolVersion,
      )
      val signedAck = RequestSigner(syncCryptoApiFake, loggerFactory)
        .signRequest(
          request = ackContent,
          hashPurpose = HashPurpose.AcknowledgementSignature,
          snapshot = syncCryptoApiFake.headSnapshot,
          signingTimestampOverrides = None,
        )
        .value
        .failOnShutdown
        .futureValue
        .value

      val started = new AtomicInteger(0)
      val pending = new ConcurrentLinkedQueue[Promise[Unit]]()

      val mockIps = mock[TopologySnapshot]
      when(mockIps.announcedLsu()(any[TraceContext]))
        .thenReturn(FutureUnlessShutdown.pure(None))

      val mockSnapshot = mock[SynchronizerSnapshotSyncCryptoApi]
      when(mockSnapshot.ipsSnapshot).thenReturn(mockIps)
      when(mockSnapshot.pureCrypto).thenReturn(syncCryptoApiFake.pureCrypto)
      when(
        mockSnapshot.verifySignature(
          any[Hash],
          any[Member],
          any[Signature],
          any[NonEmpty[Set[SigningKeyUsage]]],
        )(any[TraceContext])
      ).thenAnswer {
        (
            _: Hash,
            _: Member,
            _: Signature,
            _: NonEmpty[Set[SigningKeyUsage]],
            _: TraceContext,
        ) =>
          val promise = Promise[Unit]()
          pending.add(promise)
          started.incrementAndGet().discard
          EitherT(
            FutureUnlessShutdown.outcomeF(
              promise.future.map(_ => Right(()): Either[SignatureCheckError, Unit])
            )
          )
      }

      val mockCryptoClient = mock[SynchronizerCryptoClient]
      when(mockCryptoClient.psid).thenReturn(physicalSynchronizerId)
      when(mockCryptoClient.topologyKnownUntilTimestamp).thenReturn(aTimestamp)
      when(mockCryptoClient.approximateTimestamp).thenReturn(aTimestamp)
      when(mockCryptoClient.staticSynchronizerParameters)
        .thenReturn(defaultStaticSynchronizerParameters)
      when(
        mockCryptoClient.hypotheticalSnapshot(any[CantonTimestamp], any[CantonTimestamp])(
          any[TraceContext]
        )
      ).thenReturn(FutureUnlessShutdown.pure(mockSnapshot))

      val processor = new BlockChunkProcessor(
        mockCryptoClient,
        sequencerId,
        mock[SequencerRateLimitManager],
        BlockProcessingParameters(
          OrderingTimeFixMode.ValidateOnly,
          None,
          parallelism = parallelism,
          enablePrevalidation = false,
          enableAsyncLoggingWithOutcome = false,
        ),
        SequencerTestMetrics(s"${this.getClass.getSimpleName}-acks"),
        mock[SequencerMemberValidator],
        loggerFactory,
      )

      val ackEvents = NonEmpty
        .from(
          Seq.fill(totalAcks)(
            TracedPossiblyPrevalidated(
              Acknowledgment(aTimestamp, signedAck): LedgerBlockEvent,
              prevalidated = false,
            )(traceContext)
          )
        )
        .value

      val initialState = BlockUpdateGenerator.AccumulatedStateProcessingBlocks(
        lastBlockTs = aTimestamp,
        lastChunkTs = aTimestamp,
        latestSequencerEventTimestamp = Some(aTimestamp),
        inFlightAggregations = InFlightAggregations.empty,
        latestPendingTopologyTransactionTimestamp = None,
      )

      def completeWave(expectedWaveSize: Int): Unit = {
        val wave = Iterator
          .continually(pending.poll())
          .takeWhile(_ != null)
          .toList
        wave.size shouldBe expectedWaveSize
        wave.foreach(_.success(()))
      }

      val resultF = processor
        .processDataChunk(
          state = initialState,
          height = aHeight,
          index = 0,
          chunkEvents = ackEvents,
          announcedLsu = None,
        )
        .failOnShutdown

      Range(0, totalAcks, limit).foreach { previousStarted =>
        val waveSize = math.min(limit, totalAcks - previousStarted)
        val expectedStarted = previousStarted + waveSize
        eventually()(started.get() should be >= expectedStarted)
        started.get() shouldBe expectedStarted
        resultF.isCompleted shouldBe false
        completeWave(waveSize)
      }

      val (_, chunkUpdate) = resultF.futureValue
      chunkUpdate.acknowledgements shouldBe Map(sequencerId -> aTimestamp)
      chunkUpdate.invalidAcknowledgements shouldBe empty
    }
  }
}
