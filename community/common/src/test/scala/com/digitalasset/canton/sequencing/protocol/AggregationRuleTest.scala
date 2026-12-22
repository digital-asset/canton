// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.sequencing.protocol

import cats.data.EitherT
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.crypto.provider.symbolic.{SymbolicCrypto, SymbolicPureCrypto}
import com.digitalasset.canton.crypto.{
  Fingerprint,
  Signature,
  SignatureCheckError,
  SignatureDelegation,
  SigningKeyUsage,
  SyncCryptoApi,
  SynchronizerCryptoPureApi,
}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.topology.client.TopologySnapshot
import com.digitalasset.canton.topology.{
  DefaultTestIdentities,
  Member,
  SequencerGroup,
  SequencerId,
  UniqueIdentifier,
}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.{BaseTest, HasExecutionContext}
import com.digitalasset.nonempty.NonEmpty
import com.google.protobuf.ByteString
import org.scalatest.wordspec.AnyWordSpec

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import scala.collection.immutable.SortedMap
import scala.concurrent.Promise
import scala.jdk.CollectionConverters.*

class AggregationRuleTest extends AnyWordSpec with BaseTest with HasExecutionContext {

  private val timestamp = CantonTimestamp.Epoch

  private def sequencer(i: Int): SequencerId =
    SequencerId(UniqueIdentifier.tryCreate(s"sequencer$i", DefaultTestIdentities.namespace))

  private def signature(member: Member, i: Int): Signature =
    SymbolicCrypto.signature(
      ByteString.copyFromUtf8(s"$member-$i"),
      Fingerprint.tryFromString(s"key-${member.uid.identifier.str}-$i"),
    )

  /** An aggregation with one envelope and `signaturesPerMember` signatures for every sequencer */
  private def aggregations(
      sequencers: Seq[SequencerId],
      signaturesPerMember: Int,
  ): SortedMap[Member, AggregationBySender] =
    SortedMap.from(
      sequencers.map(member =>
        (member: Member) -> AggregationBySender(
          timestamp,
          Seq((1 to signaturesPerMember).map(signature(member, _))),
        )
      )
    )

  private def snapshotWith(
      sequencers: Seq[SequencerId],
      threshold: Int,
      verify: (Member, Fingerprint) => EitherT[FutureUnlessShutdown, SignatureCheckError, Unit],
  ): SyncCryptoApi = {
    val ips = mock[TopologySnapshot]
    when(ips.timestamp).thenReturn(timestamp)
    when(ips.sequencerGroup()(any[TraceContext])).thenReturn(
      FutureUnlessShutdown.pure(
        Some(
          SequencerGroup(
            NonEmpty.from(sequencers).value,
            Seq.empty,
            PositiveInt.tryCreate(threshold),
          )
        )
      )
    )

    val snapshot = mock[SyncCryptoApi]
    when(snapshot.ipsSnapshot).thenReturn(ips)
    when(snapshot.pureCrypto).thenReturn(
      new SynchronizerCryptoPureApi(defaultStaticSynchronizerParameters, new SymbolicPureCrypto())
    )
    when(
      snapshot.verifyKeyUsage(
        any[Member],
        any[Fingerprint],
        any[Option[SignatureDelegation]],
        any[NonEmpty[Set[SigningKeyUsage]]],
      )(any[TraceContext])
    ).thenAnswer {
      (
          member: Member,
          signedBy: Fingerprint,
          _: Option[SignatureDelegation],
          _: NonEmpty[Set[SigningKeyUsage]],
          _: TraceContext,
      ) => verify(member, signedBy)
    }
    snapshot
  }

  private def invalid(signedBy: Fingerprint): SignatureCheckError =
    SignatureCheckError.InvalidKeyError(s"$signedBy is not valid")

  "SequencerGroup.computeDeliveredAt" should {
    "keep all aggregations if every signature is valid and the threshold is met" in {
      val sequencers = (1 to 3).map(sequencer)
      val aggregated = aggregations(sequencers, signaturesPerMember = 2)
      val snapshot = snapshotWith(sequencers, threshold = 2, (_, _) => EitherT.rightT(()))

      val result = AggregationRuleInput.SequencerGroup
        .computeDeliveredAt(aggregated, snapshot)
        .failOnShutdown
        .futureValue

      result shouldBe Some((timestamp, aggregated))
    }

    "drop a sender without a valid signature, and return None below the threshold" in {
      val sequencers = (1 to 3).map(sequencer)
      val aggregated = aggregations(sequencers, signaturesPerMember = 1)
      val invalidMember = sequencers(1)
      val verify = (member: Member, signedBy: Fingerprint) =>
        if (member == invalidMember) EitherT.leftT[FutureUnlessShutdown, Unit](invalid(signedBy))
        else EitherT.rightT[FutureUnlessShutdown, SignatureCheckError](())

      val enough = AggregationRuleInput.SequencerGroup
        .computeDeliveredAt(aggregated, snapshotWith(sequencers, threshold = 2, verify))
        .failOnShutdown
        .futureValue
      enough.value._2.keySet shouldBe sequencers.filterNot(_ == invalidMember).toSet

      val notEnough = AggregationRuleInput.SequencerGroup
        .computeDeliveredAt(aggregated, snapshotWith(sequencers, threshold = 3, verify))
        .failOnShutdown
        .futureValue
      notEnough shouldBe None
    }

    "verify each distinct key usage once, however many envelopes carry it" in {
      val sequencers = (1 to 2).map(sequencer)
      val envelopes = 4
      // One signature per envelope: the same key for a member, but different signature bytes
      val aggregated = SortedMap.from(
        sequencers.map(member =>
          (member: Member) -> AggregationBySender(
            timestamp,
            (1 to envelopes).map(i =>
              Seq(
                SymbolicCrypto.signature(
                  ByteString.copyFromUtf8(s"$member-envelope-$i"),
                  Fingerprint.tryFromString(s"key-${member.uid.identifier.str}"),
                )
              )
            ),
          )
        )
      )

      val verified = new ConcurrentLinkedQueue[(Member, Fingerprint)]()
      val verify = (member: Member, signedBy: Fingerprint) => {
        verified.add(member -> signedBy).discard
        EitherT.rightT[FutureUnlessShutdown, SignatureCheckError](())
      }

      val result = AggregationRuleInput.SequencerGroup
        .computeDeliveredAt(
          aggregated,
          snapshotWith(sequencers, threshold = sequencers.size, verify),
        )
        .failOnShutdown
        .futureValue

      verified.asScala.toSet should have size sequencers.size.toLong
      verified.size shouldBe sequencers.size
      // All signatures are kept, although only one check ran per member
      result shouldBe Some((timestamp, aggregated))
    }

    "verify at most signatureVerificationParallelism signatures at a time" in {
      val limit = new SymbolicPureCrypto().signatureVerificationParallelism.value
      val sequencers = (1 to 5).map(sequencer)
      val signaturesPerMember = limit + 1
      val total =
        sequencers.size * signaturesPerMember // 5 * (limit + 1): five full waves and a partial one
      val aggregated = aggregations(sequencers, signaturesPerMember)

      val started = new AtomicInteger(0)
      val pending = new ConcurrentLinkedQueue[Promise[Unit]]()
      val verify = (_: Member, _: Fingerprint) => {
        val promise = Promise[Unit]()
        // Enqueue before incrementing `started` so draining never misses a started promise
        pending.add(promise)
        started.incrementAndGet().discard
        EitherT(
          FutureUnlessShutdown.outcomeF(
            promise.future.map(_ => Right(()): Either[SignatureCheckError, Unit])
          )
        )
      }
      val snapshot = snapshotWith(sequencers, threshold = sequencers.size, verify)

      val resultF = AggregationRuleInput.SequencerGroup
        .computeDeliveredAt(aggregated, snapshot)
        .failOnShutdown

      def completeWave(expectedWaveSize: Int): Unit = {
        // Drain all promises for the current wave before completing any of them,
        // so the next wave cannot start and get drained prematurely.
        val wave = Iterator
          .continually(pending.poll())
          .takeWhile(_ != null)
          .toList
        wave.size shouldBe expectedWaveSize
        wave.foreach(_.success(()))
      }

      // No verification of the next group starts before the current group has completed
      Range(0, total, limit).foreach { previousStarted =>
        val waveSize = math.min(limit, total - previousStarted)
        val expectedStarted = previousStarted + waveSize
        eventually()(started.get() should be >= expectedStarted)
        started.get() shouldBe expectedStarted
        resultF.isCompleted shouldBe false
        completeWave(waveSize)
      }
      resultF.futureValue.value._2.keySet shouldBe sequencers.toSet
    }
  }
}
