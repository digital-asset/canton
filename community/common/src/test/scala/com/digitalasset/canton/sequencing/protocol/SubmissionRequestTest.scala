// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.sequencing.protocol

import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.crypto.provider.symbolic.SymbolicCrypto
import com.digitalasset.canton.crypto.{TestHash, TestSignatures}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.protocol.SynchronizerParameters.MaxRequestSize
import com.digitalasset.canton.topology.DefaultTestIdentities
import com.digitalasset.canton.topology.MediatorGroup.MediatorGroupIndex
import com.digitalasset.canton.version.{ProtocolVersion, ProtocolVersionValidation}
import com.digitalasset.canton.{BaseTestWordSpec, ProtocolVersionChecksAnyWordSpec}
import com.google.protobuf.ByteString

import java.util.UUID

final class SubmissionRequestTest extends BaseTestWordSpec with ProtocolVersionChecksAnyWordSpec {

  private lazy val defaultSubmissionRequest =
    SubmissionRequest.tryCreate(
      DefaultTestIdentities.participant1,
      MessageId.fromUuid(new UUID(1L, 1L)),
      Batch.empty(testedProtocolVersion),
      maxSequencingTime = CantonTimestamp.MaxValue,
      Some(AggregationRule.activeMediators(MediatorGroupIndex.zero, testedProtocolVersion)),
      Option.empty[SequencingSubmissionCost],
      testedProtocolVersion,
    )

  "aggregation id" should {
    "authenticate the relevant fields" in {
      val envelope1 = ClosedUncompressedEnvelope.create(
        ByteString.copyFromUtf8("Content1"),
        Recipients.cc(DefaultTestIdentities.participant1),
        Seq.empty,
        testedProtocolVersion,
      )
      val envelope2 = ClosedUncompressedEnvelope.create(
        ByteString.copyFromUtf8("Content2"),
        Recipients.cc(DefaultTestIdentities.participant1),
        Seq.empty,
        testedProtocolVersion,
      )

      val differentRequests = Seq(
        defaultSubmissionRequest,
        defaultSubmissionRequest.copy(batch = Batch.fromClosed(testedProtocolVersion, envelope1)),
        defaultSubmissionRequest.copy(batch = Batch.fromClosed(testedProtocolVersion, envelope2)),
        defaultSubmissionRequest.copy(batch =
          Batch.fromClosed(
            testedProtocolVersion,
            envelope1.copy(signatures = Seq(TestSignatures.noSignature)),
          )
        ),
        defaultSubmissionRequest.copy(batch =
          Batch.fromClosed(testedProtocolVersion, envelope1, envelope2)
        ),
        defaultSubmissionRequest.copy(batch =
          Batch.fromClosed(
            testedProtocolVersion,
            envelope1.copy(recipients = Recipients.cc(DefaultTestIdentities.participant2)),
          )
        ),
        defaultSubmissionRequest.copy(maxSequencingTime = CantonTimestamp.Epoch),
        defaultSubmissionRequest.copy(aggregationRule =
          Some(AggregationRule.senderDedup(testedProtocolVersion))
        ),
        defaultSubmissionRequest.copy(aggregationRule =
          Some(AggregationRule.activeSequencers(testedProtocolVersion))
        ),
      )

      val aggregationIds = differentRequests.map(_.aggregationId(TestHash, testedProtocolVersion))
      aggregationIds.distinct.size shouldBe differentRequests.size

    }

    "ignore sender-specific fields" in {
      val envelope1 = ClosedUncompressedEnvelope.create(
        ByteString.copyFromUtf8("some-content"),
        Recipients.cc(DefaultTestIdentities.participant1, DefaultTestIdentities.participant3),
        Seq.empty,
        testedProtocolVersion,
      )

      val submissionRequestWithEnvelope1 =
        defaultSubmissionRequest.copy(batch = Batch.fromClosed(testedProtocolVersion, envelope1))

      def assertEquivalentRequests(requests: Seq[SubmissionRequest]): Unit = {
        // Sanity check that the requests themselves are actually different
        requests.distinct.size shouldBe requests.size
        requests.size shouldBe >(1)

        val aggregationIds = requests.map(_.aggregationId(TestHash, testedProtocolVersion))
        aggregationIds.distinct.size shouldBe 1
      }

      val requestsWithoutSignatures = Seq(
        submissionRequestWithEnvelope1,
        submissionRequestWithEnvelope1.copy(sender = DefaultTestIdentities.daMediator),
        submissionRequestWithEnvelope1.copy(messageId = MessageId.fromUuid(new UUID(10, 10))),
      )

      assertEquivalentRequests(requestsWithoutSignatures)

      val envelope2 = ClosedUncompressedEnvelope.create(
        ByteString.copyFromUtf8("some-content"),
        Recipients.cc(DefaultTestIdentities.participant1, DefaultTestIdentities.participant2),
        Seq(TestSignatures.noSignature),
        testedProtocolVersion,
      )

      val submissionRequestWithEnvelope2 =
        defaultSubmissionRequest.copy(batch = Batch.fromClosed(testedProtocolVersion, envelope2))

      val someSignature = SymbolicCrypto.signature(
        ByteString.copyFromUtf8("A signature"),
        DefaultTestIdentities.participant1.fingerprint,
      )

      val requestsWithSignatures = Seq(
        submissionRequestWithEnvelope2,
        submissionRequestWithEnvelope2.copy(batch =
          Batch.fromClosed(
            testedProtocolVersion,
            envelope2.copy(signatures = Seq(someSignature)),
          )
        ),
        submissionRequestWithEnvelope2.copy(batch =
          Batch.fromClosed(
            testedProtocolVersion,
            envelope2.copy(signatures = Seq(someSignature, TestSignatures.noSignature)),
          )
        ),
        submissionRequestWithEnvelope2.copy(messageId = MessageId.fromUuid(new UUID(10, 10))),
      )

      assertEquivalentRequests(requestsWithSignatures)

    }

    "authenticate the declared decompressed size" onlyRunWithOrGreaterThan ProtocolVersion.declaredViewDecompressedSize in {
      val requests = Seq(0, 42).map(requestWithDeclaredSize)

      requests
        .map(_.aggregationId(TestHash, testedProtocolVersion))
        .distinct
        .size shouldBe 2
    }

    "keep the aggregation ID of main" onlyRunLessThan ProtocolVersion.declaredViewDecompressedSize in {
      // Test vector computed on main: changes to the aggregation ID of these protocol versions
      // change it
      requestWithDeclaredSize(0)
        .aggregationId(TestHash, testedProtocolVersion)
        .value
        .value
        ._1
        .id
        .toHexString shouldBe aggregationIdsOnMain(testedProtocolVersion)
    }
  }

  private lazy val aggregationIdsOnMain: Map[ProtocolVersion, String] = Map(
    ProtocolVersion.v36 -> "1220c34e6b14f8f85558073d1d6ab4dc7c8b17e829bf294d01ed3b33cd4aebce8a28",
    ProtocolVersion.v37 -> "1220f5dbebfa70e183724cc17c40c921638c778c2956e60fe0a6606c81f588901eee",
    ProtocolVersion.v38 -> "1220f5dbebfa70e183724cc17c40c921638c778c2956e60fe0a6606c81f588901eee",
    ProtocolVersion.almostDev -> "1220f5dbebfa70e183724cc17c40c921638c778c2956e60fe0a6606c81f588901eee",
  )

  private def requestWithDeclaredSize(declaredSize: Int): SubmissionRequest =
    defaultSubmissionRequest.copy(batch =
      Batch.fromClosed(
        testedProtocolVersion,
        ClosedUncompressedEnvelope
          .create(
            ByteString.copyFromUtf8("content"),
            Recipients.cc(DefaultTestIdentities.participant1),
            Seq.empty,
            NonNegativeInt.tryCreate(declaredSize),
            ProtocolVersionValidation.PV(testedProtocolVersion),
          )
          .value,
      )
    )

  "checkDeclaredDecompressedSize" should {
    val maxRequestSize = MaxRequestSize(NonNegativeInt.tryCreate(1000))

    def request(declaredSizes: Int*): SubmissionRequest =
      defaultSubmissionRequest.copy(batch =
        Batch.fromClosed(
          testedProtocolVersion,
          declaredSizes.map(declaredSize =>
            ClosedUncompressedEnvelope
              .create(
                ByteString.copyFromUtf8("content"),
                Recipients.cc(DefaultTestIdentities.participant1),
                Seq.empty,
                NonNegativeInt.tryCreate(declaredSize),
                ProtocolVersionValidation.PV(testedProtocolVersion),
              )
              .value
          )*
        )
      )

    "accept declared sizes that sum to maxRequestSize" onlyRunWithOrGreaterThan ProtocolVersion.declaredViewDecompressedSize in {
      SubmissionRequestValidations.checkDeclaredDecompressedSize(
        request(500, 500),
        maxRequestSize,
        testedProtocolVersion,
      ) shouldBe Right(())
    }

    "reject declared sizes that sum to more than maxRequestSize" onlyRunWithOrGreaterThan ProtocolVersion.declaredViewDecompressedSize in {
      SubmissionRequestValidations.checkDeclaredDecompressedSize(
        request(500, 501),
        maxRequestSize,
        testedProtocolVersion,
      ) shouldBe Left(
        "The envelopes declare a decompressed size of 1001 bytes, which exceeds the maximum request size of 1000 bytes."
      )
    }

    "reject declared sizes whose sum overflows an Int" onlyRunWithOrGreaterThan ProtocolVersion.declaredViewDecompressedSize in {
      SubmissionRequestValidations.checkDeclaredDecompressedSize(
        request(Int.MaxValue, Int.MaxValue, Int.MaxValue),
        MaxRequestSize(NonNegativeInt.maxValue),
        testedProtocolVersion,
      ) shouldBe Left(
        s"The envelopes declare a decompressed size of ${3L * Int.MaxValue} bytes, which exceeds the maximum request size of ${Int.MaxValue} bytes."
      )
    }
  }
}
