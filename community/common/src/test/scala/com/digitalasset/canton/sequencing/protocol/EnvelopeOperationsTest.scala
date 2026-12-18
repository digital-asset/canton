// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.sequencing.protocol

import com.digitalasset.canton.ProtoDeserializationError.InvariantViolation
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveInt}
import com.digitalasset.canton.crypto.{
  AsymmetricEncrypted,
  EncryptionAlgorithmSpec,
  Fingerprint,
  SecureRandomness,
  SymmetricKeyScheme,
  TestHash,
  TestSignatures,
}
import com.digitalasset.canton.data.ViewType
import com.digitalasset.canton.data.ViewType.TransactionViewType
import com.digitalasset.canton.protocol.messages.{EncryptedViewMessage, EncryptedViewMessageUtils}
import com.digitalasset.canton.protocol.{SynchronizerLimits, ViewHash, v31}
import com.digitalasset.canton.topology.DefaultTestIdentities
import com.digitalasset.canton.util.MaxBytesToDecompress
import com.digitalasset.canton.validation.{ProtoUnvalidatedSeq, ProtoValidation}
import com.digitalasset.canton.version.{
  CommonGenerators,
  ProtocolVersion,
  ProtocolVersionValidation,
}
import com.digitalasset.canton.{
  BaseTestWordSpec,
  ProtoDeserializationError,
  ProtocolVersionChecksAnyWordSpec,
}
import com.digitalasset.nonempty.NonEmpty
import com.google.protobuf.ByteString
import monocle.macros.syntax.lens.*
import org.scalacheck.rng.Seed
import org.scalacheck.{Arbitrary, Gen}
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

final class EnvelopeOperationsTest
    extends BaseTestWordSpec
    with ScalaCheckPropertyChecks
    with ProtocolVersionChecksAnyWordSpec {
  private val generators = new CommonGenerators(testedProtocolVersion)

  s"ClosedUncompressedEnvelope" should {
    "compress and then decompress to the same value" in {
      import generators.generatorsProtocolSeq.closedUncompressedEnvelopeArb

      forAll { (uncompressed: ClosedUncompressedEnvelope) =>
        val compressed = uncompressed.toClosedCompressedEnvelope
        val decompressed = compressed.toClosedUncompressedEnvelopeUnsafe

        uncompressed shouldBe decompressed
      }
    }

    "predict the receiver's budget draw via uncompressedByteSize" in {
      import generators.generatorsProtocolSeq.closedUncompressedEnvelopeArb

      forAll { (uncompressed: ClosedUncompressedEnvelope) =>
        val compressed = uncompressed.toClosedCompressedEnvelope
        val budget = DecompressionBudget(MaxBytesToDecompress.MaxValueUnsafe)
        val decompressed = budget.decompressZstd(compressed.bytes).value

        decompressed.size shouldBe uncompressed.uncompressedByteSize
      }
    }
  }

  "CloseCompressedEnvelope" should {
    "decompress and compress to the same value" in {
      implicit val arb: Arbitrary[ClosedCompressedEnvelope] =
        generators.generatorsProtocolSeq.closedCompressedEnvelopeArb

      forAll { (compressed: ClosedCompressedEnvelope) =>
        val decompressed = compressed.toClosedUncompressedEnvelopeUnsafe
        val recompressed = decompressed.toClosedCompressedEnvelope

        compressed shouldBe recompressed
      }
    }
  }

  "The declared decompressed size of a closed envelope" should {
    "survive compression" onlyRunWithOrGreaterThan ProtocolVersion.declaredViewDecompressedSize in {
      val compressed = envelopeWithDecompressedSize(42).toClosedCompressedEnvelope

      compressed.decompressedSize shouldBe NonNegativeInt.tryCreate(42)
      compressed.toClosedUncompressedEnvelopeUnsafe.decompressedSize shouldBe NonNegativeInt
        .tryCreate(42)
    }

    "survive the serialization of its batch" onlyRunWithOrGreaterThan ProtocolVersion.declaredViewDecompressedSize in {
      val protoBatch =
        Batch.fromClosed(testedProtocolVersion, envelopeWithDecompressedSize(42)).toProtoV33

      Batch
        .fromProtoV33(testedProtocolVersionValidation, batchDeserializationContext, protoBatch)
        .value
        .envelopes
        .loneElement
        .decompressedSize shouldBe NonNegativeInt.tryCreate(42)
    }

    "not be created with a declared decompressed size" onlyRunLessThan ProtocolVersion.declaredViewDecompressedSize in {
      ClosedUncompressedEnvelope.create(
        ByteString.copyFromUtf8("payload"),
        recipients,
        Seq.empty,
        NonNegativeInt.tryCreate(42),
        ProtocolVersionValidation.PV(testedProtocolVersion),
      ) shouldBe Left(
        s"Protocol version $testedProtocolVersion does not declare decompressed sizes, but the envelope declares 42 bytes."
      )
    }
  }

  "An envelope with an encrypted view message" should {
    "pass the declared decompressed size to the opened message" onlyRunWithOrGreaterThan ProtocolVersion.declaredViewDecompressedSize in {
      val declared = NonNegativeInt.tryCreate(42)
      val envelope = ClosedUncompressedEnvelope.tryFromProtocolMessage(
        encryptedViewMessage.copy(declaredDecompressedSize = declared),
        recipients,
        testedProtocolVersion,
      )
      val protoBatch = Batch.fromClosed(testedProtocolVersion, envelope).toProtoV33

      envelope.decompressedSize shouldBe declared
      val opened = Batch
        .fromProtoV33(testedProtocolVersionValidation, batchDeserializationContext, protoBatch)
        .value
        .envelopes
        .loneElement
        .toOpenEnvelope(TestHash, testedSynchronizerLimits, testedProtocolVersion)
        .value
      inside(opened.protocolMessage) { case evm: EncryptedViewMessage[?] =>
        evm.declaredDecompressedSize shouldBe declared
      }
    }

    "not declare a decompressed size" onlyRunLessThan ProtocolVersion.declaredViewDecompressedSize in {
      val envelope = ClosedUncompressedEnvelope.tryFromProtocolMessage(
        encryptedViewMessage.copy(declaredDecompressedSize = NonNegativeInt.tryCreate(42)),
        recipients,
        testedProtocolVersion,
      )
      val protoBatch = Batch.fromClosed(testedProtocolVersion, envelope).toProtoV32

      envelope.decompressedSize shouldBe NonNegativeInt.zero
      val opened = Batch
        .fromProtoV32(testedProtocolVersionValidation, batchDeserializationContext, protoBatch)
        .value
        .envelopes
        .loneElement
        .toOpenEnvelope(TestHash, testedSynchronizerLimits, testedProtocolVersion)
        .value
      inside(opened.protocolMessage) { case evm: EncryptedViewMessage[?] =>
        evm.declaredDecompressedSize shouldBe NonNegativeInt.zero
      }
    }
  }

  "Batch with closed compressed envelopes" should {
    "not be created if the number of recipients is different from the number of envelopes in a v33 batch" onlyRunWithOrGreaterThan ProtocolVersion.declaredViewDecompressedSize in {
      val protoBatch = arbitraryBatch().toProtoV33
      val envelopes = duplicated(protoBatch.compressedEnvelopes)

      Batch.fromProtoV33(
        testedProtocolVersionValidation,
        batchDeserializationContext,
        protoBatch.copy(
          compressedEnvelopes = envelopes,
          decompressedSizes = Seq.fill(envelopes.size)(0),
        ),
      ) shouldBe Left(differentNumberOfRecipientsAndEnvelopes)
    }

    "not be created if the number of decompressed sizes is different from the number of envelopes" onlyRunWithOrGreaterThan ProtocolVersion.declaredViewDecompressedSize in {
      val protoBatch = arbitraryBatch().toProtoV33
      val numberOfEnvelopes = protoBatch.compressedEnvelopes.size

      Batch.fromProtoV33(
        testedProtocolVersionValidation,
        batchDeserializationContext,
        protoBatch.copy(decompressedSizes = Seq.fill(numberOfEnvelopes + 1)(0)),
      ) shouldBe Left(
        InvariantViolation(
          None,
          s"The number of decompressed sizes (${numberOfEnvelopes + 1}) is different from the number of envelopes ($numberOfEnvelopes).",
        )
      )
    }

    "not be created if a decompressed size exceeds Int.MaxValue" onlyRunWithOrGreaterThan ProtocolVersion.declaredViewDecompressedSize in {
      val protoBatch =
        Batch.fromClosed(testedProtocolVersion, envelopeWithDecompressedSize(42)).toProtoV33

      // A uint32 above Int.MaxValue arrives as a negative Int
      Batch
        .fromProtoV33(
          testedProtocolVersionValidation,
          batchDeserializationContext,
          protoBatch.copy(decompressedSizes = Seq(-1)),
        )
        .left
        .value shouldBe a[InvariantViolation]
    }

    "not be created if the number of recipients is different from the number of envelopes in a v32 batch" onlyRunLessThan ProtocolVersion.declaredViewDecompressedSize in {
      val protoBatch = arbitraryBatch().toProtoV32

      Batch.fromProtoV32(
        testedProtocolVersionValidation,
        batchDeserializationContext,
        protoBatch.copy(compressedEnvelopes = duplicated(protoBatch.compressedEnvelopes)),
      ) shouldBe Left(differentNumberOfRecipientsAndEnvelopes)
    }

    "reject an envelope whose number of signatures exceeds maxSignaturesPerEnvelope (PV >= v37)" in {
      val (batch, _) = envelopeBatchWithSignatures(3)
      val protoBatch = batch.toProtoV32
      val tightLimits = synchronizerLimitsWithMaxSignaturesPerEnvelope(2)

      Batch
        .fromProtoV32(
          ProtocolVersionValidation.PV(ProtocolVersion.v37),
          BatchDeserializationContext(DecompressionPolicy.HardcodedDefault, tightLimits),
          protoBatch,
        )
        .flatMap(_.toClosedUncompressedBatchResult) shouldBe Left(
        InvariantViolation(
          Some("signatures"),
          "repeated or map field has 3 elements, exceeding the maximum of 2",
        )
      )
    }

    "accept an envelope whose number of signatures is within maxSignaturesPerEnvelope (PV >= v37)" in {
      val (batch, _) = envelopeBatchWithSignatures(3)
      val protoBatch = batch.toProtoV32
      val sufficientLimits = synchronizerLimitsWithMaxSignaturesPerEnvelope(3)

      Batch
        .fromProtoV32(
          ProtocolVersionValidation.PV(ProtocolVersion.v37),
          BatchDeserializationContext(DecompressionPolicy.HardcodedDefault, sufficientLimits),
          protoBatch,
        )
        .flatMap(_.toClosedUncompressedBatchResult)
        .value
        .envelopes
        .loneElement
        .signatures should have size 3
    }

    "not enforce maxSignaturesPerEnvelope in (PV < v37)" in {
      val (batch, _) = envelopeBatchWithSignatures(3)
      val protoBatch = batch.toProtoV32
      val tightLimits = synchronizerLimitsWithMaxSignaturesPerEnvelope(2)

      Batch
        .fromProtoV32(
          ProtocolVersionValidation.PV(ProtocolVersion.v36),
          BatchDeserializationContext(DecompressionPolicy.HardcodedDefault, tightLimits),
          protoBatch,
        )
        .flatMap(_.toClosedUncompressedBatchResult)
        .value
        .envelopes
        .loneElement
        .signatures should have size 3
    }

    "bound decompression cumulatively across the batch's envelopes (cumulative, PV >= 36)" in {
      val (batch, perEnvelopeSize) = twoIdenticalEnvelopeBatch
      val protoBatch = batch.toProtoV32

      def decompressAll(limit: Int) =
        Batch
          .fromProtoV32(
            testedProtocolVersionValidation,
            BatchDeserializationContext(
              DecompressionPolicy.Cumulative(MaxBytesToDecompress(NonNegativeInt.tryCreate(limit))),
              testedSynchronizerLimits,
            ),
            protoBatch,
          )
          .flatMap(_.toClosedUncompressedBatchResult)

      // A budget that admits one envelope is not enough for two, even though each fits individually.
      decompressAll(perEnvelopeSize).left.value shouldBe a[
        ProtoDeserializationError.MaxBytesToDecompressExceeded
      ]
      // Doubling the budget admits both.
      decompressAll(2 * perEnvelopeSize).value.envelopes should have size 2
    }

    "apply a decompression bound set after parsing" in {
      val (batch, perEnvelopeSize) = twoIdenticalEnvelopeBatch
      val protoBatch = batch.toProtoV32

      def rebindAndDecompressAll(limit: Int) =
        // fromProtoV32 leaves the envelopes compressed, so the decompression bound can still be replaced afterwards.
        Batch
          .fromProtoV32(
            testedProtocolVersionValidation,
            BatchDeserializationContext(
              DecompressionPolicy.MaxValueUnsafe,
              testedSynchronizerLimits,
            ),
            protoBatch,
          )
          .map(
            Batch.withDecompressionPolicy(
              _,
              DecompressionPolicy.Cumulative(MaxBytesToDecompress(NonNegativeInt.tryCreate(limit))),
            )
          )
          .flatMap(_.toClosedUncompressedBatchResult)

      rebindAndDecompressAll(perEnvelopeSize).left.value shouldBe a[
        ProtoDeserializationError.MaxBytesToDecompressExceeded
      ]
      rebindAndDecompressAll(2 * perEnvelopeSize).value.envelopes should have size 2
    }

    "not charge the budget twice for copies of an envelope" in {
      val (batch, perEnvelopeSize) = twoIdenticalEnvelopeBatch
      val protoBatch = batch.toProtoV32

      val parsed = Batch
        .fromProtoV32(
          testedProtocolVersionValidation,
          BatchDeserializationContext(
            DecompressionPolicy.Cumulative(
              MaxBytesToDecompress(NonNegativeInt.tryCreate(2 * perEnvelopeSize))
            ),
            testedSynchronizerLimits,
          ),
          protoBatch,
        )
        .value

      // Decompressing an envelope and then a copy of it must only draw the budget once,
      // so all envelopes and their copies fit within the cumulative bound.
      parsed.envelopes.foreach { envelope =>
        envelope.toClosedUncompressedEnvelopeResult.value
        envelope
          .withRecipients(envelope.recipients)
          .toClosedUncompressedEnvelopeResult
          .value
      }
    }
  }

  /** A batch of two identical envelopes; also returns the decompressed size of one envelope. */
  private def twoIdenticalEnvelopeBatch: (Batch[ClosedUncompressedEnvelope], Int) = {
    val template = generators.generatorsProtocolSeq.closedUncompressedEnvelopeArb.arbitrary
      .pureApply(Gen.Parameters.default, Seed(0L))
    val payload = ByteString.copyFrom(new Array[Byte](64 * 1024))
    val envelope =
      ClosedUncompressedEnvelope.create(
        payload,
        template.recipients,
        Seq.empty,
        testedProtocolVersion,
      )
    val perEnvelopeSize =
      v31
        .EnvelopeWithoutRecipients(
          content = payload,
          signatures = Seq.empty[com.digitalasset.canton.crypto.v30.Signature],
        )
        .serializedSize
    (Batch.fromClosed(testedProtocolVersion, envelope, envelope), perEnvelopeSize)
  }

  /** A single-envelope batch whose envelope carries `numSignatures` signatures; also returns the
    * decompressed size of the envelope.
    */
  private def envelopeBatchWithSignatures(
      numSignatures: Int
  ): (Batch[ClosedUncompressedEnvelope], Int) = {
    val template = generators.generatorsProtocolSeq.closedUncompressedEnvelopeArb.arbitrary
      .pureApply(Gen.Parameters.default, Seed(0L))
    val payload = ByteString.copyFromUtf8("payload")
    val signatures = Seq.fill(numSignatures)(TestSignatures.noSignature)
    val envelope =
      ClosedUncompressedEnvelope.create(
        payload,
        template.recipients,
        signatures,
        testedProtocolVersion,
      )
    val envelopeSize =
      v31
        .EnvelopeWithoutRecipients(
          content = payload,
          signatures = signatures.map(_.toProtoV30),
        )
        .serializedSize
    (Batch.fromClosed(testedProtocolVersion, envelope), envelopeSize)
  }

  /** [[SynchronizerLimits]] identical to the default for [[testedProtocolVersion]], except for
    * `maxSignaturesPerEnvelope`.
    */
  private def synchronizerLimitsWithMaxSignaturesPerEnvelope(max: Int): SynchronizerLimits =
    testedSynchronizerLimits
      .focus(_.transactionProtocolLimits.maxSignaturesPerEnvelope)
      .replace(PositiveInt.tryCreate(max))

  // Creating proto from the domain object is easier, and a fixed seed makes a failure reproducible
  private def arbitraryBatch(): Batch[Envelope[?]] =
    generators.generatorsProtocolSeq.batchArb.arbitrary
      .pureApply(Gen.Parameters.default, Seed(0L))

  private lazy val batchDeserializationContext = BatchDeserializationContext(
    DecompressionPolicy.HardcodedDefault,
    testedSynchronizerLimits,
  )

  private def duplicated(compressedEnvelopes: ProtoUnvalidatedSeq[ByteString]): Seq[ByteString] = {
    val envelopes = ProtoValidation
      .validateLength(
        compressedEnvelopes,
        "compressed_envelopes",
        testedProtocolVersionValidation,
        ProtoValidation.MaxCollectionSize,
      )
      .value
    envelopes ++ envelopes
  }

  private lazy val differentNumberOfRecipientsAndEnvelopes = InvariantViolation(
    None,
    "The number of recipients is different from the number of envelopes.",
  )

  private lazy val recipients: Recipients = Recipients.cc(DefaultTestIdentities.participant1)

  private def envelopeWithDecompressedSize(decompressedSize: Int): ClosedUncompressedEnvelope =
    ClosedUncompressedEnvelope
      .create(
        ByteString.copyFromUtf8("payload"),
        recipients,
        Seq.empty,
        NonNegativeInt.tryCreate(decompressedSize),
        ProtocolVersionValidation.PV(testedProtocolVersion),
      )
      .value

  private lazy val encryptedViewMessage: EncryptedViewMessage[ViewType] =
    EncryptedViewMessageUtils.exampleEncryptedSingleView(TransactionViewType)(
      None,
      ViewHash(TestHash.digest(1)),
      NonEmpty.mk(
        Seq,
        AsymmetricEncrypted[SecureRandomness](
          ByteString.copyFromUtf8("ciphertext"),
          EncryptionAlgorithmSpec.RsaOaepSha256,
          Fingerprint.tryFromString("fingerprint"),
        ),
      ),
      ByteString.copyFromUtf8("view"),
      DefaultTestIdentities.physicalSynchronizerId,
      SymmetricKeyScheme.Aes128Gcm,
      testedProtocolVersion,
    )
}
