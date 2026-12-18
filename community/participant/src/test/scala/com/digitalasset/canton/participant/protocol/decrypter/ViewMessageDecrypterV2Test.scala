// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol.decrypter

import com.digitalasset.canton.BaseTestWordSpec
import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.crypto.{
  AsymmetricEncrypted,
  CryptoPureApi,
  Encrypted,
  EncryptionAlgorithmSpec,
  Fingerprint,
  SecureRandomness,
  SymmetricKey,
  SynchronizerSnapshotSyncCryptoApi,
  TestSignatures,
}
import com.digitalasset.canton.data.ViewType.TransactionViewType
import com.digitalasset.canton.data.{
  ByCiphertextId,
  FullTransactionViewTree,
  LightTransactionViewTree,
}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.logging.LogEntry
import com.digitalasset.canton.participant.protocol.submission.EncryptedViewMessageFactory
import com.digitalasset.canton.participant.sync.SyncServiceError.SyncServiceAlarm
import com.digitalasset.canton.protocol.messages.{EncryptedMultipleViews, EncryptedViewMessage}
import com.digitalasset.canton.protocol.{ExampleTransactionFactory, ViewHash}
import com.digitalasset.canton.sequencing.protocol.{MemberRecipient, OpenEnvelope, Recipients}
import com.digitalasset.canton.topology.client.{ForwardingTopologySnapshot, TopologySnapshotLoader}
import com.digitalasset.canton.topology.{KeyCollection, Member, ParticipantId}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.MaxBytesToDecompress
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.nonempty.{NonEmpty, NonEmptyUtil}
import com.google.protobuf.ByteString
import monocle.Monocle.toAppliedFocusOps

import scala.concurrent.ExecutionContext

class ViewMessageDecrypterV2Test extends BaseTestWordSpec with ViewMessageDecrypterTest {

  override protected def decryptRandomnessErrMessage(viewHashes: Seq[ViewHash]): String =
    s"Can't decrypt the randomness of the message with hash(es) $viewHashes whose encrypted " +
      s"randomness map lists one of my keys."

  private val bogusCiphertext = ByteString.fromHex("DEADBEEFDEADBEEFDEADBEEFDEADBEEF")

  private def mkRandomness(pureCrypto: CryptoPureApi): SecureRandomness =
    pureCrypto.generateSecureRandomness(pureCrypto.defaultSymmetricKeyScheme.keySizeInBytes)

  private def mkViewKeyData(
      viewKeyRandomness: SecureRandomness,
      views: Seq[LightTransactionViewTree],
      pureCrypto: CryptoPureApi,
      snapshot: SynchronizerSnapshotSyncCryptoApi,
  ): (SymmetricKey, Seq[AsymmetricEncrypted[SecureRandomness]]) = {
    val viewKey = pureCrypto
      .createSymmetricKey(viewKeyRandomness)
      .valueOrFail(
        "failed to derive symmetric view key"
      )
    val encryptedViewKeys = snapshot
      .encryptFor(
        viewKeyRandomness,
        informeeParticipantsOf(views.flatMap(_.informees).toSet, snapshot),
        deterministicEncryption =
          snapshot.crypto.staticSynchronizerParameters.enableTransparencyChecks,
      )
      .futureValueUS
      .valueOrFail("failed to encrypt view randomness")
      .values
      .toSeq
    (viewKey, encryptedViewKeys)
  }

  private def encrypt(
      lightViewTree: LightTransactionViewTree,
      randomness: SecureRandomness,
      pureCrypto: CryptoPureApi,
      snapshot: SynchronizerSnapshotSyncCryptoApi,
  ): EncryptedViewMessage[TransactionViewType.type] =
    EncryptedViewMessageFactory
      .encryptView(TransactionViewType)(
        lightViewTree,
        mkViewKeyData(randomness, Seq(lightViewTree), pureCrypto, snapshot),
        TestSignatures.noSignature,
        snapshot,
        testedProtocolVersion,
      )
      .futureValueUS
      .valueOrFail("failed to encrypt test view")

  private def buildEncryptedLeafViewMetadata(
      viewTree: FullTransactionViewTree,
      pureCrypto: CryptoPureApi,
      snapshot: SynchronizerSnapshotSyncCryptoApi,
  ): ViewMetadata = {
    val randomness = mkRandomness(pureCrypto)
    val lvt = LightTransactionViewTree
      .fromTransactionViewTreeUsingCiphertextIdReference(
        viewTree,
        Seq.empty,
        Map.empty,
        testedProtocolVersion,
      )
      .valueOrFail("failed to create sibling light view")
    val enc = encrypt(lvt, randomness, pureCrypto, snapshot)
    val ciphertextId = enc.computeCiphertextId(pureCrypto, testedProtocolVersion)
    ViewMetadata(
      viewTree.viewHash,
      randomness,
      enc,
      ByCiphertextId(ciphertextId, NonNegativeInt.zero),
    )
  }

  private case class ViewMetadata(
      viewHash: ViewHash,
      secureRandomness: SecureRandomness,
      ciphertext: EncryptedViewMessage[TransactionViewType.type],
      ciphertextId: ByCiphertextId,
  )

  private def buildNestedViewEnvelopes(
      parent1ViewTree: FullTransactionViewTree,
      child10ViewTreeOrMetadata: Either[
        FullTransactionViewTree,
        ViewMetadata,
      ],
      child11ViewTree: FullTransactionViewTree,
      child110ViewTreeOrMetadata: Either[
        FullTransactionViewTree,
        ViewMetadata,
      ],
      recipients: Recipients,
      pureCrypto: CryptoPureApi,
      snapshot: SynchronizerSnapshotSyncCryptoApi,
  ) = {

    val parent1Randomness = mkRandomness(pureCrypto)
    val child11Randomness = mkRandomness(pureCrypto)

    val ViewMetadata(child10ViewHash, child10Randomness, child10Enc, child10CiphertextId) =
      child10ViewTreeOrMetadata.fold(
        child10ViewTree => buildEncryptedLeafViewMetadata(child10ViewTree, pureCrypto, snapshot),
        identity,
      )

    val ViewMetadata(
      grandchild110ViewHash,
      grandchild110Randomness,
      grandchild110Enc,
      grandchild110CiphertextId,
    ) =
      child110ViewTreeOrMetadata.fold(
        child110ViewTree => buildEncryptedLeafViewMetadata(child110ViewTree, pureCrypto, snapshot),
        identity,
      )

    val child11Lvt = LightTransactionViewTree
      .fromTransactionViewTreeUsingCiphertextIdReference(
        child11ViewTree,
        Seq(grandchild110Randomness),
        Map(grandchild110ViewHash -> grandchild110CiphertextId),
        testedProtocolVersion,
      )
      .valueOrFail("failed to create cached child light view")
    val child11Enc = encrypt(child11Lvt, child11Randomness, pureCrypto, snapshot)
    val child11CiphertextId = child11Enc.computeCiphertextId(pureCrypto, testedProtocolVersion)

    val parentLvt = LightTransactionViewTree
      .fromTransactionViewTreeUsingCiphertextIdReference(
        parent1ViewTree,
        Seq(child10Randomness, child11Randomness),
        Map(
          child10ViewHash -> child10CiphertextId,
          child11ViewTree.viewHash -> ByCiphertextId(
            child11CiphertextId,
            NonNegativeInt.zero,
          ),
        ),
        testedProtocolVersion,
      )
      .valueOrFail("failed to create parent light view")
    val parentEnc = encrypt(parentLvt, parent1Randomness, pureCrypto, snapshot)

    NonEmptyUtil.fromUnsafe(
      Seq(parentEnc, child10Enc, child11Enc, grandchild110Enc).map(
        OpenEnvelope(_, recipients)(testedProtocolVersion)
      )
    )
  }

  private def genericDecrypterTests(enableTransparency: Boolean): Unit = {
    behave like viewMessageDecrypterTest(enableTransparency = enableTransparency)

    "decrypt only the first randomness entry for our key, ignoring later ones" in {
      val env = new Env(enableTransparency = enableTransparency)
      import env.*

      val modifiedEnvelopeIncorrectRandomnessAfter =
        OpenEnvelope(
          encryptedViewMessage(child)
            .focus(_.viewEncryptionKeyRandomness)
            .modify(v => v :+ v.head.copy[SecureRandomness](ciphertext = bogusCiphertext)),
          recipients,
        )(testedProtocolVersion)

      val decryptedViewsAft = loggerFactory.assertLogs(
        decrypter
          .decryptViews(
            NonEmpty.mk(Seq, modifiedEnvelopeIncorrectRandomnessAfter),
            snapshot,
            defaultSynchronizerLimits,
          )
          .futureValueUS
          .valueOrFail("failed transaction"),
        _.shouldBeCantonError(SyncServiceAlarm, _ should include(nonInformeeKeyAlarm)),
      )

      env.checkDecryptedViews(decryptedViewsAft, nbrViews = 1)

      val modifiedEnvelopeIncorrectRandomnessFirst =
        OpenEnvelope(
          encryptedViewMessage(child)
            .focus(_.viewEncryptionKeyRandomness)
            .modify(v =>
              (v :+ v.head.copy[SecureRandomness](ciphertext = bogusCiphertext)).reverse
            ),
          recipients,
        )(testedProtocolVersion)

      if (enableTransparency) {
        val decryptedViewsBef = decrypter
          .decryptViews(
            NonEmpty.mk(Seq, modifiedEnvelopeIncorrectRandomnessFirst),
            snapshot,
            defaultSynchronizerLimits,
          )
          .futureValueUS
          .value

        decryptedViewsBef.views shouldBe empty
        decryptedViewsBef.decryptionErrors.loneElement.show should include(
          "SyncCryptoDecryptError(\n  FailedToDecrypt(\n    org.bouncycastle.jcajce.provider.util.BadBlockException"
        )
      } else {
        loggerFactory
          .assertInternalErrorAsyncUS[IllegalArgumentException](
            decrypter
              .decryptViews(
                NonEmpty.mk(Seq, modifiedEnvelopeIncorrectRandomnessFirst),
                snapshot,
                defaultSynchronizerLimits,
              )
              .value,
            _.getMessage should startWith(
              s"Can't decrypt the randomness of the message with hash(es) ${encryptedViewMessage(child).viewHashes} whose encrypted randomness map lists one of my keys. " +
                s"SyncCryptoDecryptError(\n  FailedToDecrypt(\n    org.bouncycastle.jcajce.provider.util.BadBlockException"
            ),
          )
          .futureValueUS
      }
    }

    "decrypt both copies of a view that is sent twice with different randomnesses" in {
      val env = new Env(
        // We override the interceptFullTree method to capture the full tree and return a duplicate
        // of the same view (child view). Within `Env`, we use two different randomness values (i.e. keys)
        // for each index in the full view tree list.
        interceptFullTree = trees => Seq(trees(1), trees(1)),
        // Make sure the two views have no children.
        interceptSubviewKeyRandomness = _ => Seq(Seq.empty, Seq.empty),
        enableTransparency = enableTransparency,
      )

      // Each copy is identified by its ciphertext ID and key, so both are kept. Building the full view
      // trees reports the extra copy as a duplicate.
      import env.*
      val decryptedViews = decrypter
        .decryptViews(allEnvelopes, snapshot, defaultSynchronizerLimits)
        .futureValueUS
        .value

      decryptedViews.decryptionErrors shouldBe empty
      decryptedViews.views.map(_.view.unwrap).distinct.loneElement
      decryptedViews.views.flatMap(_.referenceO).distinct should have size 2
    }

    "decrypt an envelope sent twice only once and warn about the duplicate" in {
      val env = new Env(enableTransparency = enableTransparency)
      import env.*

      val decryptedViews = loggerFactory.assertLoggedWarningsAndErrorsSeq(
        decrypter
          .decryptViews(
            onlyChildEnvelopes ++ onlyChildEnvelopes,
            snapshot,
            defaultSynchronizerLimits,
          )
          .futureValueUS
          .value,
        entries =>
          LogEntry.assertLogSeq(
            Seq(
              (
                entry => {
                  entry.shouldBeCantonErrorCode(SyncServiceAlarm)
                  entry.warningMessage should include(
                    s"Discarding 1 duplicate envelope(s) for participant $participantId"
                  )
                },
                "Message should contain a warning about discarding duplicate envelope",
              )
            )
          )(entries),
      )
      env.checkDecryptedViews(decryptedViews, nbrViews = 1)
    }

    // A node that receives only some of the envelopes sharing a ciphertext cannot notice the
    // conflict, so the decrypter must not reject any of them and instead decrypts each envelope
    // separately.
    "emit a view per envelope if envelopes share the same ciphertext and randomness but differ in their metadata" in {
      val env = new Env(enableTransparency = enableTransparency)
      import env.*

      // Keep the same encrypted payload (same ciphertext ID), but change the envelope metadata.
      val differentRecipients = Recipients.cc(participantId, ParticipantId("another-participant"))
      val modifiedEnvelope =
        OpenEnvelope(encryptedViewMessage(child), differentRecipients)(testedProtocolVersion)

      val decryptedViews = decrypter
        .decryptViews(
          onlyChildEnvelopes ++ Seq(modifiedEnvelope),
          snapshot,
          defaultSynchronizerLimits,
        )
        .futureValueUS
        .value

      decryptedViews.decryptionErrors shouldBe empty
      decryptedViews.views.map(_.view.unwrap) shouldBe Seq.fill(2)(lightTree(child))
      decryptedViews.views.map(_.view.recipients).toSet shouldBe Set(
        recipients,
        differentRecipients,
      )
      decryptedViews.views.map(_.referenceO.map(_.reference)).distinct.loneElement
    }

    "report a message with a missing randomness entry for any of our keys as malformed" in {
      val env = new Env(
        interceptEncryptedViewKeys = _.map(encryptedKey =>
          encryptedKey
            .focus(_.encryptedFor)
            .replace(Fingerprint.tryFromString("Nudelsuppe"))
        ),
        enableTransparency = enableTransparency,
      )
      import env.*

      val decryptedViews = decrypter
        .decryptViews(onlyChildEnvelopes, snapshot, defaultSynchronizerLimits)
        .futureValueUS
        .value

      decryptedViews.views shouldBe empty
      val errors = decryptedViews.decryptionErrors.map(_.show)
      errors.exists(_.contains("MissingParticipantKey")) shouldBe true
    }

    "report error if the randomness listed in the parent fails to decrypt the view" in {
      val dummyRandomness = SecureRandomness
        .fromByteString(16)(ByteString.fromHex("DEADBEEFDEADBEEFDEADBEEFDEADBEEF"))
        .value

      // We intercept the subview key randomness listed in the parent view and replace it with dummy randomness
      // that fails when used to decrypt the child view.
      val env = new Env(
        interceptSubviewKeyRandomness = _ => Seq(Seq(dummyRandomness), Seq.empty),
        enableTransparency = enableTransparency,
      )
      import env.*

      // The child is valid with its own randomness. The parent is emitted too, even though its
      // subview key does not decrypt the child.
      val decryptedViews = decrypter
        .decryptViews(allEnvelopes, snapshot, defaultSynchronizerLimits)
        .futureValueUS
        .value

      decryptedViews.views.map(_.view.unwrap) should contain theSameElementsAs Seq(
        lightTree(parent),
        lightTree(child),
      )
      val errors = decryptedViews.decryptionErrors.map(_.show)
      errors.exists(_.contains("SymmetricDecryptError")) shouldBe true
    }

    "keep the correctly encrypted envelope and report an error for a duplicate that lists the wrong randomness" in {
      val env = new Env(enableTransparency = enableTransparency)
      import env.*

      // Same ciphertext (i.e. same ciphertext ID), but the randomness encrypted for this
      // participant is a different one
      val otherRandomness = mkRandomness(jceCrypto.pureCrypto)
      val otherEncryptedRandomness = snapshot
        .encryptFor(
          otherRandomness,
          informeeParticipantsOf(lightTree(child).informees, snapshot),
          deterministicEncryption = enableTransparency,
        )
        .futureValueUS
        .valueOrFail("failed to encrypt other randomness")
        .values
        .toSeq
      val modifiedEnvelope =
        onlyChildEnvelopes.head1
          .focus(_.protocolMessage.viewEncryptionKeyRandomness)
          .replace(NonEmptyUtil.fromUnsafe(otherEncryptedRandomness))
      val decryptedViews = decrypter
        .decryptViews(
          onlyChildEnvelopes ++ Seq(modifiedEnvelope),
          snapshot,
          defaultSynchronizerLimits,
        )
        .futureValueUS
        .value

      decryptedViews.views.map(_.view.unwrap) shouldBe Seq(lightTree(child))
      decryptedViews.decryptionErrors
        .map(_.show)
        .exists(
          _.contains("SymmetricDecryptError")
        ) shouldBe true
    }

    "decrypt a subview from every envelope that carries its ciphertext" in {
      val env = new Env(enableTransparency = enableTransparency)
      import env.*

      val differentRecipients = Recipients.cc(ParticipantId("another-participant"))
      val modifiedChildEnvelope =
        OpenEnvelope(encryptedViewMessage(child), differentRecipients)(testedProtocolVersion)

      // A node that receives only some of the envelopes sharing a ciphertext cannot notice the
      // conflict, so the decrypter must not reject any of them and instead decrypts each envelope
      // separately.
      val decryptedViews = decrypter
        .decryptViews(
          allEnvelopes ++ Seq(modifiedChildEnvelope),
          snapshot,
          defaultSynchronizerLimits,
        )
        .futureValueUS
        .value

      decryptedViews.decryptionErrors shouldBe empty
      val childViews = decryptedViews.views.filter(_.view.unwrap == lightTree(child))
      childViews.map(_.view.recipients).toSet shouldBe Set(recipients, differentRecipients)
      childViews.map(_.referenceO.map(_.reference)).distinct.loneElement
      decryptedViews.views.count(_.view.unwrap == lightTree(parent)) shouldBe 1
    }

    // Several parents may reference the same subview envelope with the same key. The subview is
    // emitted only once, not once per parent.
    "emit a shared subview once if several parents reference it with the same key" in {
      val env = new Env(enableTransparency = enableTransparency)
      import env.*

      // Two envelopes with the parent's ciphertext, so both reference the child with the same key.
      val otherRecipients = Recipients.cc(participantId, ParticipantId("another-participant"))
      val otherParentEnvelope =
        OpenEnvelope(encryptedViewMessage(parent), otherRecipients)(testedProtocolVersion)

      val decryptedViews = decrypter
        .decryptViews(
          NonEmptyUtil.fromUnsafe(
            Seq(allEnvelopes(parent), otherParentEnvelope, allEnvelopes(child))
          ),
          snapshot,
          defaultSynchronizerLimits,
        )
        .futureValueUS
        .value

      decryptedViews.decryptionErrors shouldBe empty
      decryptedViews.views
        .filter(_.view.unwrap == lightTree(parent))
        .map(_.view.recipients) should contain theSameElementsAs Seq(recipients, otherRecipients)
      decryptedViews.views.count(_.view.unwrap == lightTree(child)) shouldBe 1
    }

    // Whether a node receives a subview envelope depends on the recipients chosen by the submitter,
    // so a missing subview envelope is not a decryption error.
    "emit the parent without errors if its subview envelope was not received" in {
      val env = new Env(enableTransparency = enableTransparency)
      import env.*

      val decryptedViews = decrypter
        .decryptViews(
          NonEmpty(Seq, allEnvelopes(parent)),
          snapshot,
          defaultSynchronizerLimits,
        )
        .futureValueUS
        .value

      decryptedViews.decryptionErrors shouldBe empty
      decryptedViews.views.map(_.view.unwrap) shouldBe Seq(lightTree(parent))
    }

    // Tree shape used below:
    //
    //          Node(1)
    //         /       \
    //     Node(10)  Node(11)
    //                  |
    //               Node(110)
    //
    // The test makes 110 fail to decrypt. The decrypter does not propagate the failure: it still
    // emits 1, 10 and 11 and only reports the error for 110. Building the full view trees later
    // will eventually report 11 and 1 as incomplete.
    "emit the ancestors and report the error if a descendant fails to decrypt" in {
      implicit val traceContext: TraceContext = TraceContext.empty

      val env = new Env(enableTransparency = enableTransparency)
      import env.*

      val pureCrypto = jceCrypto.pureCrypto
      val example = new ExampleTransactionFactory(pureCrypto)().MultipleRootsAndViewNestings

      val grandchild110Randomness = mkRandomness(pureCrypto)
      val grandchildLvt = LightTransactionViewTree
        .fromTransactionViewTreeUsingCiphertextIdReference(
          example.transactionViewTree110,
          Seq.empty,
          Map.empty,
          testedProtocolVersion,
        )
        .valueOrFail("failed to create grandchild light view")
      val grandchild110InvalidEnc =
        encrypt(grandchildLvt, grandchild110Randomness, pureCrypto, snapshot)
          .focus(_.encryptedViews.viewTrees)
          .replace(
            Encrypted.fromByteString(ByteString.copyFromUtf8("invalid ciphertext"))
          )

      val allEnvelopes = buildNestedViewEnvelopes(
        example.transactionViewTree1,
        Left(example.transactionViewTree10),
        example.transactionViewTree11,
        Right(
          ViewMetadata(
            example.transactionViewTree110.viewHash,
            grandchild110Randomness,
            grandchild110InvalidEnc,
            ByCiphertextId(
              grandchild110InvalidEnc.computeCiphertextId(pureCrypto, testedProtocolVersion),
              NonNegativeInt.zero,
            ),
          )
        ),
        recipients,
        pureCrypto,
        snapshot,
      )

      val decryptedViews = decrypter
        .decryptViews(allEnvelopes, snapshot, defaultSynchronizerLimits)
        .futureValueUS
        .valueOrFail("failed transaction")

      // Parents are emitted even if a subview fails to decrypt. Later stages drop them if no
      // usable copy of the subview is left.
      val decryptedViewHashes = decryptedViews.views.map(_.view.unwrap.viewHash).toSet
      decryptedViewHashes shouldBe Set(
        example.transactionViewTree1.viewHash,
        example.transactionViewTree10.viewHash,
        example.transactionViewTree11.viewHash,
      )

      val errors = decryptedViews.decryptionErrors.map(_.show)
      errors.exists(
        _.contains(
          "SymmetricDecryptError(FailedToDecrypt"
        )
      ) shouldBe true
    }

    // Tree shape used below:
    //
    //  Node(0)        Node(1)
    //                /       \
    //            Node(10)  Node(11)
    //                        |
    //                      Node(110)
    //
    // The test encrypts the views 0 and 110 into a single grouped view message.
    "decrypt grouped encrypted subviews message with multiple views" in {
      implicit val traceContext: TraceContext = TraceContext.empty

      val env = new Env(enableTransparency = false)
      import env.*

      val pureCrypto = jceCrypto.pureCrypto
      val example = new ExampleTransactionFactory(pureCrypto)().MultipleRootsAndViewNestings

      val grandchild110Lvt = LightTransactionViewTree
        .fromTransactionViewTreeUsingCiphertextIdReference(
          example.transactionViewTree110,
          Seq.empty,
          Map.empty,
          testedProtocolVersion,
        )
        .valueOrFail("failed to create grandchild light view")
      val rootOLvt = LightTransactionViewTree
        .fromTransactionViewTreeUsingCiphertextIdReference(
          example.transactionViewTree0,
          Seq.empty,
          Map.empty,
          testedProtocolVersion,
        )
        .valueOrFail("failed to create sibling grouped light view")

      val groupRandomness = mkRandomness(pureCrypto)
      val (groupKey, groupEncryptedRandomness) =
        mkViewKeyData(groupRandomness, Seq(rootOLvt, grandchild110Lvt), pureCrypto, snapshot)
      val (groupEncryptedViews, groupDecompressedSize) =
        EncryptedMultipleViews
          .compressAndEncryptViews(
            pureCrypto,
            groupKey,
            TransactionViewType,
          )(
            NonEmpty(Seq, rootOLvt, grandchild110Lvt),
            MaxBytesToDecompress.HardcodedDefault,
          )
          .valueOrFail("failed to encrypt grouped views")
      val groupEncMessage = EncryptedViewMessage(
        groupEncryptedViews,
        NonEmpty(Seq, rootOLvt.viewHash, grandchild110Lvt.viewHash),
        NonEmptyUtil.fromUnsafe(groupEncryptedRandomness),
        grandchild110Lvt.psid.parseAsPhysical().value,
        pureCrypto.defaultSymmetricKeyScheme,
        Some(TestSignatures.noSignature),
        testedProtocolVersion,
        groupDecompressedSize,
      )
      val allEnvelopes = buildNestedViewEnvelopes(
        example.transactionViewTree1,
        Left(example.transactionViewTree10),
        example.transactionViewTree11,
        Right(
          ViewMetadata(
            example.transactionViewTree110.viewHash,
            groupRandomness,
            groupEncMessage,
            ByCiphertextId(
              groupEncMessage.computeCiphertextId(pureCrypto, testedProtocolVersion),
              // the grouped view message contains two views
              // and the grandchild110 view is the second position, so its index is 1
              NonNegativeInt.one,
            ),
          )
        ),
        recipients,
        pureCrypto,
        snapshot,
      )

      val decryptedViews = decrypter
        .decryptViews(allEnvelopes, snapshot, defaultSynchronizerLimits)
        .futureValueUS
        .valueOrFail("failed transaction")

      val decryptedViewHashes = decryptedViews.views.map(_.view.unwrap.viewHash).toSet

      decryptedViewHashes shouldBe Set(
        example.transactionViewTree0.viewHash,
        example.transactionViewTree1.viewHash,
        example.transactionViewTree10.viewHash,
        example.transactionViewTree11.viewHash,
        example.transactionViewTree110.viewHash,
      )
      decryptedViews.decryptionErrors shouldBe empty
    }

    "report a malformed message if an informee participant has no randomness entry" in {
      val env = new Env(enableTransparency = enableTransparency)
      import env.*

      // Keep only our own entry, dropping those of the other informee participants
      val ownKeyIds =
        snapshot.ipsSnapshot.encryptionKeys(participantId).futureValueUS.map(_.id).toSet
      val envelopeWithOnlyOwnEntry = onlyChildEnvelopes.head1
        .focus(_.protocolMessage.viewEncryptionKeyRandomness)
        .modify(entries =>
          NonEmptyUtil.fromUnsafe(entries.filter(e => ownKeyIds.contains(e.encryptedFor)))
        )

      val decryptedViews =
        decrypter
          .decryptViews(
            NonEmpty(Seq, envelopeWithOnlyOwnEntry),
            snapshot,
            defaultSynchronizerLimits,
          )
          .futureValueUS
          .valueOrFail("failed transaction")

      decryptedViews.views shouldBe empty
      decryptedViews.decryptionErrors
        .map(_.show)
        .exists(
          _.contains("MissingParticipantKeyInRandomnessMap")
        ) shouldBe true
    }

    "report malformed if there is an encryption algorithm specification that is not supported" in {
      val env = new Env(
        enableTransparency = enableTransparency,
        interceptEncryptedViewKeys = viewKeys =>
          // Corrupt another informee participant's entry (our own entry comes first)
          viewKeys.updated(
            1,
            viewKeys(1).copy[SecureRandomness](
              encryptionAlgorithmSpec = EncryptionAlgorithmSpec.RsaOaepSha256
            ),
          ),
      )
      import env.*

      val decryptedViews = decrypter
        .decryptViews(onlyChildEnvelopes, snapshot, defaultSynchronizerLimits)
        .futureValueUS
        .valueOrFail("failed transaction")

      decryptedViews.views shouldBe empty
      decryptedViews.decryptionErrors.loneElement.show should include(
        "UnsupportedEncryptionAlgorithmSpecs"
      )
    }

    "report a message as malformed if an envelope lists a view hash that differs from the decrypted view hash" in {
      val env = new Env(
        interceptEncryptedViewMessages = { encryptedViewMessages =>
          val sharedViewHash = encryptedViewMessages.head.viewHashes.head1
          // Force all encrypted view messages to share the same view hash
          encryptedViewMessages.map {
            _.copy(viewHashes = NonEmptyUtil.fromUnsafe(Seq(sharedViewHash)))
          }
        },
        enableTransparency = enableTransparency,
      )
      import env.*

      val decryptedViews = decrypter
        .decryptViews(allEnvelopes, snapshot, defaultSynchronizerLimits)
        .futureValueUS
        .valueOrFail("failed transaction")

      val errors = decryptedViews.decryptionErrors.map(_.show)
      decryptedViews.views.loneElement.view.unwrap shouldBe lightTree(parent)
      errors.loneElement should include("ViewHashesMismatch")
    }

    "report a message as malformed if an envelope lists more view hashes than it has view trees" in {
      val env = new Env(
        interceptEncryptedViewMessages = { encryptedViewMessages =>
          // Repeat a valid hash: every decrypted hash is listed, but the sizes differ
          encryptedViewMessages.map { message =>
            message.copy(viewHashes =
              NonEmptyUtil.fromUnsafe(message.viewHashes.forgetNE :+ message.viewHashes.head1)
            )
          }
        },
        enableTransparency = enableTransparency,
      )
      import env.*

      val decryptedViews = decrypter
        .decryptViews(allEnvelopes, snapshot, defaultSynchronizerLimits)
        .futureValueUS
        .valueOrFail("failed transaction")

      val errors = decryptedViews.decryptionErrors.map(_.show)
      decryptedViews.views shouldBe empty
      errors.exists(_.contains("ViewHashesMismatch")) shouldBe true
    }
  }

  // The entry of the participant under test comes first in the randomness map
  private def corruptOwnEntry(
      viewKeys: Seq[AsymmetricEncrypted[SecureRandomness]]
  ): Seq[AsymmetricEncrypted[SecureRandomness]] =
    viewKeys.updated(0, viewKeys.head.copy[SecureRandomness](ciphertext = bogusCiphertext))

  "A ViewMessageDecrypter version 2 (using ciphertext ID)" must {
    if (testedProtocolVersion >= ProtocolVersion.transparencyAndCiphertextId) {

      "with transparency checks disabled" should {
        genericDecrypterTests(enableTransparency = false)

        "crash if the randomness entry for our key does not decrypt" in {
          val env = new Env(
            interceptEncryptedViewKeys = corruptOwnEntry,
            enableTransparency = false,
          )
          import env.*

          // Without transparency checks, the other informees may accept the message, so treating it
          // as malformed could fork the ledger.
          loggerFactory
            .assertInternalErrorAsyncUS[IllegalArgumentException](
              decrypter
                .decryptViews(onlyChildEnvelopes, snapshot, defaultSynchronizerLimits)
                .value,
              _.getMessage should startWith(
                s"Can't decrypt the randomness of the message with hash(es) ${encryptedViewMessage(child).viewHashes} whose encrypted randomness map lists one of my keys. " +
                  s"SyncCryptoDecryptError(\n  FailedToDecrypt(\n    org.bouncycastle.jcajce.provider.util.BadBlockException"
              ),
            )
            .futureValueUS
        }

        "ignore extra randomness entries after ours, even if they are malformed" in {
          val bogusRecipientKey = Fingerprint.tryFromString("Nudelsuppe")

          val env = new Env(
            interceptEncryptedViewKeys = viewKeys =>
              viewKeys ++ Seq(
                viewKeys.head.copy[SecureRandomness](encryptedFor = bogusRecipientKey),
                viewKeys.head.copy[SecureRandomness](ciphertext = bogusCiphertext),
              ),
            enableTransparency = false,
          )
          import env.*

          // The entry for the bogus key is ignored with an alarm. The entry with the bogus
          // ciphertext is not noticed, as transparency checks are disabled.
          val decryptedViews = loggerFactory.assertLogs(
            decrypter
              .decryptViews(onlyChildEnvelopes, snapshot, defaultSynchronizerLimits)
              .futureValueUS
              .valueOrFail("failed transaction"),
            _.shouldBeCantonError(SyncServiceAlarm, _ should include(nonInformeeKeyAlarm)),
          )

          checkDecryptedViews(decryptedViews, nbrViews = 1L)
        }
      }

      "with transparency checks enabled" should {
        genericDecrypterTests(enableTransparency = true)

        "report a message as malformed if the randomness entry for our key does not decrypt" in {
          val env = new Env(
            interceptEncryptedViewKeys = corruptOwnEntry,
            enableTransparency = true,
          )
          import env.*

          // All other informees fail their transparency check for our entry and drop the message too
          val decryptedViews = decrypter
            .decryptViews(onlyChildEnvelopes, snapshot, defaultSynchronizerLimits)
            .futureValueUS
            .valueOrFail("failed transaction")

          decryptedViews.views shouldBe empty
          decryptedViews.decryptionErrors.loneElement.show should include(
            "SyncCryptoDecryptError(\n  FailedToDecrypt(\n    org.bouncycastle.jcajce.provider.util.BadBlockException"
          )
        }

        "ignore, with an alarm, a randomness entry for a key that does not belong to any informee" in {
          val bogusRecipientKey = Fingerprint.tryFromString("Nudelsuppe")

          val env = new Env(
            interceptEncryptedViewKeys = viewKeys =>
              viewKeys :+ viewKeys.head.copy[SecureRandomness](
                encryptedFor = bogusRecipientKey
              ),
            enableTransparency = true,
          )
          import env.*

          val decryptedViews = loggerFactory.assertLogs(
            decrypter
              .decryptViews(onlyChildEnvelopes, snapshot, defaultSynchronizerLimits)
              .futureValueUS
              .valueOrFail("failed transaction"),
            _.shouldBeCantonError(SyncServiceAlarm, _ should include(nonInformeeKeyAlarm)),
          )

          checkDecryptedViews(decryptedViews, nbrViews = 1L)
        }

        "report a message as malformed if another informee's randomness fails the transparency check" in {
          val env = new Env(
            interceptEncryptedViewKeys = viewKeys =>
              // Corrupt another informee participant's entry (our own entry comes first)
              viewKeys.updated(1, viewKeys(1).copy[SecureRandomness](ciphertext = bogusCiphertext)),
            enableTransparency = true,
          )
          import env.*

          val decryptedViews =
            decrypter
              .decryptViews(onlyChildEnvelopes, snapshot, defaultSynchronizerLimits)
              .futureValueUS
              .valueOrFail("failed transaction")
          val errors = decryptedViews.decryptionErrors.map(_.show)
          val childMessage = onlyChildEnvelopes.head1.protocolMessage
          val viewContext = s"for message with hash(es) ${childMessage.viewHashes.head1}"

          decryptedViews.views shouldBe empty
          errors.exists(
            _.contains(
              s"Re-encrypted randomness does not match the encrypted randomness for recipient key ID ${childMessage.viewEncryptionKeyRandomness(1).encryptedFor} $viewContext"
            )
          ) shouldBe true
        }

        /* We add another valid key for an existing informee participant and generate a new topology snapshot
         * that includes the additional key. We then add another valid encrypted randomness to the message
         * encrypted with the newly added key. Transparency checks will re-encrypt the view
         * randomness for both keys and accept the message since the ciphertexts match.
         */
        "pass transparency checks with multiple valid encrypted randomness entries" in {
          implicit val traceContext: TraceContext = TraceContext.empty

          val env = new Env(enableTransparency = true)
          import env.*

          val childEnvelope = onlyChildEnvelopes.head1

          val participantRecipient = childEnvelope.recipients.allRecipients.collectFirst {
            case MemberRecipient(member) => member
          }.value

          val extraEncryptionKey = jceCrypto
            .generateEncryptionKey()
            .futureValueUS
            .valueOrFail("failed to generate additional encryption key")

          val baseTopologySnapshot = snapshot.ipsSnapshot.asInstanceOf[TopologySnapshotLoader]

          // Create a new topology snapshot that includes an additional encryption key for the participant recipient
          val topologyWithExtraKey =
            new ForwardingTopologySnapshot(
              baseTopologySnapshot.timestamp,
              baseTopologySnapshot,
              loggerFactory,
            ) {
              private implicit val ec: ExecutionContext = executorService

              private def appendKeyIfRecipient(owner: Member, keys: KeyCollection) =
                if (owner == participantRecipient)
                  keys.copy(encryptionKeys = keys.encryptionKeys :+ extraEncryptionKey)
                else keys

              override def allKeys(owner: Member)(implicit
                  traceContext: TraceContext
              ): FutureUnlessShutdown[KeyCollection] =
                super.allKeys(owner).map(appendKeyIfRecipient(owner, _))(ec)

              override def allKeys(members: Seq[Member])(implicit
                  traceContext: TraceContext
              ): FutureUnlessShutdown[Map[Member, KeyCollection]] =
                super
                  .allKeys(members)
                  .map(_.map { case (member, keys) =>
                    member -> appendKeyIfRecipient(member, keys)
                  })(ec)
            }

          val snapshotWithExtraKey = new SynchronizerSnapshotSyncCryptoApi(
            snapshot.psid,
            topologyWithExtraKey,
            snapshot.crypto,
            snapshot.syncCryptoSigner,
            snapshot.syncCryptoVerifier,
            loggerFactory,
          )

          val childMessage = childEnvelope.protocolMessage
          val extraEncryptedRandomness = snapshotWithExtraKey.pureCrypto
            .encryptDeterministicWith(
              randomness(child),
              extraEncryptionKey,
              childMessage.viewEncryptionKeyRandomness.head1.encryptionAlgorithmSpec,
            )
            .valueOrFail("failed to encrypt child view randomness with the extra key")

          val childMessageWithAdditionalCorrectKey = childMessage.copy(
            viewEncryptionKeyRandomness =
              childMessage.viewEncryptionKeyRandomness :+ extraEncryptedRandomness
          )

          val envelopesWithAdditionalCorrectKey = NonEmptyUtil.fromUnsafe(
            Seq(childEnvelope.copy(protocolMessage = childMessageWithAdditionalCorrectKey))
          )

          // The entry for the participant's second key is valid, but it is ignored because the
          // participant decrypts its first entry. So we expect the alarm.
          val decryptedViews = loggerFactory.assertLogs(
            decrypter
              .decryptViews(
                envelopesWithAdditionalCorrectKey,
                snapshotWithExtraKey,
                defaultSynchronizerLimits,
              )
              .futureValueUS
              .valueOrFail("failed transaction"),
            _.shouldBeCantonError(SyncServiceAlarm, _ should include(nonInformeeKeyAlarm)),
          )

          checkDecryptedViews(decryptedViews, nbrViews = 1L)
        }
      }
    }
  }
}
