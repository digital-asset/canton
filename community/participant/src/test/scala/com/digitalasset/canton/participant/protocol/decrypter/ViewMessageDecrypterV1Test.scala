// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol.decrypter

import com.digitalasset.canton.crypto.{Fingerprint, SecureRandomness}
import com.digitalasset.canton.protocol.ViewHash
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.canton.{BaseTestWordSpec, ProtocolVersionChecksAnyWordSpec}
import com.digitalasset.nonempty.NonEmptyUtil
import com.google.protobuf.ByteString
import monocle.macros.syntax.lens.*
import org.scalatest.Assertion

class ViewMessageDecrypterV1Test
    extends BaseTestWordSpec
    with ViewMessageDecrypterTest
    with ProtocolVersionChecksAnyWordSpec {

  override protected def decryptRandomnessErrMessage(viewHashes: Seq[ViewHash]): String =
    s"Can't decrypt the randomness of the message with hash(es) $viewHashes " +
      s"where I'm allegedly an informee."

  private def failsWithMultipleEncryptionKeys(env: Env): Assertion = {
    import env.*
    loggerFactory
      .assertInternalErrorAsyncUS[IllegalArgumentException](
        decrypter.decryptViews(allEnvelopes, snapshot, defaultSynchronizerLimits).value,
        _.getMessage should include("has multiple encryption keys associated with it"),
      )
      .futureValueUS
    succeed
  }

  "A ViewMessageDecrypter version 1 (unique view hashes)" must {
    if (testedProtocolVersion < ProtocolVersion.transparencyAndCiphertextId) {
      behave like viewMessageDecrypterTest(enableTransparency = false)

      // Note: it would be desirable to filter out envelopes with decryption errors instead of failing.
      "crash if the randomness entry for our key does not decrypt" in {
        val env = new Env(
          interceptEncryptedViewKeys = _.map(encryptedKey =>
            encryptedKey
              .focus(_.ciphertext)
              .replace(ByteString.fromHex("DEADBEEFDEADBEEFDEADBEEFDEADBEEF"))
          ),
          enableTransparency = false,
        )
        import env.*

        loggerFactory
          .assertInternalErrorAsyncUS[IllegalArgumentException](
            decrypter.decryptViews(onlyChildEnvelopes, snapshot, defaultSynchronizerLimits).value,
            _.getMessage should startWith(
              s"Can't decrypt the randomness of the message with hash(es) ${encryptedViewMessage(child).viewHashes} where I'm allegedly an informee. " +
                s"SyncCryptoDecryptError(\n  FailedToDecrypt(\n    org.bouncycastle.jcajce.provider.util.BadBlockException"
            ),
          )
          .futureValueUS
      }

      // Note: it would be desirable to filter out envelopes with decryption errors instead of failing.
      "crash if the first encrypted randomness entry is malformed, even if a later one is valid" in {

        val bogusCiphertext = ByteString.fromHex("DEADBEEFDEADBEEFDEADBEEFDEADBEEF")

        val env = new Env(
          interceptEncryptedViewKeys = viewKeys =>
            viewKeys.head.copy[SecureRandomness](ciphertext = bogusCiphertext) +: viewKeys,
          enableTransparency = false,
        )
        import env.*

        loggerFactory
          .assertInternalErrorAsyncUS[IllegalArgumentException](
            decrypter.decryptViews(onlyChildEnvelopes, snapshot, defaultSynchronizerLimits).value,
            _.getMessage should startWith(
              s"Can't decrypt the randomness of the message with hash(es) ${encryptedViewMessage(child).viewHashes} where I'm allegedly an informee. " +
                s"SyncCryptoDecryptError(\n  FailedToDecrypt(\n    org.bouncycastle.jcajce.provider.util.BadBlockException"
            ),
          )
          .futureValueUS
      }

      // Note: It would be desirable to filter out envelopes that use unknown keys (according to the topology state)
      "crash if no randomness entry is for one of our keys" in {
        val env = new Env(
          interceptEncryptedViewKeys = _.map(encryptedKey =>
            encryptedKey
              .focus(_.encryptedFor)
              .replace(Fingerprint.tryFromString("Nudelsuppe"))
          ),
          enableTransparency = false,
        )
        import env.*
        loggerFactory
          .assertInternalErrorAsyncUS[IllegalArgumentException](
            decrypter.decryptViews(onlyChildEnvelopes, snapshot, defaultSynchronizerLimits).value,
            _.getMessage shouldBe decryptRandomnessErrMessage(
              encryptedViewMessage(child).viewHashes
            ) +
              " MissingParticipantKey(PAR::participant::default)",
          )
          .futureValueUS
        succeed
      }

      // V1 identifies views by view hash and fails on a view with several encryption keys.
      // Note: It is desirable to keep the child view and discard the parent view in this case.
      "crash if the parent lists a different randomness for a subview than the subview's own" in {
        val dummyRandomness = SecureRandomness
          .fromByteString(16)(ByteString.fromHex("DEADBEEFDEADBEEFDEADBEEFDEADBEEF"))
          .value

        // We intercept the subview key randomness listed in the parent view and replace it with dummy randomness
        // that fails when used to decrypt the child view.
        val env = new Env(
          interceptSubviewKeyRandomness = _ => Seq(Seq(dummyRandomness), Seq.empty),
          enableTransparency = false,
        )
        failsWithMultipleEncryptionKeys(env)
      }

      // Note: it would be desirable to keep the messages instead.
      "crash if the same view is sent twice with different randomnesses" in {
        val env = new Env(
          // We override the interceptFullTree method to capture the full tree and return a duplicate
          // of the same view (child view). Within `Env`, we use two different randomness values (i.e. keys)
          // for each index in the full view tree list.
          interceptFullTree = trees => Seq(trees(1), trees(1)),
          // Make sure the two views have no children.
          interceptSubviewKeyRandomness = _ => Seq(Seq.empty, Seq.empty),
          enableTransparency = false,
        )
        failsWithMultipleEncryptionKeys(env)
      }

      "report a message as malformed if an envelope lists more view hashes than it has view trees" onlyRunWithOrGreaterThan ProtocolVersion.v38 in {
        val env = new Env(
          interceptEncryptedViewMessages = { encryptedViewMessages =>
            // Repeat a valid hash: every decrypted hash is listed, but the sizes differ
            encryptedViewMessages.map { message =>
              message.copy(viewHashes =
                NonEmptyUtil.fromUnsafe(message.viewHashes.forgetNE :+ message.viewHashes.head1)
              )
            }
          },
          enableTransparency = false,
        )
        import env.*

        val decryptedViews =
          decrypter
            .decryptViews(allEnvelopes, snapshot, defaultSynchronizerLimits)
            .futureValueUS
            .valueOrFail("failed transaction")

        val errors = decryptedViews.decryptionErrors.map(_.show)
        decryptedViews.views shouldBe empty
        errors.exists(_.contains("ViewHashesLengthMismatch")) shouldBe true
      }
    }
  }

}
