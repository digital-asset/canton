// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.sequencing.protocol

import com.digitalasset.canton.crypto.provider.symbolic.SymbolicCrypto
import com.digitalasset.canton.crypto.{Fingerprint, Signature}
import com.digitalasset.canton.protocol.{v30, v31}
import com.digitalasset.canton.serialization.BytestringWithCryptographicEvidence
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.canton.version.v1.UntypedVersionedMessage
import com.digitalasset.canton.{BaseTestWordSpec, ProtocolVersionChecksAnyWordSpec}
import com.digitalasset.nonempty.NonEmpty
import com.google.protobuf.ByteString

/** `SignedContent` represents content signed by one member, but its protobuf format is also used by
  * `AggregatedSignedContent`, which can contain multiple signatures. These tests check what happens
  * when a message with multiple signatures is read as `SignedContent`:
  *
  *   - A sequencer receiving a new request can reject it immediately, on any protocol version
  *     (`Strict`).
  *   - When reading an already ordered message, nodes must agree on its interpretation even if they
  *     run different releases (`ByProtocolVersion`). Synchronizers using a protocol version before
  *     38 retain the previous behavior of using the last signature; from protocol version 38 on,
  *     the message is rejected.
  */
final class SignedContentTest extends BaseTestWordSpec with ProtocolVersionChecksAnyWordSpec {

  // The protocol version where the behavior changes
  private val validationBound = ProtocolVersion.v38

  private val content = BytestringWithCryptographicEvidence(ByteString.copyFromUtf8("content"))

  private def signature(signer: String): Signature =
    SymbolicCrypto.signature(ByteString.copyFromUtf8(signer), Fingerprint.tryFromString(signer))

  /** Up to proto version 30, [[AggregatedSignedContent]] shares the wire format, so it can produce
    * bytes with several signatures.
    */
  private def twoSignatures(protocolVersion: ProtocolVersion): ByteString =
    AggregatedSignedContent(
      content,
      NonEmpty(Seq, signature("alice"), signature("bob")),
      protocolVersion,
    ).toByteString

  private def parse(
      protocolVersion: ProtocolVersion,
      check: SignatureCountCheck,
      bytes: ByteString,
  ) = SignedContent.fromByteString(protocolVersion, check)(bytes)

  private def versionedV30(signedContentP: v30.SignedContent): ByteString =
    UntypedVersionedMessage(
      UntypedVersionedMessage.Wrapper.Data(signedContentP.toByteString),
      30,
    ).toByteString

  private def versionedV31(signedContentP: v31.SignedContent): ByteString =
    UntypedVersionedMessage(
      UntypedVersionedMessage.Wrapper.Data(signedContentP.toByteString),
      31,
    ).toByteString

  /** [[ProtocolVersion.v38]] is the last version on proto version 30. Remove the tests using it
    * together with the proto version 30 codecs.
    */
  "serialization/deserialization on proto v30" onlyRunLessThan ProtocolVersion.signedContentProtobuf when {
    "reject several signatures when strict" in {
      parse(
        testedProtocolVersion,
        SignatureCountCheck.Strict,
        twoSignatures(testedProtocolVersion),
      ).left.value.message should include("exceeding the maximum of 1")
    }

    "reject several signatures on every protocol version when strict" in {
      parse(
        testedProtocolVersion,
        SignatureCountCheck.Strict,
        twoSignatures(testedProtocolVersion),
      ).left.value.message should include("exceeding the maximum of 1")
    }

    "reject several signatures from the validation bound on" onlyRunWithOrGreaterThan validationBound in {
      parse(
        testedProtocolVersion,
        SignatureCountCheck.ByProtocolVersion,
        twoSignatures(testedProtocolVersion),
      ).left.value.message should include("exceeding the maximum of 1")
    }

    "reject a missing content" in {
      val bytes = versionedV30(
        v30.SignedContent(content = None, Seq(signature("alice").toProtoV30), None)
      )

      parse(testedProtocolVersion, SignatureCountCheck.Strict, bytes).left.value.message should
        include("Field `content` is not set")
    }

    "accept an empty content" in {
      val bytes = versionedV30(
        v30.SignedContent(Some(ByteString.EMPTY), Seq(signature("alice").toProtoV30), None)
      )

      parse(testedProtocolVersion, SignatureCountCheck.Strict, bytes).value.content.bytes shouldBe
        ByteString.EMPTY
    }

    "keep the last of several signatures before the validation bound" onlyRunLessThan validationBound in {
      if (testedProtocolVersion < ProtocolVersion.v38) {
        parse(
          testedProtocolVersion,
          SignatureCountCheck.ByProtocolVersion,
          twoSignatures(testedProtocolVersion),
        ).value.signature shouldBe signature("bob")
      } else {
        parse(
          testedProtocolVersion,
          SignatureCountCheck.ByProtocolVersion,
          twoSignatures(testedProtocolVersion),
        ).left.value.message should include("exceeding the maximum of 1")
      }
    }

  }

  "serialization/deserialization on proto v31" onlyRunWithOrGreaterThan ProtocolVersion.signedContentProtobuf when {
    "accept an empty content" in {
      val bytes = versionedV31(
        v31.SignedContent(ByteString.EMPTY, Some(signature("alice").toProtoV30), None)
      )

      parse(
        testedProtocolVersion,
        SignatureCountCheck.Strict,
        bytes,
      ).value.content.bytes shouldBe ByteString.EMPTY
    }

    "reject a missing signature" in {
      val bytes = versionedV31(
        v31.SignedContent(content.bytes, signature = None, timestampOfSigningKey = None)
      )

      parse(
        testedProtocolVersion,
        SignatureCountCheck.Strict,
        bytes,
      ).left.value.message should
        include("signature")
    }
  }
}
