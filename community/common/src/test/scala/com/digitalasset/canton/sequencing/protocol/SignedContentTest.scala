// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.sequencing.protocol

import com.digitalasset.canton.crypto.provider.symbolic.SymbolicCrypto
import com.digitalasset.canton.crypto.{Fingerprint, Signature}
import com.digitalasset.canton.serialization.BytestringWithCryptographicEvidence
import com.digitalasset.canton.version.ProtocolVersion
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

  private def signed(
      signer: String,
      protocolVersion: ProtocolVersion,
  ): SignedContent[BytestringWithCryptographicEvidence] =
    SignedContent(content, signature(signer), None, protocolVersion)

  /** [[AggregatedSignedContent]] shares the wire format, so it can produce bytes with several
    * signatures.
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

  "deserialization" should {
    "accept a single signature" in {
      val signedContent = signed("alice", testedProtocolVersion)

      forEvery(Seq(SignatureCountCheck.Strict, SignatureCountCheck.ByProtocolVersion)) { check =>
        parse(testedProtocolVersion, check, signedContent.toByteString).value shouldBe signedContent
      }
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

    "keep the last of several signatures before the validation bound" onlyRunLessThan validationBound in {
      parse(
        testedProtocolVersion,
        SignatureCountCheck.ByProtocolVersion,
        twoSignatures(testedProtocolVersion),
      ).value.signature shouldBe signature("bob")
    }
  }
}
