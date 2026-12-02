// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.sequencing.protocol

import com.digitalasset.canton.crypto.provider.symbolic.SymbolicCrypto
import com.digitalasset.canton.crypto.{Fingerprint, Signature}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.protocol.{v30, v31}
import com.digitalasset.canton.serialization.BytestringWithCryptographicEvidence
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.canton.version.v1.UntypedVersionedMessage
import com.digitalasset.canton.{BaseTestWordSpec, ProtocolVersionChecksAnyWordSpec}
import com.digitalasset.nonempty.NonEmpty
import com.google.protobuf.ByteString

final class AggregatedSignedContentTest
    extends BaseTestWordSpec
    with ProtocolVersionChecksAnyWordSpec {

  private val content = BytestringWithCryptographicEvidence(ByteString.copyFromUtf8("content"))

  private def signature(signer: String): Signature =
    SymbolicCrypto.signature(ByteString.copyFromUtf8(signer), Fingerprint.tryFromString(signer))

  private def signed(
      signer: String,
      protocolVersion: ProtocolVersion,
  ): SignedContent[BytestringWithCryptographicEvidence] =
    SignedContent(content, signature(signer), None, protocolVersion)

  private def versionedV30(signedContentP: v30.SignedContent): ByteString =
    UntypedVersionedMessage(
      UntypedVersionedMessage.Wrapper.Data(signedContentP.toByteString),
      30,
    ).toByteString

  private def versionedV31(aggregatedP: v31.AggregatedSignedContent): ByteString =
    UntypedVersionedMessage(
      UntypedVersionedMessage.Wrapper.Data(aggregatedP.toByteString),
      31,
    ).toByteString

  "apply" should {
    "keep the content and wrap a single signature" in {
      val aggregated = AggregatedSignedContent(content, signature("alice"), testedProtocolVersion)

      aggregated.content shouldBe content
      aggregated.signatures shouldBe NonEmpty(Seq, signature("alice"))
      aggregated.representativeProtocolVersion shouldBe
        AggregatedSignedContent.protocolVersionRepresentativeFor(testedProtocolVersion)
    }
  }

  /** [[ProtocolVersion.v38]] is the last version on proto version 30. Remove the tests using it
    * together with the proto version 30 codecs.
    */
  "serialization/deserialization on proto v30" onlyRunLessThan ProtocolVersion.signedContentProtobuf when {
    "read a serialized SignedContent" in {
      AggregatedSignedContent
        .fromByteString(
          testedProtocolVersion,
          signed("alice", testedProtocolVersion).toByteString,
        )
        .value shouldBe AggregatedSignedContent(
        content,
        signature("alice"),
        testedProtocolVersion,
      )
    }

    "reject a timestamp of the signing key" in {
      val withTimestamp =
        SignedContent(
          content,
          signature("alice"),
          Some(CantonTimestamp.Epoch),
          testedProtocolVersion,
        )

      AggregatedSignedContent
        .fromByteString(testedProtocolVersion, withTimestamp.toByteString)
        .left
        .value
        .message should include("timestamp_of_signing_key")
    }

    "reject missing signatures" in {
      val bytes = versionedV30(
        v30.SignedContent(
          Some(content.bytes),
          Seq.empty[com.digitalasset.canton.crypto.v30.Signature],
          None,
        )
      )

      AggregatedSignedContent
        .fromByteString(testedProtocolVersion, bytes)
        .left
        .value
        .message should include("signature")
    }
  }

  "serialization/deserialization on proto v31" onlyRunWithOrGreaterThan ProtocolVersion.signedContentProtobuf when {
    "reject missing signatures" in {
      val bytes = versionedV31(
        v31.AggregatedSignedContent(
          content.bytes,
          Seq.empty[com.digitalasset.canton.crypto.v30.Signature],
        )
      )

      AggregatedSignedContent
        .fromByteString(testedProtocolVersion, bytes)
        .left
        .value
        .message should include("signatures")
    }
  }
}
