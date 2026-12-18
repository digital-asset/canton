// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.protocol.messages

import cats.Functor
import com.digitalasset.canton.ProtoDeserializationError.OtherError
import com.digitalasset.canton.protocol.v30
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.serialization.ProtocolVersionedMemoizedEvidence
import com.digitalasset.canton.version.*
import com.google.common.annotations.VisibleForTesting
import com.google.protobuf.ByteString

@SuppressWarnings(Array("org.wartremover.warts.FinalCaseClass")) // This class is mocked in tests
case class TypedSignedProtocolMessageContent[+M <: SignedProtocolMessageContent] private (
    content: M
)(
    override val deserializedFrom: Option[ByteString]
)(
    override val representativeProtocolVersion: RepresentativeProtocolVersion[
      TypedSignedProtocolMessageContent.type
    ]
) extends HasProtocolVersionedWrapper[
      TypedSignedProtocolMessageContent[SignedProtocolMessageContent]
    ]
    with ProtocolVersionedMemoizedEvidence {

  @transient override protected lazy val companionObj: TypedSignedProtocolMessageContent.type =
    TypedSignedProtocolMessageContent

  override protected[this] def toByteStringUnmemoized: ByteString =
    super[HasProtocolVersionedWrapper].toByteString

  private def toProtoV30: v30.TypedSignedProtocolMessageContent =
    v30.TypedSignedProtocolMessageContent(
      someSignedProtocolMessage = content.toProtoTypedSomeSignedProtocolMessageV30
    )

  @VisibleForTesting
  def copy[MM <: SignedProtocolMessageContent](
      content: MM = this.content
  ): TypedSignedProtocolMessageContent[MM] =
    new TypedSignedProtocolMessageContent(content)(None)(representativeProtocolVersion)

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Equals"))
  private[messages] def traverse[F[_], MM <: SignedProtocolMessageContent](
      f: M => F[MM]
  )(implicit F: Functor[F]): F[TypedSignedProtocolMessageContent[MM]] =
    F.map(f(content)) { newContent =>
      if (newContent eq content) this.asInstanceOf[TypedSignedProtocolMessageContent[MM]]
      else
        new TypedSignedProtocolMessageContent(newContent)(deserializedFrom)(
          representativeProtocolVersion
        )
    }
}

object TypedSignedProtocolMessageContent
    extends VersioningCompanionMemoization[
      TypedSignedProtocolMessageContent[SignedProtocolMessageContent]
    ] {
  override def name: String = "TypedSignedProtocolMessageContent"

  override val versioningTable: VersioningTable = VersioningTable(
    ProtoVersion(30) -> VersionedProtoCodec(
      ProtocolVersion.minimum
    )(v30.TypedSignedProtocolMessageContent)(
      supportedProtoVersionMemoizedPVV(_)(fromProtoV30),
      _.toProtoV30,
    )
  )

  def apply[M <: SignedProtocolMessageContent](
      content: M,
      protocolVersion: ProtocolVersion,
  ): TypedSignedProtocolMessageContent[M] =
    new TypedSignedProtocolMessageContent(content)(None)(
      TypedSignedProtocolMessageContent.protocolVersionRepresentativeFor(protocolVersion)
    )

  private def fromProtoV30(
      pvv: ProtocolVersionValidation,
      proto: v30.TypedSignedProtocolMessageContent,
  )(
      bytes: ByteString
  ): ParsingResult[TypedSignedProtocolMessageContent[SignedProtocolMessageContent]] = {
    import v30.TypedSignedProtocolMessageContent.SomeSignedProtocolMessage as Sm
    val v30.TypedSignedProtocolMessageContent(messageBytes) = proto
    for {
      message <- (messageBytes match {
        case Sm.ConfirmationResponses(confirmationResponsesBytes) =>
          ConfirmationResponses.fromByteString(
            pvv,
            confirmationResponsesBytes,
          )
        case Sm.ConfirmationResult(confirmationResultMessageBytes) =>
          ConfirmationResultMessage.fromByteString(
            pvv,
            confirmationResultMessageBytes,
          )
        case Sm.AcsCommitment(acsCommitmentBytes) =>
          LegacyAcsCommitment.fromByteString(pvv, acsCommitmentBytes)
        case Sm.SetTrafficPurchased(setTrafficPurchasedBytes) =>
          SetTrafficPurchasedMessage.fromByteString(
            pvv,
            setTrafficPurchasedBytes,
          )
        case Sm.Empty =>
          Left(OtherError("Deserialization of a SignedMessage failed due to a missing message"))
      }): ParsingResult[SignedProtocolMessageContent]
      rpv <- TypedSignedProtocolMessageContent.protocolVersionRepresentativeFor(ProtoVersion(30))
    } yield new TypedSignedProtocolMessageContent(message)(Some(bytes))(rpv)
  }
}
