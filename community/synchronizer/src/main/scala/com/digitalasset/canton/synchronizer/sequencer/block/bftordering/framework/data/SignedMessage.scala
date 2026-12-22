// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data

import cats.implicits.catsSyntaxEitherId
import com.digitalasset.canton.ProtoDeserializationError
import com.digitalasset.canton.crypto.Signature
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.serialization.ProtocolVersionedMemoizedEvidence
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.SupportedVersions
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.BftNodeId
import com.digitalasset.canton.synchronizer.sequencing.sequencer.bftordering.v30
import com.digitalasset.canton.validation.ProtoUnvalidatedString.fromString
import com.digitalasset.canton.validation.ProtoValidation
import com.digitalasset.canton.version.{
  BaseVersioningCompanionF,
  HasProtocolVersionedWrapper,
  HasRepresentativeProtocolVersion,
  OriginalByteString,
  ProtocolVersion,
  ProtocolVersionValidation,
  RepresentativeProtocolVersion,
  VersionedProtoCodec,
  VersioningCompanionContext,
}

import scala.reflect.ClassTag

/** The claimed BFT node that originated this protocol message.
  *
  * In serialized form, the origin is encoded either in the protocol message or in the outer
  * `v30.SignedMessage` wrapper, depending on the message format. The wrapper contains the
  * serialized message bytes, this `from` value, and the signature. The origin is not necessarily
  * the node that delivered the message: retransmission can make those nodes differ. Deserialization
  * must preserve the protocol's origin identity, and callers must not treat this value as
  * authenticated until the message signature has been verified.
  */
trait MessageFrom {
  def from: BftNodeId
}

/** Parses versioned message bytes contained in the `v30.SignedMessage` wrapper.
  *
  * Receives the wrapper's (`SignedMessage`) claimed origin (`claimedFrom`), which is untrusted
  * input at this point: a parser for the inner message that also encodes the origin must reject
  * mismatches, and callers must verify the resulting signature before trusting `from`. A parser for
  * a message format whose origin is defined by the message itself may ignore it.
  */
trait SignedMessageContentParser[+MessageT] {
  def parse(
      pvv: ProtocolVersionValidation,
      claimedFrom: BftNodeId,
      bytes: OriginalByteString,
  ): ParsingResult[MessageT]
}

object SignedMessageContentParser {

  /** Builds a parser that deserializes the message bytes using the message's versioning companion
    * and a context derived from the wrapper's claimed origin.
    */
  def fromCompanion[
      F[_],
      MessageT <: HasRepresentativeProtocolVersion,
      Context,
  ](companion: BaseVersioningCompanionF[F, ?, Context, MessageT, ?])(
      context: BftNodeId => Context
  ): SignedMessageContentParser[MessageT] =
    (pvv, claimedFrom, bytes) => companion.fromByteString(pvv, context(claimedFrom), bytes)
}

/** A protocol message together with its signature.
  *
  * The serialized `v30.SignedMessage` wrapper carries `from` alongside the message bytes and
  * signature. `toProtoV30` writes `message.from` into the wrapper; after deserialization, `from`
  * delegates to the parsed message. This is a claimed signing identity, not proof of identity:
  * signature verification must check the signature against this node and the message. If the
  * message bytes also encode an origin, the parser must ensure it agrees with the wrapper's `from`
  * value.
  */
final case class SignedMessage[+MessageT <: ProtocolVersionedMemoizedEvidence & MessageFrom](
    message: MessageT,
    signature: Signature,
)(
    override val representativeProtocolVersion: RepresentativeProtocolVersion[
      SignedMessage.type
    ]
) extends HasProtocolVersionedWrapper[
      SignedMessage[ProtocolVersionedMemoizedEvidence & MessageFrom]
    ] {

  @transient override protected lazy val companionObj: SignedMessage.type = SignedMessage

  def toProtoV30: v30.SignedMessage =
    v30.SignedMessage(
      message.getCryptographicEvidence,
      message.from,
      signature = Some(signature.toProtoV30),
    )

  def from: BftNodeId = message.from
}

object SignedMessage
    extends VersioningCompanionContext[
      SignedMessage[ProtocolVersionedMemoizedEvidence & MessageFrom],
      SignedMessageContentParser[ProtocolVersionedMemoizedEvidence & MessageFrom],
    ] {

  override def name: String = "SignedMessage"

  override val versioningTable: VersioningTable = VersioningTable(
    SupportedVersions.ProtoData30 ->
      VersionedProtoCodec(ProtocolVersion.minimum)(v30.SignedMessage)(
        supportedProtoVersionPVV(_)((pvv, parser, proto) => fromProtoV30(pvv, parser)(proto)),
        _.toProtoV30,
      )
  )

  /** Creates a [[SignedMessage]] whose representative protocol version is derived from the
    * contained message protocol version.
    */
  def create[MessageT <: ProtocolVersionedMemoizedEvidence & MessageFrom](
      message: MessageT,
      signature: Signature,
  )(protocolVersion: ProtocolVersion): SignedMessage[MessageT] =
    SignedMessage(message, signature)(
      protocolVersionRepresentativeFor(protocolVersion)
    )

  /** Parses an unversioned `v30.SignedMessage` wrapper, supplying the wrapper's claimed origin to
    * the message parser (see [[SignedMessageContentParser]]).
    */
  def fromProtoV30[MessageT <: ProtocolVersionedMemoizedEvidence & MessageFrom](
      pvv: ProtocolVersionValidation,
      parser: SignedMessageContentParser[MessageT],
  )(proto: v30.SignedMessage): ParsingResult[SignedMessage[MessageT]] =
    for {
      from <- ProtoValidation.validateAfter(
        proto.from,
        "SignedMessage.from",
        pvv,
        ProtocolVersion.v38,
      )
      message <- parser.parse(pvv, BftNodeId(from), proto.message)
      signature <- Signature.fromProtoV30(pvv, proto.getSignature)
      rpv <- protocolVersionRepresentativeFor(SupportedVersions.ProtoData30)
    } yield SignedMessage(message, signature)(rpv)

  /** Like `fromTrustedByteString` in `BaseVersioningCompanionF`, but with a statically known
    * contained message type.
    */
  def fromTrustedByteStringTyped[
      MessageT <: ProtocolVersionedMemoizedEvidence & MessageFrom
  ](
      parser: SignedMessageContentParser[MessageT]
  )(bytes: OriginalByteString)(implicit
      classTag: ClassTag[MessageT]
  ): ParsingResult[SignedMessage[MessageT]] =
    fromTrustedByteString(parser)(bytes).flatMap(narrow[MessageT])

  private def narrow[MessageT <: ProtocolVersionedMemoizedEvidence & MessageFrom](
      signedMessage: SignedMessage[ProtocolVersionedMemoizedEvidence & MessageFrom]
  )(implicit classTag: ClassTag[MessageT]): ParsingResult[SignedMessage[MessageT]] =
    signedMessage.message match {
      case message: MessageT =>
        SignedMessage(message, signedMessage.signature)(
          signedMessage.representativeProtocolVersion
        ).asRight
      case other =>
        ProtoDeserializationError
          .OtherError(
            s"Unexpected signed message type ${other.getClass.getSimpleName}, " +
              s"expected ${classTag.runtimeClass.getSimpleName}"
          )
          .asLeft
    }

  implicit def ordering[A <: ProtocolVersionedMemoizedEvidence & MessageFrom](implicit
      ordering: Ordering[A]
  ): Ordering[SignedMessage[A]] =
    ordering.on(_.message)
}
