// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.protocol.messages

import cats.Eq
import com.digitalasset.canton.protocol.messages.ProtocolMessage.ProtocolMessageContentCast
import com.digitalasset.canton.protocol.{v30, v32}
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.transaction.*
import com.digitalasset.canton.validation.ProtoValidation
import com.digitalasset.canton.version.{
  HasProtocolVersionedWrapper,
  ProtoVersion,
  ProtocolVersion,
  ProtocolVersionValidation,
  RepresentativeProtocolVersion,
  VersionedProtoCodec,
  VersioningCompanionContext,
}

final case class TopologyTransactionsBroadcast private (
    override val psid: PhysicalSynchronizerId,
    transactions: SignedTopologyTransactions[TopologyChangeOp, TopologyMapping],
)(
    override val representativeProtocolVersion: RepresentativeProtocolVersion[
      TopologyTransactionsBroadcast.type
    ]
) extends UnsignedProtocolMessage
    with HasProtocolVersionedWrapper[TopologyTransactionsBroadcast] {

  @transient override protected lazy val companionObj: TopologyTransactionsBroadcast.type =
    TopologyTransactionsBroadcast

  override protected[messages] def toProtoSomeEnvelopeContentV32
      : v32.EnvelopeContent.SomeEnvelopeContent =
    v32.EnvelopeContent.SomeEnvelopeContent.TopologyTransactionsBroadcast(toProtoV30)

  def toProtoV30: v30.TopologyTransactionsBroadcast = v30.TopologyTransactionsBroadcast(
    psid.toProtoPrimitive,
    Some(transactions.toProtoV30),
  )

  def signedTransactions: Seq[SignedTopologyTransaction[TopologyChangeOp, TopologyMapping]] =
    transactions.transactions
}

object TopologyTransactionsBroadcast
    extends VersioningCompanionContext[
      TopologyTransactionsBroadcast,
      TopologyTransactionDeserializationContext,
    ] {

  def apply(
      psid: PhysicalSynchronizerId,
      transactions: Seq[SignedTopologyTransaction[TopologyChangeOp, TopologyMapping]],
      protocolVersion: ProtocolVersion,
  ): TopologyTransactionsBroadcast =
    TopologyTransactionsBroadcast(
      psid,
      SignedTopologyTransactions(transactions, protocolVersion),
    )(protocolVersionRepresentativeFor(protocolVersion))

  override def name: String = "TopologyTransactionsBroadcast"

  implicit val acceptedTopologyTransactionMessageCast
      : ProtocolMessageContentCast[TopologyTransactionsBroadcast] =
    ProtocolMessageContentCast.create[TopologyTransactionsBroadcast](
      name
    ) {
      case att: TopologyTransactionsBroadcast => Some(att)
      case _ => None
    }

  val versioningTable: VersioningTable = VersioningTable(
    ProtoVersion(30) -> VersionedProtoCodec(ProtocolVersion.minimum)(
      v30.TopologyTransactionsBroadcast
    )(
      supportedProtoVersionPVV(_)(fromProtoV30),
      _.toProtoV30,
    )
  )

  private[messages] def fromProtoV30(
      pvv: ProtocolVersionValidation,
      context: TopologyTransactionDeserializationContext,
      message: v30.TopologyTransactionsBroadcast,
  ): ParsingResult[TopologyTransactionsBroadcast] = {
    val v30.TopologyTransactionsBroadcast(psidP, signedTopologyTransactionsP) = message
    for {
      synchronizerId <- ProtoValidation.validateThen(
        psidP,
        "physical_synchronizer_id",
        pvv,
      )(PhysicalSynchronizerId.fromProtoPrimitive)

      signedTopologyTransactions <- ProtoConverter.parseRequired(
        SignedTopologyTransactions.fromProtoV30(pvv, context, _),
        "signed_transactions",
        signedTopologyTransactionsP,
      )
      rpv <- TopologyTransactionsBroadcast.protocolVersionRepresentativeFor(ProtoVersion(30))
    } yield TopologyTransactionsBroadcast(synchronizerId, signedTopologyTransactions)(rpv)
  }

  /** The state of the submission of a topology transaction broadcast. In combination with the
    * sequencer client send tracker capability, State reflects that either the sequencer Accepted
    * the submission or that the submission was Rejected due to an error or a timeout. See
    * SynchronizerTopologyService.
    */
  sealed trait State extends Product with Serializable

  object State {
    implicit val eqState: Eq[State] = Eq.fromUniversalEquals

    case object Failed extends State

    case object Accepted extends State
  }
}
