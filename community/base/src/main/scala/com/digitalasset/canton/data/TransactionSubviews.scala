// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.data

import cats.Eval
import cats.syntax.either.*
import cats.syntax.eq.*
import com.digitalasset.canton.crypto.HashOps
import com.digitalasset.canton.data.MerkleTree.BlindingCommand
import com.digitalasset.canton.data.ViewPosition.{MerklePathElement, MerkleSeqIndexFromRoot}
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.protocol.{RootHash, TransactionProtocolLimits, ViewHash, v30}
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.version.{DepthCounter, ProtocolVersion, ProtocolVersionValidation}
import com.google.common.annotations.VisibleForTesting
import com.google.protobuf.ByteString
import monocle.Lens
import monocle.macros.GenLens

/** Abstraction over the subviews of a [[TransactionView]] Implementation of [[TransactionSubviews]]
  * where the subviews are a merkle tree
  *
  * @param subviews
  *   transaction views wrapped in this class
  */
final case class TransactionSubviews private[data] (
    subviews: MerkleSeq[TransactionView]
) extends PrettyPrintingFromCompanion {
  def toProtoV30: v30.MerkleSeq = subviews.toProtoV30

  lazy val unblindedElementsWithIndex: Seq[(TransactionView, MerklePathElement)] =
    subviews.unblindedElementsWithIndex

  lazy val trees: Seq[MerkleTree[?]] = subviews.rootOrEmpty.toList

  def doBlind(policy: PartialFunction[RootHash, BlindingCommand]): TransactionSubviews =
    TransactionSubviews(subviews.doBlind(policy))

  def blindFully: TransactionSubviews =
    TransactionSubviews(subviews.blindFully)

  lazy val areFullyBlinded: Boolean = subviews.isFullyBlinded

  lazy val blindedElements: Seq[RootHash] = subviews.blindedElements

  /** Check that the provided subview hashes are consistent with the ones from the contained
    * subviews.
    */
  def hashesConsistentWith(hashOps: HashOps)(subviewHashes: Seq[ViewHash]): Boolean = {
    val merkleSeqRepr = subviews.representativeProtocolVersion
    val merkleSeqElemRepr = subviews.tryMerkleSeqElementRepresentativeProtocolVersion

    val subviewsSeq = subviewHashes.map(h => BlindedNode(h.toRootHash))
    val subviewsToCheck = MerkleSeq.fromSeq(hashOps, merkleSeqRepr, merkleSeqElemRepr)(subviewsSeq)

    subviews.rootHashO === subviewsToCheck.rootHashO
  }

  def tryBlindForTransactionViewTree(
      viewPos: ViewPositionFromRoot
  ): TransactionSubviews =
    viewPos.position match {
      case (head: MerkleSeqIndexFromRoot) +: tail =>
        TransactionSubviews(
          subviews.tryBlindAllButLeaf(
            head,
            _.tryBlindForTransactionViewTree(ViewPositionFromRoot(tail)),
          )
        )
      case other => throw new UnsupportedOperationException(s"Invalid path: $other")
    }

  lazy val unblindedElements: Seq[TransactionView] = unblindedElementsWithIndex.map(_._1)

  /** Apply `f` to all the unblinded contained subviews */
  def mapUnblinded(f: TransactionView => TransactionView): TransactionSubviews =
    TransactionSubviews(subviews.mapM(f))

  def evalUnblinded(f: TransactionView => Eval[TransactionView]): Eval[TransactionSubviews] =
    Eval.defer {
      subviews.evalM(f).map(TransactionSubviews(_))
    }

  override def prettyCompanion: PrettyPrintingCompanion[TransactionSubviews] =
    TransactionSubviews

  /** Return the view hashes of the contained subviews
    *
    * @throws java.lang.IllegalStateException
    *   if applied to a [[TransactionSubviews]] with blinded elements
    */
  lazy val trySubviewHashes: Seq[ViewHash] =
    if (blindedElements.isEmpty) unblindedElements.map(_.viewHash)
    else
      throw new IllegalStateException(
        "Attempting to get subviewHashes from a TransactionSubviews with blinded elements"
      )

  /** Assert that all contained subviews are unblinded
    *
    * @throws java.lang.IllegalStateException
    *   if there are blinded subviews, passing the first blinded subview hash to the provided
    *   function to generate the error message
    */
  def assertAllUnblinded(makeMessage: RootHash => String): Unit =
    allUnblinded(makeMessage).valueOr(err => throw new IllegalStateException(err))

  private[data] def allUnblinded(makeMessage: RootHash => String): Either[String, Unit] =
    blindedElements.headOption.map(hash => makeMessage(hash)).toLeft(())

}

object TransactionSubviews extends PrettyPrintingCompanion[TransactionSubviews] {

  override protected val pretty: Pretty[TransactionSubviews] = prettyOfClass(
    unnamedParam(_.subviews)
  )

  private[data] def fromProtoV30(
      pvv: ProtocolVersionValidation,
      context: TransactionSubviewsDeserializationContext,
      depthCounter: DepthCounter,
      subviewsPO: Option[v30.MerkleSeq],
  ): ParsingResult[TransactionSubviews] = {
    val TransactionSubviewsDeserializationContext(hashOps, expectedProtocolVersion, limits) =
      context
    for {
      subviewsP <- ProtoConverter.required("ViewNode.subviews", subviewsPO)
      tvParser = (bytes: ByteString, tvDepth: DepthCounter) =>
        TransactionView.fromByteString(
          pvv,
          TransactionViewDeserializationContext(hashOps, tvDepth, expectedProtocolVersion, limits),
          bytes,
        )
      subviews <- MerkleSeq.fromProtoV30(
        pvv,
        (hashOps, tvParser, depthCounter),
        subviewsP,
      )
    } yield TransactionSubviews(subviews)
  }

  def apply(
      subviewsSeq: Seq[MerkleTree[TransactionView]]
  )(protocolVersion: ProtocolVersion, hashOps: HashOps): TransactionSubviews =
    TransactionSubviews(MerkleSeq.fromSeq(hashOps, protocolVersion)(subviewsSeq))

  def empty(protocolVersion: ProtocolVersion, hashOps: HashOps): TransactionSubviews =
    apply(Seq.empty)(protocolVersion, hashOps)

  /** Produce a sequence of indices for subviews. When subviews are stored in a sequence, it is
    * essentially (0, ..., size - 1). When subviews are stored in a merkle tree, it gives the view
    * paths in the tree. For example, a balanced tree with 4 subviews will produce (LL, LR, RL, RR).
    *
    * @param nbOfSubviews
    *   total number of subviews
    * @return
    *   the sequence of indices for the subviews
    */
  def indices(nbOfSubviews: Int): Seq[MerklePathElement] =
    MerkleSeq.indicesFromSeq(nbOfSubviews)

  /** DO NOT USE IN PRODUCTION, as it does not necessarily check object invariants. */
  @VisibleForTesting
  object Optics {
    val subviewsUnsafe: Lens[TransactionSubviews, MerkleSeq[TransactionView]] =
      GenLens.apply[TransactionSubviews](_.subviews)
  }

}

/** Context required to deserialize TransactionSubviews
  *
  * @param hashOps
  *   hash operations
  * @param pv
  *   protocol version
  * @param limits
  *   protocol limits
  */
final case class TransactionSubviewsDeserializationContext(
    hashOps: HashOps,
    pv: ProtocolVersion,
    limits: TransactionProtocolLimits,
)
