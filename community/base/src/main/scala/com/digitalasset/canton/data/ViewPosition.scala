// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.data

import cats.instances.list.*
import cats.syntax.eq.*
import cats.syntax.traverse.*
import cats.{Eq, Order}
import com.digitalasset.canton.data.ViewPosition.MerklePathElement
import com.digitalasset.canton.data.ViewPosition.MerkleSeqIndex.Direction
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.protocol.v30
import com.digitalasset.canton.serialization.DeterministicEncoding
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.validation.ProtoValidation
import com.digitalasset.canton.version.ProtocolVersionValidation
import com.google.protobuf.ByteString

/** A position encodes the path from a view in a [[GenTransactionTree]] to its root. The encoding
  * must not depend on the hashes of the nodes.
  *
  * @param position
  *   The path from the view to the root as a singly-linked list. The path starts at the view rather
  *   than the root so that paths to the root can be shared.
  */
final case class ViewPosition(position: List[MerklePathElement])
    extends PrettyPrintingFromCompanion {

  /** Adds a [[ViewPosition.MerklePathElement]] at the start of the path. */
  def +:(index: MerklePathElement): ViewPosition = new ViewPosition(index :: position)

  def encodeDeterministically: ByteString =
    DeterministicEncoding.encodeSeqWith(position)(_.encodeDeterministically)

  /** Reverse the position, as well as all contained MerkleSeqIndex path elements */
  def reverse: ViewPositionFromRoot = ViewPositionFromRoot(position.reverse.map(_.reverse))

  def toProtoV30: v30.ViewPosition = v30.ViewPosition(position = position.map(_.toProtoV30))

  override def prettyCompanion: PrettyPrintingCompanion[ViewPosition] = ViewPosition
}

/** Same as [[ViewPosition]], with the position directed from the root to the leaf */
final case class ViewPositionFromRoot(position: List[MerklePathElement]) extends AnyVal {
  def isTopLevel: Boolean = position.sizeCompare(1) === 0
  def isEmpty: Boolean = position.isEmpty
}

object ViewPosition extends PrettyPrintingCompanion[ViewPosition] {
  implicit val eqViewPosition: Eq[ViewPosition] = Eq.fromUniversalEquals

  override val pretty: Pretty[ViewPosition] = prettyOfClass(
    unnamedParam(_.position.mkShow())
  )

  /** The root [[ViewPosition]] has an empty path. */
  val root: ViewPosition = new ViewPosition(List.empty[MerklePathElement])

  implicit def prettyViewPosition: Pretty[ViewPosition] = {
    import com.digitalasset.canton.logging.pretty.Pretty.*
    prettyOfClass(unnamedParam(_.position))
  }

  private[canton] val orderViewPosition: Order[ViewPosition] =
    Order.by((_: ViewPosition).position.reverse)(
      catsKernelStdOrderForList(MerklePathElement.orderMerklePathElement)
    )

  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      viewPositionP: v30.ViewPosition,
  ): ParsingResult[ViewPosition] = {
    val v30.ViewPosition(positionP) = viewPositionP
    ProtoValidation
      .validateLength(positionP, "position", pvv, ProtoValidation.MaxCollectionSize)
      .flatMap(_.toList.traverse(MerkleSeqIndex.fromProtoV30(pvv, _)))
      .map(ViewPosition(_))
  }

  /** A single element on a path through a Merkle tree. */
  sealed trait MerklePathElement
      extends Product
      with Serializable
      with PrettyPrintingFromCompanion {
    def encodeDeterministically: ByteString
    def reverse: MerklePathElement

    def toProtoV30: v30.MerkleSeqIndex
  }

  /** A leaf position in a [[MerkleSeq]], encodes as a path of directions from the leaf to the root.
    * The path is directed from the leaf to the root such that common subpaths can be shared.
    */
  final case class MerkleSeqIndex(index: List[Direction]) extends MerklePathElement {
    override def encodeDeterministically: ByteString =
      DeterministicEncoding.encodeSeqWith(index)(_.encodeDeterministically)

    override def prettyCompanion: PrettyPrintingCompanion[MerkleSeqIndex] = MerkleSeqIndex

    override lazy val reverse: MerkleSeqIndexFromRoot = MerkleSeqIndexFromRoot(index.reverse)

    override def toProtoV30: v30.MerkleSeqIndex =
      v30.MerkleSeqIndex(isRight = index.map(_ === Direction.Right))
  }

  /** Same as [[MerkleSeqIndex]], with the position directed from the root to the leaf */
  final case class MerkleSeqIndexFromRoot(index: List[Direction]) extends MerklePathElement {
    override def encodeDeterministically: ByteString =
      throw new UnsupportedOperationException(
        "MerkleSeqIndexFromRoot is for internal use only and should not be encoded"
      )

    override def prettyCompanion: PrettyPrintingCompanion[MerkleSeqIndexFromRoot] =
      MerkleSeqIndexFromRoot

    override lazy val reverse: MerkleSeqIndex = MerkleSeqIndex(index.reverse)

    def toProtoV30: v30.MerkleSeqIndex = throw new UnsupportedOperationException(
      "MerkleSeqIndexFromRoot is for internal use only and should not be serialized"
    )
  }

  object MerkleSeqIndexFromRoot extends PrettyPrintingCompanion[MerkleSeqIndexFromRoot] {
    override protected val pretty: Pretty[MerkleSeqIndexFromRoot] =
      prettyOfString(_.index.map(_.show).mkString(""))
  }

  object MerklePathElement {
    implicit val eqMerklePathElement: Eq[MerklePathElement] = Eq.fromUniversalEquals

    private[data] val orderMerklePathElement: Order[MerklePathElement] = Order.from {
      case (MerkleSeqIndexFromRoot(index1), MerkleSeqIndexFromRoot(index2)) =>
        implicitly[Order[List[Direction]]].compare(index1, index2)

      case (MerkleSeqIndex(index1), element2) =>
        orderMerklePathElement.compare(MerkleSeqIndexFromRoot(index1.reverse), element2)

      case (element1, MerkleSeqIndex(index2)) =>
        orderMerklePathElement.compare(element1, MerkleSeqIndexFromRoot(index2.reverse))
    }
  }

  object MerkleSeqIndex extends PrettyPrintingCompanion[MerkleSeqIndex] {

    override protected val pretty: Pretty[MerkleSeqIndex] =
      prettyOfString(_.index.reverse.map(_.show).mkString(""))

    sealed trait Direction extends Product with Serializable with PrettyPrintingFromCompanion {
      def encodeDeterministically: ByteString
    }
    object Direction {

      implicit val orderDirection: Order[Direction] = Order.by {
        case Left => 0
        case Right => 1
      }

      case object Left extends Direction {
        override def encodeDeterministically: ByteString = DeterministicEncoding.encodeByte(0)

        override def prettyCompanion: PrettyPrintingCompanion[Left.type] =
          LeftPrettyPrintingCompanion
      }

      private object LeftPrettyPrintingCompanion extends PrettyPrintingCompanion[Left.type] {
        override protected val pretty: Pretty[Left.type] = prettyOfString(_ => "L")
      }

      case object Right extends Direction {
        override def encodeDeterministically: ByteString = DeterministicEncoding.encodeByte(1)

        override def prettyCompanion: PrettyPrintingCompanion[Right.type] =
          RightPrettyPrintingCompanion
      }

      private object RightPrettyPrintingCompanion extends PrettyPrintingCompanion[Right.type] {
        override protected val pretty: Pretty[Right.type] = prettyOfString(_ => "R")
      }
    }

    def fromProtoV30(
        pvv: ProtocolVersionValidation,
        merkleSeqIndexP: v30.MerkleSeqIndex,
    ): ParsingResult[MerkleSeqIndex] = {
      val v30.MerkleSeqIndex(isRightP) = merkleSeqIndexP
      ProtoValidation
        .validateLength(
          isRightP,
          "is_right",
          pvv,
          ProtoValidation.MaxCollectionSize,
        )
        .map(isRight =>
          MerkleSeqIndex(isRight.map(if (_) Direction.Right else Direction.Left).toList)
        )
    }
  }

  def isDescendant(descendant: ViewPosition, ancestor: ViewPosition): Boolean =
    descendant.position.sizeIs >= ancestor.position.size &&
      descendant.position.drop(
        descendant.position.size - ancestor.position.size
      ) === ancestor.position
}
