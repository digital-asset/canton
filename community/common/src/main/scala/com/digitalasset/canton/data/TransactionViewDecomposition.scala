// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.data

import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.protocol.*
import com.digitalasset.nonempty.NonEmpty

import scala.annotation.tailrec

/** Wrapper type for elements of a view decomposition
  *
  * It contains an `lfNode` as well as all descendant nodes, categorized either as `NewView` or
  * `SameView`.
  */
sealed trait TransactionViewDecomposition
    extends Product
    with Serializable
    with PrettyPrintingFromCompanion {
  def lfNode: LfActionNode
  def nodeId: LfNodeId
  def rbScope: RollbackScope
}

object TransactionViewDecomposition {

  /** Encapsulates a new view. A `rootNode` is categorized as `NewView` if it will be sent
    * explicitly to all informee participants. This is the case for all root nodes of the underlying
    * transaction or if the parent node has fewer informee participants.
    *
    * @param rootNode
    *   the node constituting the view
    * @param viewConfirmationParameters
    *   contains both the informees of rootNode and quorums
    * @param rootSeed
    *   the seed of the rootNode
    * @param tailNodes
    *   all core nodes except `rootNode` and all child views, sorted in pre-order traversal order
    *
    * @throws java.lang.IllegalArgumentException
    *   if a subview has the same `informees` and `threshold`
    */
  final case class NewView(
      rootNode: LfActionNode,
      viewConfirmationParameters: ViewConfirmationParameters,
      rootSeed: Option[LfHash],
      override val nodeId: LfNodeId,
      tailNodes: Seq[TransactionViewDecomposition],
      override val rbScope: RollbackScope,
  ) extends TransactionViewDecomposition {

    override def lfNode: LfActionNode = rootNode

    // This new view plus all new views in our children
    lazy val viewCount: Int = {
      @tailrec
      def go(nodes: List[NewView], acc: Int): Int = nodes match {
        case Nil =>
          acc
        case head :: tail =>
          go(tail ++: head.tailNodes.collect { case v: NewView => v }.toList, acc + 1)
      }
      go(List(this), 0)
    }

    /** All nodes of this view, i.e. core nodes and subviews, in execution order */
    def allNodes: NonEmpty[Seq[TransactionViewDecomposition]] =
      NonEmpty(Seq, SameView(rootNode, nodeId, rbScope), tailNodes*)

    def childViews: Seq[NewView] = tailNodes.collect { case v: NewView => v }

    def sameViews: Seq[SameView] = tailNodes.collect { case v: SameView => v }

    override def prettyCompanion: PrettyPrintingCompanion[NewView] = NewView
  }

  object NewView extends PrettyPrintingCompanion[NewView] {
    override protected val pretty: Pretty[NewView] = prettyOfClass(
      param("root node template", _.rootNode.templateId),
      param("view confirmation parameters", _.viewConfirmationParameters),
      param("node ID", _.nodeId),
      param("in rollback", _.rbScope.inRollback),
      param("tail nodes", _.tailNodes),
    )
  }

  /** An `lfNode` is categorized as `SameView`, if it is descendant of a node categorized as
    * `NewView` and it will not be sent around explicitly.
    */
  final case class SameView(
      lfNode: LfActionNode,
      override val nodeId: LfNodeId,
      override val rbScope: RollbackScope,
  ) extends TransactionViewDecomposition {

    override def prettyCompanion: PrettyPrintingCompanion[SameView] = SameView
  }

  object SameView extends PrettyPrintingCompanion[SameView] {
    override protected val pretty: Pretty[SameView] = prettyOfClass(
      param("lf node template", _.lfNode.templateId),
      param("node ID", _.nodeId),
      param("in rollback", _.rbScope.inRollback),
    )
  }

  // Count all the NewViews representing actual views (in contrast to SameViews that are part of their parent)
  @tailrec
  def countNestedViews(views: Seq[TransactionViewDecomposition], count: Int = 0): Int =
    views match {
      case head +: rest =>
        head match {
          case newView: TransactionViewDecomposition.NewView =>
            countNestedViews(newView.tailNodes ++ rest, count + 1)
          case _: TransactionViewDecomposition.SameView =>
            countNestedViews(rest, count)
        }
      case _ => // scala compiler is not happy matching on Seq() thinking that there is some other missing case
        count
    }
}
