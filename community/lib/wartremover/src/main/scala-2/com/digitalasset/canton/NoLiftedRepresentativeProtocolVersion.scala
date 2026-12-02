// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates.
// Proprietary code. All rights reserved.

package com.digitalasset.canton

import org.wartremover.{WartTraverser, WartUniverse}

/** Flags references to `representative` on a `RepresentativeProtocolVersion` (see documentation of
  * the method to understand why it is a problem).
  */
object NoLiftedRepresentativeProtocolVersion extends WartTraverser {
  val message: String =
    "Do not use `representative` on a representative protocol version but pass a proper protocol version instead."

  def apply(u: WartUniverse): u.Traverser = {
    import u.universe.*

    val representativeName = TermName("representative")
    val rpvName = TermName("RepresentativeProtocolVersion")

    new Traverser {
      override def traverse(tree: Tree): Unit =
        tree match {
          case t if hasWartAnnotation(u)(t) => // Ignore trees marked by SuppressWarnings
          case _: Select
              if tree.symbol.name.toTermName == representativeName && tree.symbol.owner.name.toTermName == rpvName =>
            error(u)(tree.pos, message)
            super.traverse(tree)

          case _ =>
            super.traverse(tree)
        }
    }
  }
}
