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

  def apply(u: WartUniverse): u.Traverser =
    new u.Traverser(this) {
      import q.reflect.*

      private def isLiftedRepresentativeProtocolVersion(symbol: Symbol) =
        !symbol.isNoSymbol &&
          symbol.name == "representative" &&
          symbol.owner.name == "RepresentativeProtocolVersion"

      override def traverseTree(tree: Tree)(owner: Symbol): Unit =
        tree match
          // Ignore trees marked by SuppressWarnings
          case _ if hasWartAnnotation(tree) => ()

          case _: Select if isLiftedRepresentativeProtocolVersion(tree.symbol) =>
            error(tree.pos, message)
            super.traverseTree(tree)(owner)

          case _ =>
            super.traverseTree(tree)(owner)
    }
}
