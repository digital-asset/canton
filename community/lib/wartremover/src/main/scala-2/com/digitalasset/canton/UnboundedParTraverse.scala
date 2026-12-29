// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates.
// Proprietary code. All rights reserved.

package com.digitalasset.canton

import org.wartremover.{WartTraverser, WartUniverse}

/** Flags Cats' parallel traverse and sequence methods for future-like effects, because they start
  * all effects at once. These are `parTraverse`, `parTraverse_`, `parTraverseVoid`,
  * `parFlatTraverse`, `parTraverseFilter`, `parFilterA`, `parSequence`, `parSequence_`,
  * `parSequenceVoid`, `parFlatSequence` and `parSequenceFilter`. Use one of the bounded `MonadUtil`
  * variants, or the matching `MonadUtil.par...Unbounded` method where unbounded parallelism is
  * intended.
  *
  * Limitations:
  *   - Only the syntax extensions and the methods of `cats.Parallel` listed above are flagged. The
  *     other `par*` methods (for example `parUnorderedTraverse`, `parNonEmptyTraverse`,
  *     `parBitraverse`, `parFoldMapA` and `parProduct`) are not. Neither are Cats' `sequence`,
  *     `Future.sequence` and `FutureUnlessShutdown.sequence`, although on a collection of
  *     already-started futures they do the same as `parSequence`.
  *   - Containers with at most one element, such as `Option`, are flagged too, although there is
  *     nothing to parallelize. Use plain `traverse` there, which `FutureTraverse` allows.
  *   - Calls with an effect type that is an abstract type parameter are not flagged.
  */
object UnboundedParTraverse extends WartTraverser {

  /** What to use instead, for each flagged method, when unbounded parallelism is intended */
  private val unboundedAlternative: Map[String, String] = Map(
    "parTraverse" -> "MonadUtil.parTraverseUnbounded",
    "parTraverse_" -> "MonadUtil.parTraverseUnbounded_",
    "parTraverseVoid" -> "MonadUtil.parTraverseUnbounded_",
    "parFlatTraverse" -> "MonadUtil.parFlatTraverseUnbounded",
    "parTraverseFilter" -> "MonadUtil.parTraverseFilterUnbounded",
    "parFilterA" -> "MonadUtil.parFilterAUnbounded",
    "parSequence" -> "MonadUtil.parTraverseUnbounded(xs)(identity)",
    "parSequence_" -> "MonadUtil.parTraverseUnbounded_(xs)(identity)",
    "parSequenceVoid" -> "MonadUtil.parTraverseUnbounded_(xs)(identity)",
    "parFlatSequence" -> "MonadUtil.parFlatTraverseUnbounded(xs)(identity)",
    "parSequenceFilter" -> "MonadUtil.parTraverseFilterUnbounded(xs)(identity)",
  )

  private val filterMethods: Set[String] =
    Set("parTraverseFilter", "parFilterA", "parSequenceFilter")

  private val sequenceMethods: Set[String] =
    Set("parSequence", "parSequence_", "parSequenceVoid", "parFlatSequence", "parSequenceFilter")

  def errorMessageFor(methodName: String): String = {
    val boundedAlternative =
      if (filterMethods.contains(methodName))
        "MonadUtil.parTraverseFilterWithLimit or MonadUtil.sequentialTraverseFilter"
      else
        "MonadUtil.parTraverseWithLimit, MonadUtil.batchedSequentialTraverse " +
          "or MonadUtil.sequentialTraverse"

    val eagerFutureHint =
      if (sequenceMethods.contains(methodName))
        " (pass the inputs and effect function directly, not an already-started collection of " +
          "futures)"
      else ""

    s"Do not use $methodName with future-like applicatives: it runs all effects at once. " +
      "If that is deliberate, for example because the input is small and fixed, use " +
      s"${unboundedAlternative.getOrElse(methodName, "MonadUtil.parTraverseUnbounded")} and " +
      "state why in a comment. " +
      s"Otherwise use $boundedAlternative$eagerFutureHint. " +
      "For a single container such as an Option, Either or tuple, use the method without the " +
      "par prefix instead, for example traverse: FutureTraverse allows it there."
  }

  private val parallelMethods: Set[String] = unboundedAlternative.keySet

  // Methods whose effect type is a type argument of the method itself.
  // Fully qualified name of the declaring class -> (flagged methods, index of the effect type)
  private val effectInMethodTypeArgs: Map[String, (Set[String], Int)] = Map(
    "cats.syntax.ParallelTraversableOps1" -> (Set("parTraverse"), 0),
    "cats.syntax.ParallelTraversable_Ops" -> (Set("parTraverse_", "parTraverseVoid"), 0),
    "cats.syntax.ParallelFlatTraversableOps1" -> (Set("parFlatTraverse"), 0),
    "cats.syntax.ParallelTraverseFilterOps" -> (Set("parTraverseFilter", "parFilterA"), 0),
    "cats.Parallel" -> (parallelMethods, 1),
  )

  // Methods without type arguments, whose effect type is a type argument of the syntax class.
  // Fully qualified name of the declaring class -> (flagged methods, index of the effect type)
  private val effectInClassTypeArgs: Map[String, (Set[String], Int)] = Map(
    "cats.syntax.ParallelSequenceOps1" -> (Set("parSequence"), 1),
    "cats.syntax.ParallelSequence_Ops" -> (Set("parSequence_", "parSequenceVoid"), 1),
    "cats.syntax.ParallelFlatSequenceOps1" -> (Set("parFlatSequence"), 1),
    "cats.syntax.ParallelSequenceFilterOps" -> (Set("parSequenceFilter"), 1),
  )

  override def apply(u: WartUniverse): u.Traverser = {
    import u.universe.*

    val futureLikeTester = FutureLikeTester.tester(u)(typeOf[DoNotTraverseLikeFuture])

    // The symbol's name, not the tree's: a renaming import changes the tree's name.
    def flaggedMethod(
        table: Map[String, (Set[String], Int)],
        sel: Select,
    ): Option[(String, Int)] =
      Option(sel.symbol).filter(_ != NoSymbol).flatMap { symbol =>
        val name = symbol.name.decodedName.toString
        // Compare the name first: most trees do not match, and `fullName` builds a new string.
        if (!parallelMethods.contains(name)) None
        else
          table.get(symbol.owner.fullName).collect {
            case (methods, idx) if methods.contains(name) => (name, idx)
          }
      }

    new u.Traverser {
      override def traverse(tree: Tree): Unit =
        tree match {
          case t if hasWartAnnotation(u)(t) =>
          case TypeApply(sel @ Select(_, _), tyArgs) =>
            flaggedMethod(effectInMethodTypeArgs, sel) match {
              case Some((name, idx))
                  if tyArgs.sizeCompare(idx) > 0 && futureLikeTester(tyArgs(idx).tpe) =>
                error(u)(tree.pos, errorMessageFor(name))
              case _ =>
            }
            super.traverse(tree)
          case sel @ Select(qualifier, _) =>
            flaggedMethod(effectInClassTypeArgs, sel) match {
              case Some((name, idx)) if qualifier.tpe != null =>
                val classTypeArgs = qualifier.tpe.baseType(sel.symbol.owner).typeArgs
                if (classTypeArgs.sizeCompare(idx) > 0 && futureLikeTester(classTypeArgs(idx)))
                  error(u)(tree.pos, errorMessageFor(name))
              case _ =>
            }
            super.traverse(tree)
          case _ => super.traverse(tree)
        }
    }
  }
}
