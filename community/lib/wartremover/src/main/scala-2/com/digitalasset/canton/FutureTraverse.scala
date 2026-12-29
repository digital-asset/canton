// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates.
// Proprietary code. All rights reserved.

package com.digitalasset.canton

import cats.{Foldable, Traverse, TraverseFilter}
import org.wartremover.{WartTraverser, WartUniverse}

/** Cats' traverse and sequence methods do not specify the evaluation behaviour and this behaviour
  * has changed between minor versions (e.g., 2.6 and 2.7). When we traverse over containers, we
  * should therefore be explicit whether the traversal is parallel or sequential. This wart flags
  * all usages of Cats' syntax extensions for future-like applicatives, except when used with the
  * singleton containers [[scala.Option]] and [[scala.Either]].
  *
  * Limitations:
  *   - It does not flag traverse calls whose applicative instance is more general and can be
  *     instantiated with a future-like instance.
  */
object FutureTraverse extends WartTraverser {
  def errorMessageFor(methodName: String, hint: String = ""): String =
    s"Do not use $methodName with future-like applicatives.${if (hint.isEmpty) "" else " "}$hint"

  override def apply(u: WartUniverse): u.Traverser = {
    import u.universe.*

    /* Describes a method call that should be flagged by this wart
     *
     * @param methodName The name of the method
     * @param receiverTypeSymbol The type symbol of the receiver that declared the called method
     * @param applicativePosition The type argument of the method that should be future-like
     * @param hint A hint to be included in the error message
     */
    final case class ForbiddenMethod(
        methodName: TermName,
        receiverTypeSymbol: Symbol,
        applicativePosition: Int,
        hint: String,
    ) {
      require(applicativePosition >= 0, s"Type argument position must be non-negative")
    }
    object ForbiddenMethod {
      def apply(
          method: String,
          receiverTypeSymbol: Symbol,
          applicativePosition: Int,
          hint: String = "",
      ): ForbiddenMethod =
        ForbiddenMethod(
          TermName(method),
          receiverTypeSymbol,
          applicativePosition,
          hint,
        )
    }

    // Cats has two ways to call traverse and friends: Through the `Traverse` type class
    // and through the syntax extension method in the corresponding `Ops` class
    // So we need to test for both of them
    val traverseTrait = typeOf[Traverse[Seq]].typeSymbol
    require(traverseTrait != NoSymbol)
    val traverseOps = typeOf[Traverse.Ops[Seq, Int]].typeSymbol
    require(traverseOps != NoSymbol)

    val foldableTrait = typeOf[Foldable[Seq]].typeSymbol
    require(foldableTrait != NoSymbol)
    val foldableOps = typeOf[Foldable.Ops[Seq, Int]].typeSymbol
    require(foldableOps != NoSymbol)

    val traverseFilterTrait = typeOf[TraverseFilter[Seq]].typeSymbol
    require(traverseFilterTrait != NoSymbol)
    val traverseFilterOps = typeOf[TraverseFilter.Ops[Seq, Int]].typeSymbol
    require(traverseFilterOps != NoSymbol)

    // There are two implicits for Traverse[Option]:
    // - cats.instances.OptionInstances.catsStdInstancesForOption
    // - cats.UnorderedFoldable.catsTraverseForOption
    // the latter actually delegates to the former, but for the sake of this check,
    // they are different symbols and therefore need to be handled separately
    val optionInstancesTrait = typeOf[cats.instances.OptionInstances]
    val stdInstancesForOptionSymbol =
      optionInstancesTrait.decl(TermName("catsStdInstancesForOption"))
    require(stdInstancesForOptionSymbol != NoSymbol)
    val unorderedFoldableCompanion = typeOf[cats.UnorderedFoldable[List]].companion
    val traverseInstanceOptionSymbol =
      unorderedFoldableCompanion.decl(TermName("catsTraverseForOption"))
    require(traverseInstanceOptionSymbol != NoSymbol)
    val traverseInstanceEitherSymbol =
      unorderedFoldableCompanion.decl(TermName("catsTraverseForEither"))
    require(traverseInstanceEitherSymbol != NoSymbol)
    val functorFilterCompanion = typeOf[cats.FunctorFilter[List]].companion
    val traverseFilterInstanceOptionSymbol =
      functorFilterCompanion.decl(TermName("catsTraverseFilterForOption"))
    require(traverseFilterInstanceOptionSymbol != NoSymbol)
    val traverseInstanceTupleSymbol =
      unorderedFoldableCompanion.member(TermName("catsUnorderedFoldableInstancesForTuple2"))
    require(traverseInstanceTupleSymbol != NoSymbol)

    val forbidden: Seq[ForbiddenMethod] = Seq(
      ForbiddenMethod(
        "traverse",
        traverseOps,
        0,
        "Use MonadUtil.parTraverseWithLimit, MonadUtil.sequentialTraverse or, if unbounded parallelism is intended, MonadUtil.parTraverseUnbounded.",
      ),
      ForbiddenMethod(
        "traverse",
        traverseTrait,
        0,
        "Use MonadUtil.parTraverseWithLimit, MonadUtil.sequentialTraverse or, if unbounded parallelism is intended, MonadUtil.parTraverseUnbounded.",
      ),
      ForbiddenMethod("traverseTap", traverseOps, 0),
      ForbiddenMethod("traverseTap", traverseTrait, 0),
      ForbiddenMethod(
        "flatTraverse",
        traverseOps,
        0,
        "Use MonadUtil.parTraverseWithLimit followed by a flatten, MonadUtil.sequentialTraverse or, if unbounded parallelism is intended, MonadUtil.parFlatTraverseUnbounded.",
      ),
      ForbiddenMethod(
        "flatTraverse",
        traverseTrait,
        0,
        "Use MonadUtil.parTraverseWithLimit followed by a flatten, MonadUtil.sequentialTraverse or, if unbounded parallelism is intended, MonadUtil.parFlatTraverseUnbounded.",
      ),
      ForbiddenMethod(
        "traverse_",
        foldableOps,
        0,
        "Use MonadUtil.parTraverseWithLimit_, MonadUtil.sequentialTraverse_ or, if unbounded parallelism is intended, MonadUtil.parTraverseUnbounded_.",
      ),
      ForbiddenMethod(
        "traverse_",
        foldableTrait,
        0,
        "Use MonadUtil.parTraverseWithLimit_, MonadUtil.sequentialTraverse_ or, if unbounded parallelism is intended, MonadUtil.parTraverseUnbounded_.",
      ),
      ForbiddenMethod(
        "traverseFilter",
        traverseFilterOps,
        0,
        "Use MonadUtil.parTraverseFilterWithLimit, MonadUtil.sequentialTraverseFilter or, if unbounded parallelism is intended, MonadUtil.parTraverseFilterUnbounded.",
      ),
      ForbiddenMethod(
        "traverseFilter",
        traverseFilterTrait,
        0,
        "Use MonadUtil.parTraverseFilterWithLimit, MonadUtil.sequentialTraverseFilter or, if unbounded parallelism is intended, MonadUtil.parTraverseFilterUnbounded.",
      ),
      ForbiddenMethod(
        "filterA",
        traverseFilterOps,
        0,
        "Use MonadUtil.parTraverseFilterWithLimit with Option.when, MonadUtil.sequentialTraverseFilter or, if unbounded parallelism is intended, MonadUtil.parFilterAUnbounded.",
      ),
      ForbiddenMethod(
        "filterA",
        traverseFilterTrait,
        0,
        "Use MonadUtil.parTraverseFilterWithLimit with Option.when, MonadUtil.sequentialTraverseFilter or, if unbounded parallelism is intended, MonadUtil.parFilterAUnbounded.",
      ),
    )

    val allowedImplicits = Seq(
      traverseInstanceOptionSymbol,
      traverseInstanceEitherSymbol,
      traverseFilterInstanceOptionSymbol,
      stdInstancesForOptionSymbol,
      traverseInstanceTupleSymbol,
    )
    val futureLikeType = typeOf[DoNotTraverseLikeFuture]
    val futureLikeTester = FutureLikeTester.tester(u)(futureLikeType)
    val allowTraverseSingleContainerType = typeOf[AllowTraverseSingleContainer]

    def hasAllowTraverseSingleContainerAnnotation(symbol: Symbol): Boolean = {
      val annotations = symbol.annotations
      annotations.exists(_.tree.tpe =:= allowTraverseSingleContainerType)
    }

    def isSingletonContainer(receiver: Tree): Boolean = receiver match {
      case Apply(_, List(implicitArg))
          if allowedImplicits.contains(implicitArg.symbol) ||
            hasAllowTraverseSingleContainerAnnotation(implicitArg.symbol) =>
        true
      case _ => false
    }

    def isForbidden(receiver: Tree, method: Name, tyArgs: List[Tree]): Option[String] = {
      val receiverTpe = receiver.tpe
      forbidden
        .find { forbid =>
          forbid.methodName == method &&
          receiverTpe.typeConstructor
            .baseType(forbid.receiverTypeSymbol)
            .typeConstructor
            .typeSymbol == forbid.receiverTypeSymbol &&
          tyArgs.sizeCompare(forbid.applicativePosition) >= 0 &&
          futureLikeTester(tyArgs(forbid.applicativePosition).tpe.typeConstructor) &&
          !isSingletonContainer(receiver)
        }
        .map { forbid =>
          errorMessageFor(forbid.methodName.toString, forbid.hint)
        }
    }

    new u.Traverser {

      override def traverse(tree: Tree): Unit =
        tree match {
          // Ignore trees marked by SuppressWarnings
          case t if hasWartAnnotation(u)(t) =>
          case TypeApply(Select(receiver, method), tyargs) =>
            isForbidden(receiver, method, tyargs) match {
              case None => super.traverse(tree)
              case Some(message) =>
                error(u)(tree.pos, message)
            }
          case _ =>
            super.traverse(tree)
        }
    }
  }
}
