// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.daml.lf.validation

import com.digitalasset.daml.lf.data.ImmArray
import com.digitalasset.daml.lf.data.Ref.TypeSynId
import com.digitalasset.daml.lf.language.Ast.*

import scala.annotation.tailrec
import scala.collection.mutable

private[validation] object AlphaEquiv {

  sealed trait SynonymMode
  // compares type synonyms by name and arguments; equivalence ByName implies it ExpandingHead
  case object ByName extends SynonymMode
  // unfolds type synonyms where needed; lookupSyn returns the definition of a synonym applied to the given arguments
  final case class ExpandingHead(lookupSyn: (TypeSynId, ImmArray[Type]) => DTypeSyn)
      extends SynonymMode

  def alphaEquiv(t1: Type, t2: Type, mode: SynonymMode = ByName): Boolean =
    alphaEquivList(mode, List(Item(0, Map.empty, t1, Map.empty, t2)))

  // ByName is just a fast path: it implies ExpandingHead, so dropping it gives the same result
  def alphaEquivUpToSynonyms(
      t1: Type,
      t2: Type,
      lookupSyn: (TypeSynId, ImmArray[Type]) => DTypeSyn,
  ): Boolean =
    alphaEquiv(t1, t2, ByName) || alphaEquiv(t1, t2, ExpandingHead(lookupSyn))

  private sealed abstract class Binding
  // a forall binder, introduced on both sides at the same depth
  private final case class Bound(depth: Int) extends Binding
  // a synonym parameter, standing for an argument interpreted in the caller's scope
  private final case class Arg(typ: Type, scope: Scope) extends Binding

  private type Scope = Map[TypeVarName, Binding]

  private final case class Item(depth: Int, scope1: Scope, t1: Type, scope2: Scope, t2: Type)

  // identity of a pair after head normalization; never compares types structurally
  // depth is not part of the key: Bound levels reachable from a scope are always below the
  // current depth, so binders opened later get fresh levels and the result does not depend on it
  private final class Seen(val t1: Type, val scope1: Scope, val t2: Type, val scope2: Scope) {
    override def equals(that: Any): Boolean = that match {
      case that: Seen =>
        (t1 eq that.t1) && (scope1 eq that.scope1) && (t2 eq that.t2) && (scope2 eq that.scope2)
      case _ => false
    }
    override def hashCode(): Int =
      ((System.identityHashCode(t1) * 31 + System.identityHashCode(scope1)) * 31 +
        System.identityHashCode(t2)) * 31 + System.identityHashCode(scope2)
  }

  // replaces synonym parameters at the head of a type by their arguments
  @tailrec
  private def resolve(scope: Scope, typ: Type): (Scope, Type) =
    typ match {
      case TVar(x) =>
        scope.get(x) match {
          case Some(Arg(arg, argScope)) => resolve(argScope, arg)
          case _ => (scope, typ)
        }
      case _ =>
        (scope, typ)
    }

  // unfolds synonym applications and synonym parameters at the head of a type
  @tailrec
  private def whnf(mode: SynonymMode, scope0: Scope, typ0: Type): (Scope, Type) =
    resolve(scope0, typ0) match {
      case (scope, typ @ TSynApp(syn, args)) =>
        mode match {
          case ExpandingHead(lookupSyn) =>
            val DTypeSyn(params, body) = lookupSyn(syn, args)
            val bodyScope: Scope =
              (params.iterator.map(_._1) zip args.iterator.map(Arg(_, scope))).toMap
            whnf(mode, bodyScope, body)
          case ByName =>
            (scope, typ)
        }
      case resolved =>
        resolved
    }

  private def alphaEquivList(mode: SynonymMode, items: List[Item]): Boolean = {
    // the result is the conjunction of all pairs, so a pair seen before can be skipped
    // this keeps synonyms that repeat a parameter linear, e.g. D a = a -> a in D (D (.. (D Unit)))
    // TODO(#37885): synonyms that repeat a synonym application (A a = B a -> B a) may still blow
    // up, when the two sides hold equal but distinct objects for the repeated application
    val seen = mode match {
      case ExpandingHead(_) => Some(mutable.HashSet.empty[Seen])
      case ByName => None
    }

    @tailrec
    def loop(items: List[Item]): Boolean = items match {
      case Nil => true
      case Item(depth, scope10, t10, scope20, t20) :: items =>
        // the key is taken before unfolding synonyms: occurrences of the same parameter
        // resolve to the same argument, while each unfolding allocates a fresh scope
        val (rScope1, r1) = resolve(scope10, t10)
        val (rScope2, r2) = resolve(scope20, t20)
        if (seen.exists(!_.add(new Seen(r1, rScope1, r2, rScope2))))
          loop(items)
        else {
          val (scope1, t1) = whnf(mode, rScope1, r1)
          val (scope2, t2) = whnf(mode, rScope2, r2)
          def item(x1: Type, x2: Type) = Item(depth, scope1, x1, scope2, x2)
          (t1, t2) match {
            case (TVar(x1), TVar(x2)) =>
              ((scope1.get(x1), scope2.get(x2)) match {
                case (Some(Bound(d1)), Some(Bound(d2))) => d1 == d2
                case (None, None) => x1 == x2
                case _ => false
              }) && loop(items)
            case (TNat(n1), TNat(n2)) =>
              n1 == n2 && loop(items)
            case (TTyCon(c1), TTyCon(c2)) =>
              c1 == c2 && loop(items)
            case (TApp(f1, a1), TApp(f2, a2)) =>
              loop(item(f1, f2) :: item(a1, a2) :: items)
            case (TBuiltin(b1), TBuiltin(b2)) =>
              b1 == b2 && loop(items)
            case (TForall((varName1, kind1), b1), TForall((varName2, kind2), b2)) =>
              kind1 == kind2 &&
              loop(
                Item(
                  depth + 1,
                  scope1.updated(varName1, Bound(depth)),
                  b1,
                  scope2.updated(varName2, Bound(depth)),
                  b2,
                ) :: items
              )
            case (TStruct(fs1), TStruct(fs2)) =>
              (fs1.names sameElements fs2.names) && {
                val more = (fs1.values zip fs2.values).map { case (x1, x2) => item(x1, x2) }
                loop(more ++: items)
              }
            case (TSynApp(f, xs), TSynApp(g, ys)) =>
              // only reached in ByName mode, ExpandingHead unfolds synonyms in whnf
              f == g && xs.length == ys.length && {
                val more = (xs.iterator zip ys.iterator).map { case (x1, x2) => item(x1, x2) }
                loop(more ++: items)
              }
            case _ =>
              false
          }
        }
    }

    loop(items)
  }
}
