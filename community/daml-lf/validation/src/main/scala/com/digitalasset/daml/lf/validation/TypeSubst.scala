// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.daml.lf.validation

import cats.Eval
import cats.syntax.apply.*
import cats.syntax.traverse.*
import com.digitalasset.daml.lf.data.Ref.Name
import com.digitalasset.daml.lf.data.{ImmArray, Struct}
import com.digitalasset.daml.lf.language.Ast.*
import com.digitalasset.daml.lf.language.iterable.TypeIterable
import com.digitalasset.daml.lf.validation.Util.*

import scala.annotation.tailrec

private[validation] object TypeSubst {

  def substitute(subst: Map[TypeVarName, Type], typ: Type): Type =
    new Substitution(subst).apply(typ)

  def substitute(subst: Map[TypeVarName, Type], dataCons: DataCons): DataCons = {
    val substitution = new Substitution(subst)
    dataCons match {
      case DataRecord(fields) =>
        DataRecord(fields.transform((_, x) => substitution(x)))
      case DataVariant(variants) =>
        DataVariant(variants.transform((_, x) => substitution(x)))
      case _: DataEnum | DataInterface =>
        dataCons
    }
  }

  def substitute(subst: Map[TypeVarName, Type], app: TypeConApp): TypeConApp = app match {
    case TypeConApp(tycon, args) =>
      val substitution = new Substitution(subst)
      TypeConApp(tycon, args.map(substitution(_)))
  }

  private final class Substitution(subst: Map[TypeVarName, Type]) {

    // the variables of the substituted types, only computed when a forall needs them
    private lazy val argVars: Set[TypeVarName] = vars(subst.values)

    def apply(typ: Type): Type = new Run(typ).result

    // a substitution into a single type
    private final class Run(typ: Type) {

      // the variables of typ, only computed when a forall is renamed; fresh names must avoid them
      private lazy val typVars: Set[TypeVarName] = vars(List(typ))

      def result: Type = go(Set.empty, subst, typ).value

      // bound: the binders introduced on the way down
      private def nestedGo(
          bound: Set[TypeVarName],
          subst0: Map[TypeVarName, Type],
          typ0: Type,
      ): Eval[Type] =
        Eval.defer(go(bound, subst0, typ0))

      private def go(
          bound: Set[TypeVarName],
          subst0: Map[TypeVarName, Type],
          typ0: Type,
      ): Eval[Type] =
        typ0 match {
          // traverse a List: stack-safe for Eval, unlike ImmArray's traverse which nests .value
          case TSynApp(syn, args) =>
            args.toList
              .traverse(nestedGo(bound, subst0, _))
              .map(substArgs => TSynApp(syn, ImmArray.from(substArgs)))
          case TVar(name) => Eval.now(subst0.getOrElse(name, typ0))
          case TTyCon(_) | TBuiltin(_) | TNat(_) => Eval.now(typ0)
          case TApp(t1, t2) =>
            (nestedGo(bound, subst0, t1), nestedGo(bound, subst0, t2)).mapN(TApp(_, _))
          case TForall((v0, k), t) =>
            if (bound(v0) || argVars(v0)) {
              val v1 = freshTypeVarName(argVars ++ typVars ++ bound)
              val subst1 = subst0 + (v0 -> TVar(v1))
              nestedGo(bound + v1, subst1, t).map(substT => TForall(v1 -> k, substT))
            } else
              nestedGo(bound + v0, subst0 - v0, t).map(substT => TForall(v0 -> k, substT))
          case TStruct(ts) =>
            ts.iterator.toList
              .traverse { case (name, t) => nestedGo(bound, subst0, t).map(name -> _) }
              .map(substFields => TStruct(Struct.assertFromSeq(substFields)))
        }
    }
  }

  private def freshTypeVarName(fv: Set[TypeVarName]): TypeVarName =
    LazyList
      .from(0)
      .map(i => Name.assertFromString("$freshVar" + i.toString))
      .filterNot(fv.contains)(0)

  // all variables occurring in types, free or bound
  private def vars(types: Iterable[Type]): Set[TypeVarName] = {
    @tailrec
    def loop(acc: Set[TypeVarName], todo: List[Type]): Set[TypeVarName] = todo match {
      case Nil => acc
      case TVar(name) :: rest => loop(acc + name, rest)
      case typ :: rest => loop(acc, TypeIterable(typ).toList ++ rest)
    }
    loop(Set.empty, types.toList)
  }

}
