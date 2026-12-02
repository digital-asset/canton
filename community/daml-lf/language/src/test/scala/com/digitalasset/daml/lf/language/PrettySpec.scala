// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.daml.lf.language

import com.digitalasset.daml.lf.data.{ImmArray, Numeric, Ref, Struct}
import com.digitalasset.daml.lf.language.Ast.*
import org.scalatest.matchers.should.Matchers
import org.scalatest.prop.TableDrivenPropertyChecks
import org.scalatest.wordspec.AnyWordSpec

import scala.runtime.ScalaRunTime

class PrettySpec extends AnyWordSpec with TableDrivenPropertyChecks with Matchers {

  private def tv(name: String): Type = TVar(Ref.Name.assertFromString(name))
  private def app(f: Type, args: Type*): Type = args.foldLeft(f)(TApp(_, _))
  private def arrow(a: Type, b: Type): Type = app(TBuiltin(BTArrow), a, b)
  private def list(t: Type): Type = app(TBuiltin(BTList), t)
  private val int64: Type = TBuiltin(BTInt64)
  private val tyCon: Type = TTyCon(Ref.Identifier.assertFromString("pkg:Mod:T"))
  private val syn = Ref.Identifier.assertFromString("pkg:Mod:S")
  private def forall(v: String, body: Type): Type =
    TForall(Ref.Name.assertFromString(v) -> KStar, body)

  private def nestedList(depth: Int): Type = (1 to depth).foldLeft(int64)((t, _) => list(t))

  private val typeCases = Table(
    "type" -> "pretty",
    int64 -> "Int64",
    list(int64) -> "List Int64",
    list(list(tv("a"))) -> "List (List a)",
    app(tyCon, list(int64), tv("b")) -> "Mod:T (List Int64) b",
    arrow(tv("a"), arrow(tv("b"), tv("c"))) -> "a → b → c",
    arrow(arrow(tv("a"), tv("b")), tv("c")) -> "(a → b) → c",
    list(arrow(tv("a"), tv("b"))) -> "List (a → b)",
    forall("a", forall("b", arrow(tv("a"), tv("b")))) -> "∀a b. a → b",
    arrow(forall("a", tv("a")), int64) -> "(∀a. a) → Int64",
    app(TBuiltin(BTNumeric), TNat(Numeric.Scale.assertFromInt(10))) -> "Numeric 10",
    TBuiltin(BTArrow) -> "(->)",
    TSynApp(syn, ImmArray(int64, list(int64))) -> "Mod:S Int64 (List Int64)",
    TSynApp(syn, ImmArray.empty) -> "Mod:S ",
    TStruct(
      Struct.assertFromSeq(
        List(Ref.Name.assertFromString("x") -> int64, Ref.Name.assertFromString("y") -> tv("a"))
      )
    ) -> "(x: Int64, y: a)",
  )

  private val kindCases = Table(
    "kind" -> "pretty",
    KArrow(KStar, KArrow(KStar, KStar)) -> "*->*->*",
    KArrow(KArrow(KStar, KStar), KNat) -> "(*->*)->nat",
  )

  // Type and Kind override toString, so the compiler no longer generates one for their case
  // classes. ScalaRunTime._toString is the body it generated. It prints the children with their
  // real toString (ImmArray, Struct, tuples, Ref names and our override), so checking every
  // subterm checks the whole tree, and fails if any of those toStrings change.
  private def generatedToString(p: Product): String =
    if (p.productArity == 0) p.productPrefix // case objects print their name
    else ScalaRunTime._toString(p)

  private def subterms(x: Any): Iterator[Product] = x match {
    case t: Type => Iterator.single(t) ++ t.productIterator.flatMap(subterms)
    case k: Kind => Iterator.single(k) ++ k.productIterator.flatMap(subterms)
    case (a, b) => subterms(a) ++ subterms(b)
    case a: ImmArray[?] => a.iterator.flatMap(subterms)
    case s: Struct[?] => s.iterator.flatMap(subterms)
    case _ => Iterator.empty
  }

  "Type.pretty" should {

    "print types within the limits in full" in {
      forEvery(typeCases)((typ, expected) => typ.pretty shouldBe expected)
    }

    "replace subtrees beyond the depth limit by …" in {
      nestedList(3).prettyWithLimits(PrettyLimits(maxDepth = 2, maxLength = 1000)) shouldBe
        "List (List (… …))"
    }

    "stop at the length limit and mark the cut with …" in {
      list(list(int64)).prettyWithLimits(PrettyLimits(maxDepth = 100, maxLength = 8)) shouldBe
        "List (Li…"
    }

    "be stack safe and bounded on deeply nested types" in {
      val pretty = nestedList(100000).pretty
      pretty should include("…")
      pretty.length should be <= PrettyLimits.Default.maxLength + 1
    }

    "stay bounded on types that share subtrees" in {
      // 60 levels, but 2^60 nodes when unfolded
      val shared = (1 to 60).foldLeft(int64)((t, _) => app(TBuiltin(BTGenMap), t, t))
      val pretty = shared.pretty
      pretty should endWith("…")
      pretty.length should be <= PrettyLimits.Default.maxLength + 1
    }
  }

  "Kind.pretty" should {

    "print kinds within the limits in full" in {
      forEvery(kindCases)((kind, expected) => kind.pretty shouldBe expected)
    }

    "be stack safe and bounded on deeply nested kinds" in {
      val deep = (1 to 100000).foldLeft[Kind](KStar)((k, _) => KArrow(k, KStar))
      val pretty = deep.pretty
      pretty should include("…")
      pretty.length should be <= PrettyLimits.Default.maxLength + 1
    }
  }

  "toString" should {

    "keep the generated case-class format" in {
      forEvery(typeCases) { (typ, _) =>
        subterms(typ).foreach(t => t.toString shouldBe generatedToString(t))
      }
      forEvery(kindCases) { (kind, _) =>
        subterms(kind).foreach(k => k.toString shouldBe generatedToString(k))
      }
    }

    // catches a change to the generated format itself, which the check above cannot see
    "print the case-class format" in {
      forall("a", list(tv("a"))).toString shouldBe
        "TForall((a,KStar),TApp(TBuiltin(BTList),TVar(a)))"
      TSynApp(syn, ImmArray(int64)).toString shouldBe
        "TSynApp(pkg:Mod:S,ImmArray(TBuiltin(BTInt64)))"
      KArrow(KStar, KNat).toString shouldBe "KArrow(KStar,KNat)"
    }

    "be stack safe and bounded on deeply nested types and kinds" in {
      val deepType = nestedList(100000).toString
      deepType should include("…")
      deepType.length should be <= PrettyLimits.Default.maxLength + 1
      val deepKind = (1 to 100000).foldLeft[Kind](KStar)((k, _) => KArrow(k, KStar)).toString
      deepKind should include("…")
      deepKind.length should be <= PrettyLimits.Default.maxLength + 1
    }
  }
}
