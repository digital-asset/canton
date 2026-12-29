// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.daml.lf.validation

import com.digitalasset.daml.lf.data.{ImmArray, Ref}
import com.digitalasset.daml.lf.language.Ast.*
import com.digitalasset.daml.lf.testing.parser.Implicits.SyntaxHelper
import com.digitalasset.daml.lf.testing.parser.ParserParameters
import org.scalatest.matchers.should.Matchers
import org.scalatest.prop.TableDrivenPropertyChecks
import org.scalatest.wordspec.AnyWordSpec

import scala.util.Random

class AlphaEquivSpec extends AnyWordSpec with TableDrivenPropertyChecks with Matchers {

  private[this] implicit val parserParameters: ParserParameters[this.type] =
    ParserParameters.default

  import SpecUtil.*

  "alphaEquiv" should {

    "is reflexive" in {

      val types = Table(
        "type",
        t"alpha",
        t"Int64",
        t"M:C",
        t"M:C alpha",
        t"alpha -> beta",
        t"forall beta1 . beta1 alpha",
        t"M:C (t1 t2) (t2 -> t1) t2",
      )

      forEvery(types) { (typ: Type) =>
        typ should ===(typ)
      }

    }

    "succeeds on term where bounds variables are renamed with non-free variables" in {

      val types1 = List(
        t"beta (forall beta1 . beta1 alpha)",
        t"beta (forall gamma . gamma alpha)",
        t"beta (forall beta . beta alpha)",
      )

      for (t1 <- types1; t2 <- types1) t1 should ===(t2)

      val types2 = List(
        t"beta (forall beta1 . beta1 -> forall beta2. beta1 beta2 alpha)",
        t"beta (forall beta2 . beta2 -> forall beta1. beta2 beta1 alpha)",
      )

      for (t1 <- types2; t2 <- types2) t1 should ===(t2)

      val types3 = List(
        t"beta (forall beta1 . beta1 -> (forall beta2. M:C beta2 alpha))",
        t"beta (forall beta2 . beta2 -> (forall beta1. M:C beta1 alpha))",
        t"beta (forall beta . beta -> (forall beta. M:C beta alpha))",
      )

      for (t1 <- types3; t2 <- types3) t1 should ===(t2)
    }

    "fails on terms where bounds variables are renamed with free variable" in {

      t"forall beta. beta alpha gamma" should !==(t"forall alpha . alpha alpha gamma")

      t"forall beta1. beta1 -> (forall beta2. beta1 beta2 alpha)" should !==(
        t"forall beta2. beta2 -> (forall beta2. beta2 beta2 alpha)"
      )

    }

  }

  "alphaEquivUpToSynonyms" should {

    "not unfold synonyms that are equal by name" in {
      // looking up this synonym throws, so it must never be unfolded
      val lookupUndefined: (Ref.TypeSynId, ImmArray[Type]) => DTypeSyn =
        (syn, _) => throw new IllegalStateException(s"unfolded $syn")

      val equalByName = List(
        t"||Mod:Undefined Int64||" -> t"||Mod:Undefined Int64||",
        t"forall a. ||Mod:Undefined a|| -> a" -> t"forall b. ||Mod:Undefined b|| -> b",
      )
      for ((t1, t2) <- equalByName)
        AlphaEquiv.alphaEquivUpToSynonyms(t1, t2, lookupUndefined) shouldBe true

      // otherwise the synonym is unfolded
      an[IllegalStateException] should be thrownBy {
        AlphaEquiv.alphaEquivUpToSynonyms(
          t"||Mod:Undefined Int64||",
          t"||Mod:Undefined Bool||",
          lookupUndefined,
        )
      }
    }

    "agree with fully substituting synonyms away" in {
      val pkg = p"""
        metadata ( 'pkg' : '1.0.0' )
        module Mod {
          synonym SynInt = Int64 ;
          synonym SynId (a: *) = a ;
          synonym SynSelf (a: *) = a -> a ;
          synonym SynFunc (a: *) (b: *) = a -> b ;
          synonym SynFlip (a: *) (b: *) = ||Mod:SynFunc b a|| ;
          synonym SynConst (a: *) (b: *) = a ;
          synonym SynForall (a: *) = forall (b: *). a -> b ;
          synonym SynPair (a: *) (b: *) = <one: a, two: b> ;
        }
      """
      def synId(name: String): Ref.TypeSynId =
        Ref.Identifier(
          parserParameters.defaultPackageId,
          Ref.QualifiedName.assertFromString(s"Mod:$name"),
        )
      val synonyms: Map[Ref.TypeSynId, DTypeSyn] =
        pkg.modules(Ref.DottedName.assertFromString("Mod")).definitions.collect {
          case (name, syn: DTypeSyn) => synId(name.dottedName) -> syn
        }
      def lookup(syn: Ref.TypeSynId, args: ImmArray[Type]): DTypeSyn = {
        val synDef = synonyms(syn)
        synDef.params.length shouldBe args.length
        synDef
      }

      // the implementation before unfolding in a scope: substitute every synonym away, then compare
      def naiveExpand(typ: Type): Type = typ match {
        case TSynApp(syn, args) =>
          val DTypeSyn(params, body) = lookup(syn, args)
          naiveExpand(
            TypeSubst.substitute((params.iterator.map(_._1) zip args.iterator).toMap, body)
          )
        case TApp(f, a) => TApp(naiveExpand(f), naiveExpand(a))
        case TForall(binder, body) => TForall(binder, naiveExpand(body))
        case TStruct(fields) => TStruct(fields.mapValues(naiveExpand))
        case _ => typ
      }
      def naiveAlphaEquiv(t1: Type, t2: Type): Boolean =
        AlphaEquiv.alphaEquiv(t1, t2) ||
          AlphaEquiv.alphaEquiv(naiveExpand(t1), naiveExpand(t2))

      // few leaves and variable names, so that random types are often equivalent
      val random = new Random(0)
      val varNames = List("alpha", "b").map(Ref.Name.assertFromString)
      val synApps: List[(Ref.TypeSynId, DTypeSyn)] = synonyms.toList.sortBy(_._1.toString)
      def genType(depth: Int): Type =
        random.nextInt(if (depth == 0) 3 else 7) match {
          case 0 => TBuiltin(BTInt64)
          case 1 => TVar(varNames(random.nextInt(varNames.size)))
          case 2 => TSynApp(synId("SynInt"), ImmArray.empty)
          case 3 => TForall(varNames(random.nextInt(varNames.size)) -> KStar, genType(depth - 1))
          case 4 => TApp(TApp(TBuiltin(BTArrow), genType(depth - 1)), genType(depth - 1))
          case _ =>
            val (syn, synDef) = synApps(random.nextInt(synApps.size))
            TSynApp(syn, synDef.params.map(_ => genType(depth - 1)))
        }
      val types = List.fill(300)(genType(4))

      val results =
        for (t1 <- types; t2 <- types)
          yield (t1, t2, naiveAlphaEquiv(t1, t2), AlphaEquiv.alphaEquivUpToSynonyms(t1, t2, lookup))
      results.filter { case (_, _, expected, actual) => expected != actual } shouldBe empty
      // guards against a generator producing only unequal pairs
      results.count(_._3) should be > 2 * types.size
    }
  }
}
