// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.http.json.v2.damldefinitionsservice

import com.digitalasset.daml.lf.data.{Numeric, Ref}
import com.digitalasset.daml.lf.language.Ast.*
import com.digitalasset.daml.lf.language.TypeSig.{SerializableType, TemplateOrInterface}
import com.digitalasset.daml.lf.language.Util as AstUtil
import com.digitalasset.daml.lf.testing.parser.Implicits.*
import com.digitalasset.daml.lf.testing.parser.ParserParameters
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.{EitherValues, OptionValues}

import scala.annotation.tailrec

class DamlDefinitionsBuildersSpec
    extends AnyWordSpec
    with Matchers
    with OptionValues
    with EitherValues {

  private implicit val parserParameters: ParserParameters[this.type] = ParserParameters.default
  private val pkgId = parserParameters.defaultPackageId
  private val modName = Ref.DottedName.assertFromString("Mod")
  private def id(name: String) =
    Ref.Identifier(pkgId, Ref.QualifiedName(modName, Ref.DottedName.assertFromString(name)))
  private val templateId = id("T")
  private val boxId = id("Box")

  private val pkg =
    p"""
       metadata ( 'pkg' : '1.0.0' )
       module Mod {
         record @serializable Box (a: *) = { content: a };
         record @serializable T = {
           actor: Party,
           xs: List (Option Int64),
           m: GenMap Text (Mod:Box Int64),
           tm: TextMap Party,
           n: Numeric 10,
           c: ContractId Mod:T
         };
         template (this: T) = {
           precondition True;
           signatories Cons @Party [Mod:T {actor} this] (Nil @Party);
           observers Nil @Party;
         };
       }
     """

  // the template's record with one more field `deep` of the given type
  private def withDeepField(fieldType: Type): Package = {
    val mod = pkg.modules(modName)
    val name = templateId.qualifiedName.name
    val DDataType(serializable, params, DataRecord(fields)) = mod.definitions(name): @unchecked
    val record = DataRecord(fields.slowSnoc(Ref.Name.assertFromString("deep") -> fieldType))
    pkg.copy(modules =
      Map(
        modName -> mod.copy(definitions =
          mod.definitions.updated(name, DDataType(serializable, params, record))
        )
      )
    )
  }

  private def signatures(p: Package) = Map(pkgId -> AstUtil.toSignature(p))

  private val depth = 100000

  private def nested(wrap: Type => Type): Type =
    (1 to depth).foldLeft[Type](TBuiltin(BTInt64))((t, _) => wrap(t))

  private def builtinApp(bt: BuiltinType, args: Type*): Type =
    args.foldLeft[Type](TBuiltin(bt))(TApp(_, _))

  // walks a nested SerializableType iteratively; its generated equals would overflow
  private def nesting(typ: SerializableType): Int = {
    @tailrec
    def loop(typ: SerializableType, acc: Int): Int = typ match {
      case SerializableType.List(t) => loop(t, acc + 1)
      case SerializableType.Optional(t) => loop(t, acc + 1)
      case SerializableType.GenMap(SerializableType.Text, t) => loop(t, acc + 1)
      case SerializableType.Record(_, Seq(t)) => loop(t, acc + 1)
      case _ => acc
    }
    loop(typ, 0)
  }

  "DamlDefinitionsBuilders" should {

    "describe the field types of a template" in {
      val sigs = signatures(pkg)
      val fields = DamlDefinitionsBuilders
        .buildTypeSig(pkgId, sigs(pkgId), sigs)
        .recordDefs(
          templateId
        )
      fields.fields.toList shouldBe List(
        Ref.Name.assertFromString("actor") -> SerializableType.Party,
        Ref.Name.assertFromString("xs") -> SerializableType.List(
          SerializableType.Optional(SerializableType.Int64)
        ),
        Ref.Name.assertFromString("m") -> SerializableType.GenMap(
          SerializableType.Text,
          SerializableType.Record(boxId, Seq(SerializableType.Int64)),
        ),
        Ref.Name.assertFromString("tm") -> SerializableType.GenMap(
          SerializableType.Text,
          SerializableType.Party,
        ),
        Ref.Name.assertFromString("n") -> SerializableType.Numeric(Numeric.Scale.assertFromInt(10)),
        Ref.Name.assertFromString("c") -> SerializableType.ContractId(
          Some(TemplateOrInterface.Template(templateId))
        ),
      )
    }

    "be stack safe on deeply nested field types" in {
      val cases = List(
        "List" -> nested(builtinApp(BTList, _)),
        "Optional" -> nested(builtinApp(BTOptional, _)),
        "TextMap" -> nested(builtinApp(BTTextMap, _)),
        "GenMap" -> nested(builtinApp(BTGenMap, TBuiltin(BTText), _)),
        "type application" -> nested(TApp(TTyCon(boxId), _)),
      )
      cases.foreach { case (name, fieldType) =>
        withClue(name) {
          val sigs = signatures(withDeepField(fieldType))
          val typeSig = DamlDefinitionsBuilders.buildTypeSig(pkgId, sigs(pkgId), sigs)
          nesting(typeSig.recordDefs(templateId).fields(Ref.Name.assertFromString("deep"))) shouldBe
            depth
          val definition = DamlDefinitionsBuilders.buildTemplateDefinition(templateId, sigs).value
          nesting(definition.arguments.fields(Ref.Name.assertFromString("deep"))) shouldBe depth
          val rejection =
            s"nested more than ${DamlDefinitionsBuilders.MaxSerializableTypeNesting} levels deep"
          DamlDefinitionsBuilders.checkEncodable(typeSig).left.value should include(rejection)
          DamlDefinitionsBuilders.checkEncodable(definition).left.value should include(rejection)
        }
      }
    }

    "encode definitions nested up to the limit as JSON" in {
      import Schema.Codecs.*
      import io.circe.syntax.*
      val limit = DamlDefinitionsBuilders.MaxSerializableTypeNesting
      // List^(limit - 1) Int64 is nested limit levels deep
      val fieldType =
        (1 until limit).foldLeft[Type](TBuiltin(BTInt64))((t, _) => builtinApp(BTList, t))
      val sigs = signatures(withDeepField(fieldType))
      val typeSig = DamlDefinitionsBuilders.buildTypeSig(pkgId, sigs(pkgId), sigs)
      val definition = DamlDefinitionsBuilders.buildTemplateDefinition(templateId, sigs).value
      DamlDefinitionsBuilders.validateSerializableTypeNesting(definition, limit) shouldBe true
      DamlDefinitionsBuilders.validateSerializableTypeNesting(definition, limit - 1) shouldBe false
      DamlDefinitionsBuilders.checkEncodable(typeSig).value.asJson.noSpaces should not be empty
      DamlDefinitionsBuilders.checkEncodable(definition).value.asJson.noSpaces should not be empty
    }
  }
}
