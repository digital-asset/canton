// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.transcode.utils.propertygenerators

import com.digitalasset.transcode.schema
import com.digitalasset.transcode.schema.*
import org.scalacheck.Gen

import java.time.Instant
import scala.collection.mutable

object SchemaGenerator:
  type Schema = Dictionary[Descriptor]

  def generateSchema: Gen[Schema] = listOfBounded(1, 5)(entityG).map(Dictionary(_))

  def dynamicEntityGen(schema: Schema): Gen[Dictionary[DynamicValue]] =
    def go(tpe: Descriptor)(using varMap: Map[TypeVarName, DynamicValue]): Gen[DynamicValue] =
      Gen.lzy(tpe match
        case Descriptor.List(elem) =>
          listOfBounded(0, 10)(go(elem)).map(DynamicValue.List)
        case Descriptor.Optional(elem) =>
          option(go(elem)).map(DynamicValue.Optional)
        case Descriptor.TextMap(value) =>
          listOfBounded(0, 10)(Gen.zip(stringG, go(value)))
            .map(ll => DynamicValue.TextMap(ll.toMap.toSeq))
        case Descriptor.GenMap(key, value) =>
          listOfBounded(0, 10)(Gen.zip(go(key), go(value)))
            .map(ll => DynamicValue.GenMap(ll.toMap.toSeq))
        case Descriptor.Unit =>
          Gen.const(DynamicValue.Unit)
        case Descriptor.Bool =>
          booleanG.map(DynamicValue.Bool)
        case Descriptor.Text =>
          stringG.map(DynamicValue.Text)
        case Descriptor.Int64 =>
          Gen.long.map(DynamicValue.Int64)
        case Descriptor.Numeric(scale) => // todo scale
          listOfBounded(1, 9)(Gen.numChar).map(_.mkString).map(DynamicValue.Numeric)
        case Descriptor.Timestamp =>
          Gen.choose(0L, maxTimestampMicros).map(DynamicValue.Timestamp)
        case Descriptor.Date =>
          Gen.choose(Int.MinValue, Int.MaxValue).map(DynamicValue.Date)
        case Descriptor.Party =>
          Gen.alphaNumStr.map(DynamicValue.Party)
        case Descriptor.ContractId(template) =>
          Gen.alphaNumStr.map(DynamicValue.ContractId)
        case Descriptor.Variable(name) =>
          Gen.const(varMap(name))
        case Descriptor.Constructor.Applied(id, vm, body) =>
          for
            argValues <- collectAll(vm.map(_._2).map(go))
            newVarMap = (vm.map(_._1) zip argValues).toMap
            result <- body match
              case Descriptor.Record(fields) =>
                collectAll(fields.map((_, v) => go(v)(using newVarMap)))
                  .map(values => DynamicValue.Record(values))
              case Descriptor.Variant(cases) =>
                oneOfGens(cases.zipWithIndex.map { case ((k, v), ix) =>
                  go(v)(using newVarMap).map(DynamicValue.Variant(ix, _))
                })
              case Descriptor.Enumeration(cases) =>
                Gen.choose(0, cases.length - 1).map(DynamicValue.Enumeration)
              case Descriptor.Unknown => Gen.fail
          yield result
      )

    // mapping inside Dictionary happens deterministically, so we can traverse over schema by extracting generators,
    // sequencing the results and then traversing dictionary again with values in the same order
    val generators = mutable.Buffer.empty[Gen[DynamicValue]]
    val _ = schema.map(descriptor => go(descriptor)(using Map.empty)).map(f => generators.addOne(f))
    collectAll(generators.toSeq).map(_.iterator).map(iterator => schema.map(_ => iterator.next()))
  end dynamicEntityGen

  private def entityG: Gen[Template[Descriptor]] =
    Gen
      .zip(
        identifierG,
        templatePayloadG,
        templateKeyG,
        isInterfaceG,
        templateImplementsG,
        templateChoicesG,
      )
      .map(Template.apply)
  private def choiceG: Gen[Choice[Descriptor]] =
    Gen.zip(choiceNameG, consumingG, choiceArgG, choiceResultG).map(Choice.apply)

  private def templatePayloadG =
    Gen.sized(size => conWithoutAppG(recordG(using scaled(0, 5, size))))
  private def templateKeyG = option(sizedTypeG(maxDepth = 2))
  private def templateImplementsG = listOfBounded(0, 3)(identifierG)
  private def templateChoicesG = listOfBounded(0, 3)(choiceG)
  private def isInterfaceG = booleanG
  private def choiceArgG = sizedTypeG(maxDepth = 2)
  private def choiceResultG = sizedTypeG(maxDepth = 2)
  private def sizedTypeG(maxDepth: MaxDepth) =
    Gen.sized(size => typeG(using scaled(0, maxDepth, size))(using Seq.empty))
  private def consumingG = booleanG

  private type MaxDepth = Int
  private type Vars = Seq[TypeVarName]
  private def typeG(using maxDepth: MaxDepth)(using vars: Vars): Gen[Descriptor] = Gen.lzy(
    oneOfGens(
      Seq(
        Seq(
          conWithoutAppG(enumG),
          unitG,
          boolG,
          textG,
          int64G,
          numericG,
          timestampG,
          dateG,
          partyG,
          contractIdG,
        ),
        if vars.nonEmpty then Seq(variableG) else Seq.empty,
        Seq(
          conAppG(recordG)(using maxDepth - 1),
          conAppG(variantG)(using maxDepth - 1),
          listG(using maxDepth - 1),
          optionalG(using maxDepth - 1),
          textMapG(using maxDepth - 1),
          genMapG(using maxDepth - 1),
          recursiveRecordG(using maxDepth - 1),
          recursiveVariantG(using maxDepth - 1),
        ).filter(_ => maxDepth > 0),
      ).flatten
    )
  )

  // JsonCodec reads `Some(None)` back as `None` when a type variable stands for an Optional
  private def typeArgG(using MaxDepth)(using Vars): Gen[Descriptor] =
    typeG.retryUntil {
      case _: Descriptor.Optional => false
      case _ => true
    }

  private def conAppG(genBody: Vars ?=> Gen[Descriptor.Adt])(using MaxDepth)(using Vars) =
    Gen.frequency(
      3 -> conWithoutAppG(genBody),
      1 -> conWithAppG(genBody),
    )
  private def conWithAppG(genBody: Vars ?=> Gen[Descriptor.Adt])(using MaxDepth)(using Vars) =
    for
      id <- identifierG
      vars <- listOfBounded(1, 5)(variableNameG).map(_.distinct)
      values <- collectAll(vars.map(_ => typeArgG))
      body <- genBody(using vars)
    yield Descriptor.application(Descriptor.constructor(id, vars, body), values)
  private def conWithoutAppG(genBody: Vars ?=> Gen[Descriptor.Adt]) = for
    id <- identifierG
    body <- genBody(using Seq.empty)
  yield Descriptor.constructor(id, body)

  private def recordG(using MaxDepth)(using Vars) =
    for fields <- listOfBounded(1, 3)(Gen.zip(lowerCaseName, typeG))
    yield Descriptor.record(fields.toMap.toSeq)

  private def recursiveRecordG(using MaxDepth)(using Vars) =
    for
      id <- identifierG
      vars <- listOfBounded(0, 2)(variableNameG).map(_.distinct)
      values <- Gen.listOfN(vars.size, typeArgG)
      conApp = {
        lazy val record: Descriptor.Record =
          if vars.nonEmpty
          then
            Descriptor.record(
              "self" -> Descriptor.optional(
                Descriptor.application(
                  Descriptor.constructor(id, vars, record),
                  vars.map(Descriptor.variable),
                )
              ),
              vars.map(name => s"var$name" -> Descriptor.variable(name))*
            )
          else Descriptor.record("self" -> Descriptor.optional(descriptor))
        lazy val descriptor: Descriptor =
          if vars.nonEmpty
          then Descriptor.application(Descriptor.constructor(id, vars, record), values)
          else Descriptor.constructor(id, record)
        descriptor
      }
    yield conApp

  private def recursiveVariantG(using MaxDepth)(using Vars) =
    for
      id <- identifierG
      vars <- listOfBounded(0, 2)(variableNameG).map(_.distinct)
      values <- Gen.listOfN(vars.size, typeArgG)
      conApp = {
        lazy val variant: Descriptor.Variant =
          if vars.nonEmpty
          then
            Descriptor.variant(
              Seq(
                "Stop" ->
                  Descriptor.unit,
                "Self" ->
                  Descriptor.application(
                    Descriptor.constructor(id, vars, variant),
                    vars.map(Descriptor.variable),
                  ),
              ) ++ vars.map(name =>
                s"SelfWith$name" -> Descriptor.application(
                  Descriptor.constructor(
                    id.withSuffixEntityName(s"SelfWith$name"),
                    vars,
                    Descriptor.record(
                      s"var$name" ->
                        Descriptor.variable(name),
                      "self" ->
                        Descriptor.application(
                          Descriptor.constructor(id, vars, variant),
                          vars.map(Descriptor.variable),
                        ),
                    ),
                  ),
                  vars.map(Descriptor.variable),
                )
              )
            )
          else
            Descriptor.variant(
              "Stop" -> Descriptor.unit,
              "Self" -> Descriptor.constructor(id, variant),
            )
        lazy val descriptor: Descriptor =
          if vars.nonEmpty
          then Descriptor.application(Descriptor.constructor(id, vars, variant), values)
          else Descriptor.constructor(id, variant)
        descriptor
      }
    yield conApp

  private def variantG(using MaxDepth)(using Vars) =
    for cases <- listOfBounded(1, 3)(Gen.zip(upperCaseName, typeG))
    yield Descriptor.variant(cases.toMap.toSeq)

  private def enumG =
    for cases <- listOfBounded(1, 3)(upperCaseName)
    yield Descriptor.enumeration(cases.toSet.toSeq)

  private def optionalG(using MaxDepth)(using Vars) = typeG.map(Descriptor.optional)
  private def listG(using MaxDepth)(using Vars) = typeG.map(Descriptor.list)
  private def textMapG(using MaxDepth)(using Vars) = typeG.map(Descriptor.textMap)
  private def genMapG(using MaxDepth)(using Vars) = Gen.zip(typeG, typeG).map(Descriptor.genMap)

  private def unitG = Gen.const(Descriptor.unit)
  private def boolG = Gen.const(Descriptor.bool)
  private def textG = Gen.const(Descriptor.text)
  private def int64G = Gen.const(Descriptor.int64)
  private def numericG = Gen.choose(1, 10).map(Descriptor.numeric)
  private def timestampG = Gen.const(Descriptor.timestamp)
  private def dateG = Gen.const(Descriptor.date)
  private def partyG = Gen.const(Descriptor.party)
  private def contractIdG = unitG.map(Descriptor.contractId)
  private def variableG(using vars: Seq[TypeVarName]) =
    Gen.oneOf(vars).map(Descriptor.variable)

  private def packageIdG =
    Gen.long.map(_.toHexString).map(PackageId)
  private def packageNameG =
    listOfBounded(2, 10)(Gen.alphaChar).map(_.mkString).map(PackageName)
  private def packageVersionG =
    Gen
      .zip(Gen.choose(0, 100), Gen.choose(0, 100), Gen.choose(0, 100))
      .map((a, b, c) => PackageVersion(s"$a.$b.$c"))
  private def moduleNameG =
    dottedNameG.map(ModuleName)
  private def entityNameG =
    upperCaseName.map(EntityName)
  private def lowerCaseName =
    Gen.zip(Gen.choose('a', 'z'), alphaNumStrBounded(0, 9)).map((l, s) => s"$l$s")
  private def upperCaseName =
    Gen.zip(Gen.choose('A', 'Z'), alphaNumStrBounded(0, 9)).map((l, s) => s"$l$s")
  private def dottedNameG =
    listOfBounded(1, 5)(upperCaseName).map(_.mkString("."))
  private def identifierG: Gen[Identifier] =
    Gen
      .zip(packageIdG, packageNameG, packageVersionG, moduleNameG, entityNameG)
      .map(Identifier.apply)
  private def choiceNameG =
    upperCaseName.map(ChoiceName)
  private def variableNameG =
    lowerCaseName.map(TypeVarName)

  private val maxTimestampMicros = Instant.parse("9999-12-31T23:59:59Z").getEpochSecond * 1000000

  private def listOfBounded[T](min: Int, max: Int)(gen: Gen[T]): Gen[List[T]] =
    Gen.sized(size => Gen.choose(min, scaled(min, max, size))).flatMap(Gen.listOfN(_, gen))

  // Bounds grow with ScalaCheck's size, which starts small and grows during a run. A bug then
  // first shows up on a small schema, which matters because these generators do not shrink.
  // Rounds up, so that a bound reaches its maximum long before the last samples of a run.
  private def scaled(min: Int, max: Int, size: Int): Int =
    min + ((max - min) * size.min(maxSize) + maxSize - 1) / maxSize
  // The largest size with ScalaTest's default size range
  private val maxSize = Gen.Parameters.default.size
  private def alphaNumStrBounded(min: Int, max: Int) =
    listOfBounded(min, max)(Gen.alphaNumChar).map(_.mkString)
  private def collectAll[T](gens: Seq[Gen[T]]): Gen[List[T]] =
    Gen.sequence[List[T], T](gens)
  private def oneOfGens[T](gens: Seq[Gen[T]]): Gen[T] =
    Gen.oneOf(gens).flatMap(identity)
  // Not Gen.option, which returns Some nine times out of ten: each Some makes a value of a
  // recursive record one level deeper.
  private def option[T](gen: Gen[T]): Gen[Option[T]] =
    Gen.oneOf(Gen.const(None), gen.map(Some(_)))
  private def booleanG = Gen.oneOf(true, false)
  // No surrogates, so that every string is valid Unicode
  private def stringG =
    Gen.stringOf(Gen.oneOf(Gen.choose('\u0000', '\uD7FF'), Gen.choose('\uE000', '\uFFFF')))

end SchemaGenerator
