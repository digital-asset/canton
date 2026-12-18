// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.transcode.daml_lf

import com.digitalasset.daml.lf.archive.DarSchemaDecoder
import com.digitalasset.transcode.DamlExamples
import com.digitalasset.transcode.schema.*
import org.scalactic.source.Position
import org.scalatest.exceptions.TestFailedException
import org.scalatest.freespec.AnyFreeSpec
import org.scalatest.matchers.should.Matchers

import scala.collection.mutable
import scala.language.implicitConversions

trait SchemaProcessorSpecDefault extends AnyFreeSpec, Matchers:
  // DarSchemaDecoder skips decoding non-serializable types (e.g. Void)
  // This is useful to test unknown types
  private val packages =
    DarSchemaDecoder.assertReadArchiveFromFile(DamlExamples.darPath.toFile).all.toMap
  private val dictionary =
    LfSchemaProcessor
      .process(packages, IdentifierFilter.AcceptAll)(DescriptorVisitor)
      .fold(m => throw Exception(m), identity)
      .matchByPackageName
  DescriptorSchemaProcessor // make sure it finishes
    .process(
      dictionary,
      new SchemaVisitor.Unit {
        type Result = Seq[Template[Unit]]
        def collect(entities: Seq[Template[Unit]]) = entities
      },
    )
    .fold(m => throw Exception(m), identity)
  private val dictionaryDerivative =
    DescriptorSchemaProcessor
      .process(dictionary, DescriptorVisitor)
      .fold(m => throw Exception(m), identity)
  private val picklerRoundtrip =
    Schema.deserialize(Schema.serialize(dictionary))

  def getSchema = dictionary

  def testSchema(
      moduleName: String,
      expectedTemplateDescriptors: Descriptor*
  )(using Position): Unit =
    moduleName in {
      expectedTemplateDescriptors.foreach { expected =>
        val Descriptor.Constructor(id, typeParams, body) = expected: @unchecked
        assertSameDescriptor(s"$id from the DAR", dictionary.template(id), expected)
        assertSameDescriptor(
          s"$id after DescriptorSchemaProcessor",
          dictionaryDerivative.template(id),
          expected,
        )
        assertSameDescriptor(s"$id after pickling", picklerRoundtrip.template(id), expected)
      }
    }

  /** Compares identifiers by module and entity name only, because the expected descriptors do not
    * have the real package id. The order of record fields and variant cases is ignored.
    */
  protected def assertSameDescriptor(
      what: String,
      actual: Descriptor,
      expected: Descriptor,
  )(using pos: Position): Unit =
    val differences = descriptorDiff(expected, actual)
    if differences.nonEmpty then
      val message =
        differences.mkString(s"$what: descriptors differ (-expected +obtained):\n", "\n", "")
      // Not `fail`, which reports the line of this helper instead of the caller's
      throw TestFailedException(_ => Some(message), None, pos)

  /** Lists the differences between the two descriptors, each with its path. */
  private def descriptorDiff(expected: Descriptor, actual: Descriptor): Seq[String] =
    def different(path: String, x: Any, y: Any) = Seq(s"$path: -$x +$y")
    def added(path: String, y: Any) = Seq(s"$path: +$y")
    def removed(path: String, x: Any) = Seq(s"$path: -$x")
    def compare(path: String, x: Any, y: Any) = if x == y then Seq.empty else different(path, x, y)

    def named[K](path: String, xs: Seq[(K, Descriptor)], ys: Seq[(K, Descriptor)])(using
        mutable.Set[Descriptor]
    ) =
      val leftMap = xs.toMap
      val rightMap = ys.toMap
      (leftMap.keySet ++ rightMap.keySet).toSeq.flatMap { k =>
        (leftMap.get(k), rightMap.get(k)) match
          case (Some(l), Some(r)) => go(s"$path.$k", l, r)
          case (None, Some(r)) => added(s"$path.$k", r)
          case (Some(l), None) => removed(s"$path.$k", l)
          case (None, None) => Seq.empty
      }

    def go(path: String, x: Descriptor, y: Descriptor)(using
        seen: mutable.Set[Descriptor]
    ): Seq[String] =
      (x, y) match
        case (left, right) if left == right =>
          Seq.empty
        case (left: Descriptor.Constructor, right: Descriptor.Constructor)
            if seen.contains(left) || seen.contains(right) =>
          Seq.empty
        case (left: Descriptor.Constructor, right: Descriptor.Constructor) =>
          seen.add(left)
          seen.add(right)
          val Descriptor.Constructor(leftId, leftTypeParams, leftBody) = left
          val Descriptor.Constructor(rightId, rightTypeParams, rightBody) = right
          val ctorPath = s"$path/Constructor(${leftId.moduleName}:${leftId.entityName})"
          compare(s"$ctorPath.id.moduleName", leftId.moduleName, rightId.moduleName) ++
            compare(s"$ctorPath.id.entityName", leftId.entityName, rightId.entityName) ++
            compare(s"$ctorPath.typeParams", leftTypeParams, rightTypeParams) ++
            go(s"$ctorPath.body", leftBody, rightBody)
        case (left: Descriptor.Application, right: Descriptor.Application) =>
          go(s"$path/Application.ctor", left.ctor, right.ctor) ++
            left.args
              .map(Option.apply)
              .zipAll(right.args.map(Option.apply), None, None)
              .zipWithIndex
              .flatMap {
                case ((Some(l), Some(r)), ix) => go(s"$path/Application.args($ix)", l, r)
                case ((None, Some(r)), ix) => added(s"$path/Application.args($ix)", r)
                case ((Some(l), None), ix) => removed(s"$path/Application.args($ix)", l)
                case ((None, None), _) => Seq.empty
              }
        case (left: Descriptor.Record, right: Descriptor.Record) =>
          named(s"$path/Record", left.fields, right.fields)
        case (left: Descriptor.Variant, right: Descriptor.Variant) =>
          named(s"$path/Variant", left.cases, right.cases)
        case (left: Descriptor.Enumeration, right: Descriptor.Enumeration) =>
          compare(s"$path/Enumeration", left.cases, right.cases)
        case (left: Descriptor.List, right: Descriptor.List) =>
          go(s"$path/List", left.value, right.value)
        case (left: Descriptor.Optional, right: Descriptor.Optional) =>
          go(s"$path/Optional", left.value, right.value)
        case (left: Descriptor.TextMap, right: Descriptor.TextMap) =>
          go(s"$path/TextMap", left.value, right.value)
        case (left: Descriptor.GenMap, right: Descriptor.GenMap) =>
          go(s"$path/GenMap.key", left.key, right.key) ++
            go(s"$path/GenMap.value", left.value, right.value)
        case (left: Descriptor.ContractId, right: Descriptor.ContractId) =>
          go(s"$path/ContractId", left.value, right.value)
        case (left, right) =>
          different(path, left, right)

    go("", expected, actual)(using mutable.Set.empty)

  given Conversion[String, Identifier] = name =>
    Identifier(
      PackageId(""),
      PackageName("examples"),
      PackageVersion("1.0.0"),
      ModuleName(name.split(":").head),
      EntityName(name.split(":").last),
    )

  protected def template(id: String, fields: (String, Descriptor)*) =
    Descriptor.constructor(
      id,
      Descriptor.record(fields :+ ("party" -> Descriptor.party)),
    )
