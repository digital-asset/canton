// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.transcode.utils.codecspec

import com.digitalasset.transcode.Codec
import com.digitalasset.transcode.conformance.RoundtripId
import com.digitalasset.transcode.conformance.data.All
import com.digitalasset.transcode.schema.*
import com.digitalasset.transcode.utils.propertygenerators.SchemaGenerator
import org.scalactic.Prettifier
import org.scalactic.source.Position
import org.scalatest.TryValues
import org.scalatest.exceptions.TestFailedException
import org.scalatest.freespec.AnyFreeSpec
import org.scalatest.matchers.should.Matchers
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

import scala.language.reflectiveCalls
import scala.util.Try

trait CodecCommonSpec[P] extends AnyFreeSpec, Matchers, TryValues, ScalaCheckPropertyChecks:

  val schemaProcessor: CodecVisitor[P] | SchemaVisitor.WithResult[Dictionary[Codec[P]]]

  /** Tests that `codec0` converts `value` to `dynamicValue` and back. */
  def testCodec[T](
      label: String,
      value: P,
      dynamicValue: DynamicValue,
      codec0: T,
  )(using conv: Conversion[T, Codec[P]], pos: Position): Unit = label in {
    val codec = conv(codec0)
    val decodedValue = codec.toDynamicValue(value)
    val encodedValue = codec.fromDynamicValue(dynamicValue)
    val roundtrip1 = codec.toDynamicValue(codec.fromDynamicValue(dynamicValue))
    val roundtrip2 = codec.fromDynamicValue(codec.toDynamicValue(value))
    assertSameDynamicValue("decoding", decodedValue, expected = dynamicValue)
    assertSameValue("encoding", encodedValue, expected = value)
    assertSameDynamicValue("encoding and decoding", roundtrip1, expected = dynamicValue)
    assertSameValue("decoding and encoding", roundtrip2, expected = value)
  }

  /** The tests that every codec has to pass. */
  def autoTests(): Unit = "auto tests" - {
    "conformance tests" - {
      All.cases.foreach { (name, d, expectedDv) =>
        name in verifyRoundtrip(getCodec(name, d), expectedDv)
      }
    }
    "upgrade forward incompatibility" - {
      All.failing.foreach { (name, msg, d, dv) =>
        name in {
          val codec = getCodec(name, d)
          Try(codec.fromDynamicValue(dv)).failure.exception.getMessage should include(msg)
        }
      }
    }
    "roundtrip property: for each dynamic value encoding and decoding it provides the same dynamic value" in {
      val codecsAndEntities = for {
        schema0 <- SchemaGenerator.generateSchema
        schema = Schema.deserialize(Schema.serialize(schema0))
        codecs = DescriptorSchemaProcessor.process(schema, schemaProcessor).getOrElse(err)
        unit = DescriptorSchemaProcessor
          .process(schema, UnitVisitor)
          .getOrElse(err) // Verify unit finishes
        entities <- SchemaGenerator.dynamicEntityGen(schema)
      } yield (codecs, entities)

      forAll(codecsAndEntities, minSuccessful(1000)) { (codecs, entities) =>
        // Checks every payload, key, choice argument and choice result
        val _ = codecs.zipWith(entities)(verifyRoundtrip)
      }
    }
  }

  private def getCodec(name: String, d: Descriptor) =
    val choice = Choice(ChoiceName(name), true, Descriptor.record(), d)
    val template = Template(RoundtripId, Descriptor.record(), None, false, Seq.empty, Seq(choice))
    val schema = Dictionary(Seq(template))
    val codecs = DescriptorSchemaProcessor.assertProcess(schema, schemaProcessor)
    codecs.choiceResult(RoundtripId, ChoiceName(name))

  private def verifyRoundtrip(codec: Codec[P], dv1: DynamicValue): Unit =
    val value1 = codec.fromDynamicValue(dv1)
    val dv2 = codec.toDynamicValue(value1)
    val value2 = codec.fromDynamicValue(dv2)
    val dv3 = codec.toDynamicValue(value2)
    assertSameDynamicValue("first round trip", dv2, expected = dv1)
    assertSameDynamicValue("second round trip", dv3, expected = dv2)
    assertSameDynamicValue("both round trips", dv3, expected = dv1)
    assertSameValue("encoding after a round trip", value2, expected = value1)

  protected def assertSameDynamicValue(
      step: String,
      actual: DynamicValue,
      expected: DynamicValue,
  )(using pos: Position): Unit =
    if !DynamicValue.equals(actual, expected) then
      val message =
        s"$step: ${Prettifier.default(actual)} did not equal ${Prettifier.default(expected)}"
      // Not `fail`, which reports the line of this helper instead of the caller's
      throw TestFailedException(_ => Some(message), None, pos)

  private def assertSameValue(step: String, actual: P, expected: P)(using Position): Unit =
    val _ = withClue(s"$step:")(actual shouldBe expected)

  given Conversion[schemaProcessor.Type, Codec[P]] = {
    case codec: CodecVisitor.Codec[P] @unchecked =>
      new Codec[P] {
        def fromDynamicValue(dv: DynamicValue): P = codec.fromDynamicValue(dv)(using Map.empty)
        def toDynamicValue(v: P): DynamicValue = codec.toDynamicValue(v)(using Map.empty)
      }
    case codec: Codec[P] @unchecked => codec
  }

  private def err = throw RuntimeException("Can't process schema")
  private def UnitVisitor = new SchemaVisitor.Unit {
    type Result = Unit
    def collect(entities: Seq[Template[Unit]]) = {}
  }
