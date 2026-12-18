// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.transcode.daml_lf

import com.digitalasset.transcode.conformance.RoundtripId
import com.digitalasset.transcode.conformance.data.All
import com.digitalasset.transcode.schema.*

import scala.language.implicitConversions

class SchemaProcessorSpec extends SchemaProcessorSpecDefault:
  "SchemaProcessorSpec" - {
    "Roundtrip" - {
      All.cases
        .map((name, descriptor, _) => (name, descriptor))
        .distinct
        .foreach((name, descriptor) =>
          name in {
            val arg = getSchema.choiceArgument(RoundtripId, ChoiceName(name))
            val Descriptor.Record.Ctor(_, _, List((_, payloadDescriptor))) = arg: @unchecked
            val resultDescriptor = getSchema.choiceResult(RoundtripId, ChoiceName(name))
            assertSameDescriptor(
              "choice argument vs. choice result",
              payloadDescriptor,
              expected = resultDescriptor,
            )
            assertSameDescriptor(
              "conformance data vs. choice argument",
              descriptor,
              expected = payloadDescriptor,
            )
            assertSameDescriptor(
              "conformance data vs. choice result",
              descriptor,
              expected = resultDescriptor,
            )
          }
        )
    }
    "pickling round trip" in {
      val pickledSchema = Schema.serialize(getSchema)
      val unpickledSchema = Schema.deserialize(pickledSchema)
      unpickledSchema shouldBe getSchema
    }
    "Other" - {
      testSchema(
        "Other.InterfacesImpl",
        template(
          "Other.InterfacesImpl:InterfaceTypes",
          "cid1" -> Descriptor.contractId(
            Descriptor.constructor(
              "Other.Interfaces:MyInterface",
              Descriptor.record("name" -> Descriptor.text),
            )
          ),
          "cid2" -> Descriptor.contractId(
            Descriptor.constructor(
              "Other.Foo:AnyContract",
              Descriptor.record(),
            )
          ),
        ),
      )
      testSchema(
        "Other.ChoiceAsDatatype",
        template(
          "Other.ChoiceAsDatatype:TheTemplate",
          "party" -> Descriptor.party,
          "choice" ->
            Descriptor.constructor(
              "Other.ChoiceAsDatatype:TheChoice",
              Descriptor.record(),
            ),
        ),
      )
    }
  }
