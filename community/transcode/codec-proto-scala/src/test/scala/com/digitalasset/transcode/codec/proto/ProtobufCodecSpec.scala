// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.transcode.codec.proto

import com.daml.ledger.api.v2.value as proto
import com.digitalasset.transcode.schema.*

import Value.Sum

class ProtobufCodecSpec extends ProtobufCodecSpecDefault:
  override def textMapSuite(): Unit =
    "textMap" - {
      testCodec(
        "empty",
        Value(Sum.TextMap(proto.TextMap())),
        DynamicValue.TextMap(Seq.empty),
        schemaProcessor.textMap(schemaProcessor.unit),
      )
      testCodec(
        "non-empty",
        Value(
          Sum.TextMap(
            proto.TextMap(
              Seq(
                proto.TextMap.Entry("entry1", Some(Value(Sum.Text("some text1")))),
                proto.TextMap.Entry("entry2", Some(Value(Sum.Text("some text2")))),
              )
            )
          )
        ),
        DynamicValue.TextMap(
          Seq(
            "entry1" -> DynamicValue.Text("some text1"),
            "entry2" -> DynamicValue.Text("some text2"),
          )
        ),
        schemaProcessor.textMap(schemaProcessor.text),
      )
    }
