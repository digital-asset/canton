// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.daml.lf

import com.digitalasset.daml.lf.LayeringTest.{Layer, Scope}

class DamlLfCoreLayeringTest
    extends LayeringTest(
      "com.digitalasset.daml",
      Seq(
        // Root-level classes belong to the layer that uses them.
        Layer(
          "data",
          Seq("com.digitalasset.daml.lf.data"),
          Seq(
            "com.digitalasset.daml.lf.InternalError",
            "com.digitalasset.daml.lf.VersionRange",
            "com.digitalasset.daml.SafeProto",
          ),
        ),
        Layer("language", Seq("com.digitalasset.daml.lf.language"), dependsOn = Seq("data")),
        Layer(
          "archive",
          Seq("com.digitalasset.daml.lf.archive"),
          dependsOn = Seq("language"),
          scope = Scope.Main,
          excludes = Seq(
            "com.digitalasset.daml.lf.archive.testing",
            "com.digitalasset.daml.lf.archive.DarWriter",
            "com.digitalasset.daml.lf.archive.DarManifestWriter",
          ),
        ),
        Layer(
          "stable-packages",
          Seq("com.digitalasset.daml.lf.stablepackages"),
          dependsOn = Seq("archive"),
        ),
        Layer(
          "validation",
          Seq("com.digitalasset.daml.lf.validation"),
          dependsOn = Seq("stable-packages"),
          scope = Scope.Main,
        ),
        Layer(
          "transaction",
          Seq(
            "com.digitalasset.daml.lf.transaction",
            "com.digitalasset.daml.lf.value",
            "com.digitalasset.daml.lf.crypto",
            "com.digitalasset.daml.lf.command",
            "com.digitalasset.daml.lf.interpretation",
            "com.digitalasset.daml.lf.ledger",
          ),
          dependsOn = Seq("language"),
          scope = Scope.Main,
          excludes = Seq(
            "com.digitalasset.daml.lf.transaction.test",
            "com.digitalasset.daml.lf.value.test",
          ),
        ),
        Layer(
          "test-lib",
          Seq("com.digitalasset.daml.lf.transaction.test", "com.digitalasset.daml.lf.value.test"),
          dependsOn = Seq("transaction", "parser"),
        ),
        Layer(
          "parser",
          Seq("com.digitalasset.daml.lf.testing.parser"),
          dependsOn = Seq("stable-packages"),
        ),
        Layer(
          "archive-encoder",
          Seq.empty,
          Seq(
            "com.digitalasset.daml.lf.archive.DarWriter",
            "com.digitalasset.daml.lf.archive.DarManifestWriter",
          ),
          dependsOn = Seq("archive"),
        ),
        Layer(
          "validation-tests",
          Seq("com.digitalasset.daml.lf.validation"),
          dependsOn = Seq("validation", "parser"),
          scope = Scope.Test,
        ),
        Layer(
          "encoder",
          Seq("com.digitalasset.daml.lf.archive.testing"),
          dependsOn = Seq("validation", "parser", "archive-encoder"),
        ),
      ),
    )
