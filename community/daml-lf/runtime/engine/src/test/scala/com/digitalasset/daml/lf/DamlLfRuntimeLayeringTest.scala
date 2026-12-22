// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.daml.lf

import com.digitalasset.daml.lf.LayeringTest.{Layer, Scope}

class DamlLfRuntimeLayeringTest
    extends LayeringTest(
      "com.digitalasset.daml",
      Seq(
        // The interpreter owns a few classes inside the packages of core.
        Layer(
          "core",
          Seq(
            "com.digitalasset.daml.lf.data",
            "com.digitalasset.daml.lf.language",
            "com.digitalasset.daml.lf.archive",
            "com.digitalasset.daml.lf.stablepackages",
            "com.digitalasset.daml.lf.validation",
            "com.digitalasset.daml.lf.transaction",
            "com.digitalasset.daml.lf.value",
            "com.digitalasset.daml.lf.crypto",
            "com.digitalasset.daml.lf.command",
            "com.digitalasset.daml.lf.interpretation",
            "com.digitalasset.daml.lf.ledger",
          ),
          Seq(
            "com.digitalasset.daml.lf.InternalError",
            "com.digitalasset.daml.lf.VersionRange",
            "com.digitalasset.daml.SafeProto",
          ),
          scope = Scope.Main,
          excludes = Seq(
            "com.digitalasset.daml.lf.transaction.validator",
            "com.digitalasset.daml.lf.transaction.metrics",
            "com.digitalasset.daml.lf.crypto.SValueHash",
            "com.digitalasset.daml.lf.ledger.BlindingTransaction",
            "com.digitalasset.daml.lf.interpretation.LimitConfig",
            "com.digitalasset.daml.lf.interpretation.Limits",
          ),
        ),
        Layer(
          "interpreter",
          Seq(
            "com.digitalasset.daml.lf.speedy",
            "com.digitalasset.daml.lf.script",
            "com.digitalasset.daml.lf.transaction.validator",
            "com.digitalasset.daml.lf.transaction.metrics",
          ),
          Seq(
            "com.digitalasset.daml.lf.CompiledPackages",
            "com.digitalasset.daml.lf.package",
            "com.digitalasset.daml.lf.crypto.SValueHash",
            "com.digitalasset.daml.lf.ledger.BlindingTransaction",
            "com.digitalasset.daml.lf.interpretation.LimitConfig",
            "com.digitalasset.daml.lf.interpretation.Limits",
          ),
          dependsOn = Seq("core"),
          scope = Scope.Main,
          // The benchmarks use the engine.
          excludes = Seq(
            "com.digitalasset.daml.lf.speedy.Bench",
            "com.digitalasset.daml.lf.speedy.SpeedyCompilationBench",
            "com.digitalasset.daml.lf.speedy.StructProjBench",
            "com.digitalasset.daml.lf.speedy.jmh_generated",
          ),
        ),
        Layer(
          "engine",
          Seq("com.digitalasset.daml.lf.engine"),
          dependsOn = Seq("interpreter"),
          scope = Scope.Main,
        ),
      ),
    )
