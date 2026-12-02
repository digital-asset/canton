// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.daml.lf.validation

import com.digitalasset.daml.lf.data.Ref
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import ValidationErrorSpec.EUnrenderable

class ValidationErrorSpec extends AnyWordSpec with Matchers {

  private val context = Context.DefValue(Ref.Identifier.assertFromString("pkg:Mod:v"))

  "ValidationError.getMessage" should {

    "report the error kind and context when the message cannot be rendered" in {
      EUnrenderable(context, new StackOverflowError()).getMessage shouldBe
        "validation error in value pkg:Mod:v: EUnrenderable (message could not be rendered: java.lang.StackOverflowError)"
      EUnrenderable(context, new IllegalStateException("boom")).getMessage shouldBe
        "validation error in value pkg:Mod:v: EUnrenderable (message could not be rendered: java.lang.IllegalStateException)"
    }
  }
}

object ValidationErrorSpec {
  private final case class EUnrenderable(context: Context, failure: Throwable)
      extends ValidationError {
    protected def prettyInternal: String = throw failure
  }
}
