// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration

import com.digitalasset.canton.integration.RequiresPostgresTest.*
import com.digitalasset.canton.integration.plugins.UsePostgres
import com.digitalasset.canton.{BaseTest, RequiresPostgres, RequiresPostgresSuite}
import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.{Filter, Tag}

final class RequiresPostgresTest extends AnyWordSpec with BaseTest {

  private val onlyRequiresPostgres = Filter(tagsToInclude = Some(Set(RequiresPostgres.name)))

  "An integration test" should {
    "tag all its test cases with RequiresPostgres if it registers UsePostgres" in {
      integrationTest(withPostgres = true).expectedTestCount(onlyRequiresPostgres) shouldBe 2
    }

    "not tag its test cases with RequiresPostgres if it does not register UsePostgres" in {
      integrationTest(withPostgres = false).expectedTestCount(onlyRequiresPostgres) shouldBe 0
    }

    "keep the other tags of its test cases" in {
      integrationTest(withPostgres = true).tags.get("second").value should contain(OtherTag.name)
    }
  }

  "A suite mixing in RequiresPostgresSuite" should {
    "tag all its test cases with RequiresPostgres" in {
      suiteRequiringPostgres.expectedTestCount(onlyRequiresPostgres) shouldBe 1
    }
  }
}

object RequiresPostgresTest {

  private object OtherTag extends Tag("OtherTag")

  private def integrationTest(withPostgres: Boolean): CommunityIntegrationTest =
    new CommunityIntegrationTest with SharedEnvironment {
      override def environmentDefinition: EnvironmentDefinition = EnvironmentDefinition.P1_S1M1

      if (withPostgres) registerPlugin(new UsePostgres(loggerFactory))

      "first" in { _ => succeed }
      "second" taggedAs OtherTag in { _ => succeed }
    }

  private def suiteRequiringPostgres: AnyWordSpec =
    new AnyWordSpec with RequiresPostgresSuite {
      "first" in succeed
    }
}
