// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton

import org.scalatest.{Suite, SuiteMixin, Tag}

/** Tag used to mark test cases that run against a Postgres database.
  *
  * The Postgres conformance tests run every test case with this tag against each supported Postgres
  * version.
  */
object RequiresPostgres extends Tag("RequiresPostgres") {

  /** Adds this tag to each of the `testNames`, keeping their existing tags. */
  def addTo(testNames: Set[String], tags: Map[String, Set[String]]): Map[String, Set[String]] =
    testNames.map(testName => testName -> (tags.getOrElse(testName, Set.empty) + name)).toMap
}

/** Tags all test cases of the suite with [[RequiresPostgres]].
  *
  * Mix it into test suites that set up a Postgres database themselves.
  */
trait RequiresPostgresSuite extends SuiteMixin { this: Suite =>

  abstract override def tags: Map[String, Set[String]] =
    RequiresPostgres.addTo(testNames, super.tags)
}
