// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.config

import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.config.DeprecatedConfigUtils.*
import com.digitalasset.canton.logging.{LogEntry, SuppressionRule}
import com.typesafe.config.{ConfigFactory, ConfigValueFactory}
import org.scalatest.wordspec.AnyWordSpec
import org.slf4j.event.Level.INFO
import pureconfig.ConfigReader
import pureconfig.error.ConvertFailure
import pureconfig.generic.semiauto.*

class DeprecatedConfigUtilsTest extends AnyWordSpec with BaseTest {
  case class TestConfig(s: Option[String], i: Option[Int], nested: NestedTestConfig)

  case class NestedTestConfig(newS: String = "bye", newI: Int = 31, newJ: Int = 34)

  private implicit val deprecations: DeprecatedFieldsFor[TestConfig] =
    new DeprecatedFieldsFor[TestConfig] {
      override val movedFields: List[MovedConfigPath] = List(
        MovedConfigPath("i", since = "1.2.3", to = Seq("nested.new-i", "nested.new-j")),
        MovedConfigPath("s", since = "1.2.3", to = Seq("nested.new-s")),
      )
    }

  implicit val nestedTestConfigReader: ConfigReader[NestedTestConfig] =
    deriveReader[NestedTestConfig]
  implicit val testConfigReader: ConfigReader[TestConfig] =
    deriveReader[TestConfig].applyDeprecations

  private val expectedLogs = LogEntry.assertLogSeq(
    Seq(
      (
        _.message shouldBe "Config field at s is deprecated since 1.2.3. Please use the following path(s) instead: nested.new-s.",
        "deprecated field not logged",
      ),
      (
        _.message shouldBe "Config field at i is deprecated since 1.2.3. Please use the following path(s) instead: nested.new-i, nested.new-j.",
        "deprecated field not logged",
      ),
    ),
    Seq.empty,
  ) _

  "DeprecatedConfigUtils" should {
    "use deprecated values as fallback" in {
      val config = ConfigFactory.parseString("""
          |{
          |  s = "hello"
          |  i = 5
          |}
          |""".stripMargin)

      loggerFactory.assertLogsSeq(SuppressionRule.Level(INFO))(
        {
          val testConfig = pureconfig.ConfigSource
            .fromConfig(config)
            .loadOrThrow[TestConfig]

          testConfig.s shouldBe None
          testConfig.i shouldBe None
          testConfig.nested.newS shouldBe "hello" // Uses "hello", despite newS having a default value, because newS was not set
          testConfig.nested.newI shouldBe 5 // Uses 5 as default value for newI because it was not set
          testConfig.nested.newJ shouldBe 5 // Uses 5 as default value for newI2 because it was not set
        },
        expectedLogs,
      )
    }

    "not overwrite new values" in {
      val config = ConfigFactory.parseString("""
          |{
          |  s = "hello"
          |  i = 5
          |  nested {
          |    new-i = 10
          |    new-j = 11
          |    new-s = "bonjour"
          |  }
          |}
          |""".stripMargin)

      loggerFactory.assertLogsSeq(SuppressionRule.Level(INFO))(
        {
          val testConfig = pureconfig.ConfigSource
            .fromConfig(config)
            .loadOrThrow[TestConfig]

          testConfig.s shouldBe None
          testConfig.i shouldBe None
          testConfig.nested.newS shouldBe "bonjour" // Uses "bonjour" because newS was set
          testConfig.nested.newI shouldBe 10 // Uses 10 because newI was set
          testConfig.nested.newJ shouldBe 11 // Uses 11 because newI was set
        },
        expectedLogs,
      )
    }

    "use new default values if nothing is set" in {
      val config = ConfigFactory.parseString("""
          |{
          | nested {}
          |}
          |""".stripMargin)

      val testConfig = pureconfig.ConfigSource
        .fromConfig(config)
        .loadOrThrow[TestConfig]

      testConfig.s shouldBe empty
      testConfig.i shouldBe empty
      testConfig.nested.newS shouldBe "bye" // Uses "bye" because nothing is set and it's the default value
      testConfig.nested.newI shouldBe 31 // Uses 31 because nothing is set and it's the default value
      testConfig.nested.newJ shouldBe 34 // Uses 34 because nothing is set and it's the default value
    }
  }

  // Target config: `None` means retention is disabled; `Some(hours)` enables it.
  case class RetentionConfig(retentionHours: Option[Int])

  private implicit val retentionDeprecations: DeprecatedFieldsFor[RetentionConfig] =
    new DeprecatedFieldsFor[RetentionConfig] {
      override val migrations: List[ConfigMigration] = List(
        // Migration 1 (1.0.0): converts `keep-days` into `enabled` + `keep-hours` (days * 24).
        ConfigMigration(
          since = "1.0.0",
          description = "Convert 'keep-days' into 'enabled' and 'keep-hours'",
          migrate = cfg =>
            if (cfg.hasPath("keep-days")) {
              val days = cfg.getInt("keep-days")
              if (days < 0)
                Left(ConfigMigration.Error("'keep-days' must be non-negative"))
              else if (days == 0)
                Right(
                  Some(
                    cfg
                      .withValue("enabled", ConfigValueFactory.fromAnyRef(false))
                      .withoutPath("keep-days")
                  )
                )
              else
                Right(
                  Some(
                    cfg
                      .withValue("enabled", ConfigValueFactory.fromAnyRef(true))
                      .withValue("keep-hours", ConfigValueFactory.fromAnyRef(days * 24))
                      .withoutPath("keep-days")
                  )
                )
            } else Right(None),
        ),
        // Migration 2 (2.0.0): consolidates `enabled` + `keep-hours` into optional `retention-hours`,
        // failing closed on contradictory field combinations.
        ConfigMigration(
          since = "2.0.0",
          description = "Consolidate 'enabled' and 'keep-hours' into 'retention-hours'",
          migrate = cfg =>
            if (cfg.hasPath("enabled")) {
              val enabled = cfg.getBoolean("enabled")
              val hasHours = cfg.hasPath("keep-hours")
              (enabled, hasHours) match {
                case (true, true) =>
                  Right(
                    Some(
                      cfg
                        .withValue("retention-hours", cfg.getValue("keep-hours"))
                        .withoutPath("enabled")
                        .withoutPath("keep-hours")
                    )
                  )
                case (false, false) =>
                  Right(Some(cfg.withoutPath("enabled")))
                case (false, true) =>
                  Left(
                    ConfigMigration.Error(
                      "Contradictory config: cannot set 'keep-hours' when 'enabled = false'"
                    )
                  )
                case (true, false) =>
                  Left(
                    ConfigMigration.Error(
                      "Incomplete config: 'keep-hours' is required when 'enabled = true'"
                    )
                  )
              }
            } else Right(None),
        ),
      )
    }

  private implicit val retentionConfigReader: ConfigReader[RetentionConfig] =
    deriveReader[RetentionConfig].applyDeprecations

  "ConfigMigration" should {
    "convert Typesafe ConfigException on malformed legacy fields into a PureConfig failure" in {
      // `keep-days` is a string instead of an int, causing `cfg.getInt("keep-days")` to throw ConfigException.WrongType
      val config = ConfigFactory.parseString("""{ keep-days = "not-a-number" }""")

      val result = pureconfig.ConfigSource
        .fromConfig(config)
        .load[RetentionConfig]

      result.left.value.head match {
        case cf: ConvertFailure => cf.reason shouldBe a[ConfigMigration.Error]
        case other => fail(s"Expected ConvertFailure, got $other")
      }
    }

    "merge migrations in order via DeprecatedFieldsFor.combine" in {
      trait BaseRetention
      case class CombinedRetentionConfig(retentionHours: Option[Int]) extends BaseRetention

      val baseRule = new DeprecatedFieldsFor[BaseRetention] {
        override val migrations: List[ConfigMigration] =
          List(retentionDeprecations.migrations.head)
      }
      val subRule = new DeprecatedFieldsFor[CombinedRetentionConfig] {
        override val migrations: List[ConfigMigration] =
          List(retentionDeprecations.migrations(1))
      }

      implicit val combined: DeprecatedFieldsFor[CombinedRetentionConfig] =
        DeprecatedFieldsFor.combine(baseRule, subRule)
      implicit val reader: ConfigReader[CombinedRetentionConfig] =
        deriveReader[CombinedRetentionConfig].applyDeprecations

      val config = ConfigFactory.parseString("""{ keep-days = 3 }""")

      loggerFactory.assertLogsSeq(SuppressionRule.Level(INFO))(
        {
          val result = pureconfig.ConfigSource
            .fromConfig(config)
            .loadOrThrow[CombinedRetentionConfig]

          result.retentionHours shouldBe Some(72)
        },
        _ should have size 2,
      )
    }

    "apply multi-field migration and log at INFO when legacy config is used" in {
      val config = ConfigFactory.parseString(
        """{
          |  enabled = true
          |  keep-hours = 48
          |}""".stripMargin
      )

      loggerFactory.assertLogsSeq(SuppressionRule.Level(INFO))(
        {
          val result = pureconfig.ConfigSource
            .fromConfig(config)
            .loadOrThrow[RetentionConfig]

          result.retentionHours shouldBe Some(48)
        },
        LogEntry.assertLogSeq(
          Seq(
            (
              _.message shouldBe "Config migration applied (deprecated since 2.0.0): Consolidate 'enabled' and 'keep-hours' into 'retention-hours'",
              "migration not logged",
            )
          ),
          Seq.empty,
        ),
      )
    }

    "do nothing and log nothing when config is already in the new format" in {
      val config = ConfigFactory.parseString("""{ retention-hours = 24 }""")

      loggerFactory.assertLogsSeq(SuppressionRule.Level(INFO))(
        {
          val result = pureconfig.ConfigSource
            .fromConfig(config)
            .loadOrThrow[RetentionConfig]

          result.retentionHours shouldBe Some(24)
        },
        LogEntry.assertLogSeq(Seq.empty, Seq.empty),
      )
    }

    "fail closed with ConfigMigration.Error on contradictory legacy fields" in {
      val config = ConfigFactory.parseString(
        """{
          |  enabled = false
          |  keep-hours = 48
          |}""".stripMargin
      )

      loggerFactory.assertLogsSeq(SuppressionRule.Level(INFO))(
        {
          val result = pureconfig.ConfigSource
            .fromConfig(config)
            .load[RetentionConfig]

          result.left.value.head match {
            case cf: ConvertFailure =>
              cf.reason shouldBe ConfigMigration.Error(
                "Contradictory config: cannot set 'keep-hours' when 'enabled = false'"
              )
            case other => fail(s"Expected ConvertFailure, got $other")
          }
        },
        LogEntry.assertLogSeq(Seq.empty, Seq.empty),
      )
    }

    "execute chained migrations in declaration order" in {
      // `keep-days = 2` only becomes `retention-hours = 48` if Migration 1 (1.0.0) runs BEFORE Migration 2 (2.0.0).
      val config = ConfigFactory.parseString("""{ keep-days = 2 }""")

      loggerFactory.assertLogsSeq(SuppressionRule.Level(INFO))(
        {
          val result = pureconfig.ConfigSource
            .fromConfig(config)
            .loadOrThrow[RetentionConfig]

          result.retentionHours shouldBe Some(48)
        },
        LogEntry.assertLogSeq(
          Seq(
            (
              _.message shouldBe "Config migration applied (deprecated since 1.0.0): Convert 'keep-days' into 'enabled' and 'keep-hours'",
              "first migration not logged",
            ),
            (
              _.message shouldBe "Config migration applied (deprecated since 2.0.0): Consolidate 'enabled' and 'keep-hours' into 'retention-hours'",
              "second migration not logged",
            ),
          ),
          Seq.empty,
        ),
      )
    }
  }
}
