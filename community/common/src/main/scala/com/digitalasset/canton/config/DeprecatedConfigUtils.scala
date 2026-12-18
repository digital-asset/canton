// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.config

import cats.Eq
import cats.syntax.eq.*
import com.digitalasset.canton.logging.ErrorLoggingContext
import com.typesafe.config.{
  Config,
  ConfigException,
  ConfigFactory,
  ConfigObject,
  ConfigUtil,
  ConfigValue,
}
import pureconfig.error.FailureReason
import pureconfig.{ConfigCursor, ConfigReader, PathSegment}

import scala.jdk.CollectionConverters.*

object DeprecatedConfigUtils {

  /** Conditional migration across one or more fields in a config object.
    *
    * Prefer [[MovedConfigPath]] or [[DeprecatedConfigPath]] for simple single-field renames or
    * removals. Use [[ConfigMigration]] when a migration needs to inspect multiple fields together,
    * apply conditional transformations, or fail closed on invalid legacy configurations.
    *
    * @param since
    *   canton version when the migration/deprecation was introduced
    * @param description
    *   human-readable summary logged at INFO level when the migration rewrites a config
    * @param migrate
    *   function transforming the raw config object:
    *   - `Right(None)` leaves the config untouched (no log emitted)
    *   - `Right(Some(newConfig))` replaces the config with `newConfig` and logs `description` at
    *     INFO
    *   - `Left(error)` aborts config loading with a PureConfig failure (fail-closed)
    */
  final case class ConfigMigration(
      since: String,
      description: String,
      migrate: Config => Either[ConfigMigration.Error, Option[Config]],
  )

  object ConfigMigration {
    final case class Error(description: String) extends FailureReason
  }

  final case class MovedConfigPath(from: String, since: String, to: Seq[String])

  /** Deprecate a config path. A message will be logged at INFO level if the config path is used
    *
    * @param path
    *   config path to deprecated
    * @param since
    *   canton version when the deprecation was introduced
    * @param valueFilter
    *   optional filter on the value. Only config fields on 'path' with that value will be
    *   deprecated
    */
  final case class DeprecatedConfigPath(
      path: String,
      since: String,
      valueFilter: Option[DeprecatedConfigPath.ValueFilter[?]],
  ) {
    def isDeprecatedValue(configValue: ConfigValue): Boolean =
      valueFilter.forall(_.matches(configValue))
  }

  object DeprecatedConfigPath {

    final case class ValueFilter[A: Eq](value: A, reader: ConfigReader[A]) {
      def matches(configValue: ConfigValue): Boolean =
        reader.from(configValue).exists(_ === value)
    }

    def apply(path: String, since: String): DeprecatedConfigPath =
      new DeprecatedConfigPath(path, since, None)

    def apply[T: Eq](path: String, since: String, value: T)(implicit
        reader: ConfigReader[T]
    ): DeprecatedConfigPath =
      new DeprecatedConfigPath(path, since, Some(ValueFilter(value, reader)))
  }

  object DeprecatedFieldsFor {
    def combine[T](instances: DeprecatedFieldsFor[? >: T]*): DeprecatedFieldsFor[T] =
      new DeprecatedFieldsFor[T] {
        override def movedFields: List[MovedConfigPath] = instances.flatMap(_.movedFields).toList
        override def deprecatePath: List[DeprecatedConfigPath] =
          instances.flatMap(_.deprecatePath).toList
        override def migrations: List[ConfigMigration] =
          instances.flatMap(_.migrations).toList
      }
  }

  /** Simple typeclass to provide deprecated fields for a config class
    * @tparam T
    *   type of the config being targeted
    */
  trait DeprecatedFieldsFor[-T] {
    def movedFields: List[MovedConfigPath] = List.empty
    def deprecatePath: List[DeprecatedConfigPath] = List.empty
    def migrations: List[ConfigMigration] = List.empty
  }

  implicit class EnhancedConfigReader[T](val configReader: ConfigReader[T]) extends AnyVal {

    /** Runs a conditional [[ConfigMigration]] on the raw config object before PureConfig parses it
      * into `T`.
      */
    def migrateConfig(migration: ConfigMigration)(implicit
        elc: ErrorLoggingContext
    ): ConfigReader[T] =
      ConfigReader.fromCursor[T] { cursor =>
        cursor.valueOpt match {
          case Some(obj: ConfigObject) =>
            val migrationResult =
              try {
                migration.migrate(obj.toConfig)
              } catch {
                case e: ConfigException => Left(ConfigMigration.Error(e.getMessage))
              }

            migrationResult match {
              // invalid legacy config, rejected by migration.migrate
              case Left(err) =>
                cursor.failed(err)
              // nothing to migrate, config already valid
              case Right(None) =>
                configReader.from(cursor)
              // valid legacy config rewritten by migration.migrate
              case Right(Some(migrated)) =>
                elc.info(
                  s"Config migration applied (deprecated since ${migration.since}): ${migration.description}"
                )
                configReader.from(
                  ConfigCursor(migrated.root().withOrigin(obj.origin()), cursor.pathElems)
                )
            }
          // cursor is not a { ... } block -> hand untouched cursor to inner reader
          case _ => configReader.from(cursor)
        }
      }

    /** Moves the value at 'from' to 'to' if 'to' is not already set, and removes 'from' from the
      * config.
      * @param from
      *   path to the deprecated field. e.g: "path.to.deprecated.field"
      * @param to
      *   string path to the new field. e.g: "path.to.new.field"
      * @return
      *   config reader with fallback values from the deprecated fields
      */
    def moveDeprecatedField(from: String, since: String, to: Seq[String])(implicit
        elc: ErrorLoggingContext
    ): ConfigReader[T] = {
      val fromPathSegment =
        ConfigUtil.splitPath(from).asScala.toList.map(PathSegment.stringToPathSegment)
      configReader
        // Modify the config before attempting to parse it to the final scala type
        .contramapCursor { cursor =>
          val result = for {
            // Get current config value
            cursorConfigValue <- cursor.asConfigValue
            // Get the config value at "from" (deprecated path we want to move)
            cursorAtFrom <- cursor.fluent.at(fromPathSegment*).cursor
            fromValueOpt = cursorAtFrom.valueOpt
            adjustedConfig = fromValueOpt
              .map { deprecated =>
                // Log a message if it turns out there's a value defined at the deprecated path
                elc.info(
                  s"Config field at $from is deprecated since $since. Please use the following path(s) instead: ${to
                      .mkString(", ")}."
                )
                // Build a new config from scratch by
                val originalConfig = ConfigFactory
                  .empty()
                  // Adding back all the values from the original config
                  .withFallback(cursorConfigValue)

                to
                  .foldLeft(originalConfig) {
                    // Adding the deprecated value to its new location(s)
                    case (config, toPath) => config.withFallback(deprecated.atPath(toPath))
                  }
                  // Deleting the deprecated value from the config, so that we don't get an "Unknown key" error later
                  .withoutPath(from)
                  .root()
              }
              .getOrElse(cursorConfigValue)
          } yield ConfigCursor(adjustedConfig, cursor.pathElems)

          result.getOrElse(cursor)
        }
    }

    /** Log a deprecation message for config values that are deprecated
      */
    def deprecateConfigPath(deprecated: DeprecatedConfigPath)(implicit
        elc: ErrorLoggingContext
    ): ConfigReader[T] = {
      val fromPathSegment =
        ConfigUtil.splitPath(deprecated.path).asScala.toList.map(PathSegment.stringToPathSegment)
      configReader.contramapCursor { cursor =>
        val result = for {
          // Get current config value
          cursorConfigValue <- cursor.asConfigValue
          // Get the config value at "path"
          cursorAtFrom <- cursor.fluent.at(fromPathSegment*).cursor
          fromValueOpt = cursorAtFrom.valueOpt
          adjustedConfig = fromValueOpt
            .filter(deprecated.isDeprecatedValue)
            .map { _ =>
              elc.info(
                s"Config path '${deprecated.path}'${deprecated.valueFilter
                    .map(filter => s" with value '${filter.value}' ")
                    .getOrElse(" ")}is deprecated since ${deprecated.since}"
              )
              // Build a new config from scratch by adding all the values from the original config
              val originalConfig = ConfigFactory.empty().withFallback(cursorConfigValue)
              // Deleting the deprecated value from the config, so that we don't get an "Unknown key" error later
              originalConfig.withoutPath(deprecated.path).root()
            }
            .getOrElse(cursorConfigValue)
        } yield ConfigCursor(adjustedConfig, cursor.pathElems)

        result.getOrElse(cursor)
      }
    }

    /** Applies deprecation fallbacks and migrations to the `configReader`.
      *
      * Each wrapper intercepts the cursor before delegating to the inner reader (outermost runs
      * first):
      *   1. `migrations` wrap the outermost layer using `foldRight`, so they run first and in their
      *      declared list order (`m1`, then `m2`, ...). 2. `deprecatePath` and `movedFields` run
      *      after migrations, before PureConfig parses `T`.
      */
    def applyDeprecations(implicit
        elc: ErrorLoggingContext,
        deprecatedFieldsFor: DeprecatedFieldsFor[T],
    ): ConfigReader[T] = {
      val moved = deprecatedFieldsFor.movedFields
        .foldLeft(configReader) { case (reader, field) =>
          reader.moveDeprecatedField(field.from, field.since, field.to)
        }

      val deprecated = deprecatedFieldsFor.deprecatePath
        .foldLeft(moved) { case (reader, deprecated) =>
          reader.deprecateConfigPath(deprecated)
        }

      deprecatedFieldsFor.migrations
        .foldRight(deprecated) { case (migration, reader) =>
          reader.migrateConfig(migration)
        }
    }
  }
}
