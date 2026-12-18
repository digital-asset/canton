// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

import sbt.Keys.*
import sbt.{Def, *}

import java.util.concurrent.ConcurrentLinkedQueue
import scala.jdk.CollectionConverters.*
import scala.sys.process.*

/** Lints and fixes SQL files with sqlfluff (https://www.sqlfluff.com/).
  *
  * The sqlfluff configuration, including the SQL dialect, is read from `.sqlfluff` files found on
  * the path between the repository root and the linted files. Directories containing SQL files to
  * lint or fix are specified via the `sqlLintDirectories` setting.
  */
object SqlFluffPlugin extends AutoPlugin {

  object autoImport {
    val sqlLintDirectories =
      settingKey[Seq[File]]("Directories containing SQL files to lint with sqlfluff")
    val sqlLint = taskKey[Unit]("Lints the SQL files in `sqlLintDirectories` with sqlfluff")
    val sqlFormat = taskKey[Unit]("Formats the SQL files in `sqlLintDirectories` with sqlfluff")
  }
  import autoImport.*

  override def trigger: PluginTrigger = allRequirements

  override def projectSettings: Seq[Def.Setting[_]] = Seq(
    sqlLintDirectories := Seq.empty,
    sqlLint := runSqlFluff(
      subcommand = "lint",
      violationsReason = "SQL linting violations found",
      helpText = "Run `sqlFormat` to automatically fix formatting violations or fix them manually.",
      directories = sqlLintDirectories.value,
      rootDir = (LocalRootProject / baseDirectory).value,
      log = streams.value.log,
    ),
    sqlFormat := runSqlFluff(
      subcommand = "format",
      violationsReason = "Unfixable SQL formatting violations remain",
      directories = sqlLintDirectories.value,
      rootDir = (LocalRootProject / baseDirectory).value,
      log = streams.value.log,
    ),
  )

  private def runSqlFluff(
      subcommand: String,
      violationsReason: String,
      helpText: String = "",
      directories: Seq[File],
      rootDir: File,
      log: Logger,
  ): Unit = {
    val failures = directories.flatMap { dir =>
      if (!dir.isDirectory) Some(s"$dir: directory does not exist")
      else {
        val command = Seq("sqlfluff", subcommand, dir.getAbsolutePath)
        // stdout and stderr are consumed on separate threads, hence the thread-safe collection
        val output = new ConcurrentLinkedQueue[String]()
        val processLogger = ProcessLogger(line => output.add(line), line => output.add(line))
        log.info(s"Running '${command.mkString(" ")}'")
        val exitCode =
          try Process(command, rootDir).!(processLogger)
          catch {
            case e: java.io.IOException =>
              throw new MessageOnlyException(
                s"Failed to run sqlfluff (is it installed and on the PATH?): ${e.getMessage}"
              )
          }
        exitCode match {
          case 0 =>
            log.info(s"Sqlfluff $subcommand passed for $dir")
            None
          case code =>
            val reason = code match {
              case 1 => violationsReason
              case 2 => "Sqlfluff error"
              case _ => "Unexpected exit code"
            }
            output.asScala.foreach(log.error(_))
            Some(s"$dir: $reason (exit code $code)")
        }
      }
    }
    if (failures.nonEmpty) {
      log.error(s"SqlFluff $subcommand failed:")
      (failures :+ helpText).filter(_.nonEmpty).foreach(line => log.error(s"  $line"))
      // The details are logged above, so sbt only shows this short message in its failure summary
      throw new SqlFluffFailedException(s"SqlFluff $subcommand failed")
    }
  }

  private final class SqlFluffFailedException(message: String)
      extends RuntimeException(message)
      with FeedbackProvidedException {
    override def toString: String = message
  }
}
