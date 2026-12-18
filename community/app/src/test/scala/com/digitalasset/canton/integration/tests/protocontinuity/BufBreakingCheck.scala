// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.protocontinuity

import better.files.File

import scala.collection.mutable.ListBuffer
import scala.sys.process.{Process, ProcessLogger}

/** Runs `buf breaking` on a (`start`, `finish`) pair of Protobuf source directories.
  *
  * Each side is built into its own buf image inside a temporary workspace that also contains
  * `scalapb/scalapb.proto`, so that the imports of the scalapb options resolve.
  */
object BufBreakingCheck {

  /** @param breaking
    *   the `buf breaking` report lines with line and column numbers removed; empty if buf found no
    *   breaking change
    */
  final case class Result(breaking: Seq[String])

  // buf exits with this code when it found breaking changes
  private val breakingChangesExitCode = 100

  // Extracted by the sbt compilation of `google-common-protos-scala`
  private val scalapbProtoPath =
    "community/lib/google-common-protos-scala/target/protobuf_external/scalapb/scalapb.proto"

  /** Compares `finish` (the new files) against `start` (the baseline).
    *
    * @param caseDir
    *   directory with the subdirectories `start` and `finish`
    * @param config
    *   buf config file with the `breaking` rules
    * @param repoRoot
    *   root of the repository, used to locate `scalapb.proto`
    * @return
    *   `Left` if buf could not run, `Right` with the breaking changes otherwise
    */
  def check(caseDir: File, config: File, repoRoot: File): Either[String, Result] = {
    val scalapbProto = repoRoot / scalapbProtoPath
    for {
      _ <- Either.cond(
        scalapbProto.isRegularFile,
        (),
        s"$scalapbProto not found. Run `sbt google-common-protos-scala/compile` first.",
      )
      _ <- Either.cond(config.isRegularFile, (), s"buf config $config not found")
      result <- File.temporaryDirectory("buf-breaking-") { tmp =>
        for {
          start <- buildImage(caseDir / "start", scalapbProto, tmp / "start")
          finish <- buildImage(caseDir / "finish", scalapbProto, tmp / "finish")
          result <- breaking(finish = finish, start = start, config = config)
        } yield result
      }
    } yield result
  }

  /** Lays out a workspace with the module `mod` (the proto files) and `ext` (scalapb) in
    * `workspace` and builds it into `workspace/image.bin`.
    */
  private def buildImage(source: File, scalapbProto: File, workspace: File): Either[String, File] =
    for {
      _ <- Either.cond(source.isDirectory, (), s"$source is not a directory")
      image = workspace / "image.bin"
      _ = {
        workspace.createDirectories()
        (workspace / "buf.work.yaml").write("version: v1\ndirectories:\n  - mod\n  - ext\n")
        source.copyTo(workspace / "mod")
        val scalapbTarget = workspace / "ext" / "scalapb" / "scalapb.proto"
        scalapbTarget.parent.createDirectories()
        scalapbProto.copyTo(scalapbTarget)
      }
      built <- exec("buf", "build", workspace.pathAsString, "-o", image.pathAsString)
      (exitCode, output) = built
      _ <- Either.cond(
        exitCode == 0,
        (),
        s"buf build of $source failed with exit code $exitCode:\n${output.mkString("\n")}",
      )
    } yield image

  private def breaking(finish: File, start: File, config: File): Either[String, Result] =
    exec(
      "buf",
      "breaking",
      finish.pathAsString,
      "--against",
      start.pathAsString,
      "--config",
      config.pathAsString,
    ).flatMap {
      case (0, _) => Right(Result(Seq.empty))
      case (`breakingChangesExitCode`, lines) =>
        Right(Result(lines.map(_.replaceAll(raw"\.proto:\d+:\d+:", ".proto:"))))
      case (other, lines) =>
        Left(s"buf breaking failed with exit code $other:\n${lines.mkString("\n")}")
    }

  /** Returns the exit code and the combined stdout and stderr lines. */
  private def exec(command: String*): Either[String, (Int, Seq[String])] =
    try {
      val lines = ListBuffer.empty[String]
      val logger = ProcessLogger(line => lines += line, line => lines += line)
      val exitCode = Process(command).!(logger)
      Right((exitCode, lines.toSeq))
    } catch {
      case e: java.io.IOException =>
        Left(s"Could not run ${command.mkString(" ")}: ${e.getMessage}")
    }
}
