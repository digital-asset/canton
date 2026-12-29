// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.plugins

import better.files.File
import com.digitalasset.canton.config.CantonConfig
import com.digitalasset.canton.config.CantonRequireTypes.InstanceName
import com.digitalasset.canton.console.{BufferedProcessLogger, InstanceReference}
import com.digitalasset.canton.integration.TestConsoleEnvironment
import com.digitalasset.canton.logging.NamedLogging
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.FutureInstances.parallelFuture
import com.digitalasset.canton.util.MonadUtil
import com.digitalasset.canton.{TempDirectory, TempFile}

import java.nio.file.Path
import scala.concurrent.{ExecutionContext, Future, blocking}
import scala.sys.process.*

trait DbDumpRestore extends NamedLogging {
  def listFiles(directory: File): List[File]
  def copy(src: File, tempDirectory: TempDirectory): Unit

  def copyToLocal(source: TempDirectory, target: File): Unit

  /** Makes a dump file on the file system of the tests readable by `restoreDump` at the same path.
    * A no-op when the dump tools run on that file system.
    */
  def makeDumpAvailable(dumpFile: Path): Unit = ()

  def saveDumps(config: CantonConfig, tempDir: TempDirectory)(implicit
      executionContext: ExecutionContext
  ): Future[Unit] =
    saveDumps(config.nodeNamesInStartupOrder, tempDir)

  def saveDumps(nodes: Seq[InstanceName], tempDir: TempDirectory)(implicit
      executionContext: ExecutionContext
  ): Future[Unit] =
    // Unbounded: one dump per node of the test configuration, each with its own database. The
    // number of nodes is not capped here.
    MonadUtil.parTraverseUnbounded_(nodes) { node =>
      saveDump(node.unwrap, tempDir.toTempFile(dumpFileName(databaseName(node.unwrap))))
    }

  def saveDump(node: InstanceReference, tempFile: TempFile)(implicit
      env: TestConsoleEnvironment
  ): Future[Unit]

  def saveDump(nodeName: String, tempFile: TempFile): Future[Unit]

  def createParent(tempFile: TempFile): Future[Unit]

  def restoreDumps(config: CantonConfig, tempDir: TempDirectory)(implicit
      executionContext: ExecutionContext,
      traceContext: TraceContext,
  ): Future[Unit] =
    restoreDumps(config.nodeNamesInStartupOrder, tempDir)

  def restoreDumps(nodes: Seq[InstanceName], tempDir: TempDirectory)(implicit
      executionContext: ExecutionContext,
      traceContext: TraceContext,
  ): Future[Unit] =
    // Unbounded: one restore per node of the test configuration, each with its own database. The
    // number of nodes is not capped here.
    MonadUtil.parTraverseUnbounded_(nodes) { node =>
      restoreDump(node.unwrap, tempDir.toTempFile(dumpFileName(databaseName(node.unwrap))).path)
    }

  def restoreDump(node: InstanceReference, dumpFileName: Path)(implicit
      env: TestConsoleEnvironment,
      traceContext: TraceContext,
  ): Future[Unit]

  def restoreDump(nodeName: String, dumpFileName: Path)(implicit
      traceContext: TraceContext
  ): Future[Unit]

  def dumpFileName(dbName: String): String = s"pg-dump-$dbName.tar"

  def databaseName(nodeName: String): String
}

trait DockerDbDumpRestore extends DbDumpRestore {
  def containerID: String

  def listFiles(directory: File): List[File] = {
    val remotePath = directory.path

    val (testDirectoryErrorCode, _) = createAndRunDockerCommand(s"test -d $remotePath")

    if (testDirectoryErrorCode == 1) // directory does not exist
      Nil
    else {
      val result = blocking(createDockerCommand(s"ls $remotePath").!!)
      result.split("\n").toList.map(File(remotePath) / _)
    }
  }

  /** @param cmd
    *   Command that was run
    * @param result
    *   (exit code, output)
    */
  protected def logSuccessFailFailure(cmd: String, result: (Int, String)): Unit = {
    val (exitCode, output) = result

    if (exitCode != 0)
      throw new IllegalStateException(
        s"""Command in container $containerID failed with exit code $exitCode: $cmd.
           |Command output: $output
           |""".stripMargin
      )
    else
      logger.info(s"""Command in container $containerID suceeded: $cmd.
                     |Command output: $output
                     |""".stripMargin)(TraceContext.empty)
  }

  def copy(src: File, tempDirectory: TempDirectory): Unit = {
    val cmd = s"mkdir -p ${tempDirectory.directory}"

    logSuccessFailFailure(cmd, createAndRunDockerCommand(cmd))

    val processLogger = new BufferedProcessLogger()

    // Copy
    locally {
      val cmd = s"docker cp $src $containerID:${tempDirectory.directory}"
      val exitCode = cmd.!(processLogger)
      logSuccessFailFailure(cmd, (exitCode, processLogger.output()))
    }

    // List files
    locally {
      val cmd = s"ls -all ${tempDirectory.directory}"
      logSuccessFailFailure(cmd, createAndRunDockerCommand(cmd))
    }
  }

  /** Copies the dump file into the container unless the container already sees it, e.g. through a
    * bind mount of its directory. A bind mount of a directory of the tests does not work in every
    * setup: on CI, the Docker daemon does not share the file system of the tests.
    */
  override def makeDumpAvailable(dumpFile: Path): Unit = {
    val (fileTestExitCode, _) = createAndRunDockerCommand(s"test -f $dumpFile")
    if (fileTestExitCode != 0) {
      val mkdir = s"mkdir -p ${dumpFile.getParent}"
      logSuccessFailFailure(mkdir, createAndRunDockerCommand(mkdir))

      val processLogger = new BufferedProcessLogger()
      val copy = s"docker cp $dumpFile $containerID:$dumpFile"
      val exitCode = blocking(copy.!(processLogger))
      logSuccessFailFailure(copy, (exitCode, processLogger.output()))
    }
  }

  def copyToLocal(source: TempDirectory, target: File): Unit = {
    /*
      Without the trailing /. the behavior depends on whether the target
      directory exists: https://docs.docker.com/engine/reference/commandline/cp/
     */
    val sourcePath = source.directory.toString() + "/."

    s"mkdir -p ${source.path.getParent}".!
    s"docker cp $containerID:$sourcePath $target".!
  }

  /** Execute the given command in the docker container. Returns the error code and the output.
    */
  protected def createAndRunDockerCommand(
      cmd: String,
      envVars: Map[String, String] = Map.empty,
  ): (Int, String) = {
    val processLogger = new BufferedProcessLogger()

    val exitCode = blocking(createDockerCommand(cmd, envVars).!(processLogger))

    (exitCode, processLogger.output())
  }

  protected def createDockerCommand(
      cmd: String,
      envVars: Map[String, String] = Map.empty,
      asUser: Option[String] = None,
  ): String = {
    val dockerEnvVars = envVars.map { case (name, value) => s"--env $name=$value" }.mkString(" ")
    val dockerAsUser = asUser.map(user => s"-u $user").getOrElse("")

    // Options must come before the container: anything after `bash -c "<cmd>"` is passed to bash
    s"""docker exec $dockerAsUser $dockerEnvVars $containerID bash -c "$cmd""""
  }
}

object DockerDbDumpRestore {
  val remoteTempBasePath: Path = File("/tmp/").path
}
