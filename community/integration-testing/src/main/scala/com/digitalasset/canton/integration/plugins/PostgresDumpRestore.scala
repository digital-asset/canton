// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.plugins

import better.files.File
import com.digitalasset.canton.console.InstanceReference
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.integration.TestConsoleEnvironment
import com.digitalasset.canton.integration.util.CommandRunner
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.networking.grpc.CantonGrpcUtil
import com.digitalasset.canton.store.db.DbStorageSetup.DbBasicConfig
import com.digitalasset.canton.store.db.{
  PostgresCISetup,
  PostgresTestContainerSetup,
  PostgresTestDatabase,
}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.Mutex
import com.digitalasset.canton.{TempDirectory, TempFile}

import java.nio.file.{Files, Path}
import java.util.concurrent.TimeUnit
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future, blocking}
import scala.jdk.CollectionConverters.*
import scala.sys.process.*
import scala.util.Try

/** The main purpose of this trait is to expose methods to dump and restore Postgres databases. The
  * `LocalPostgresDumpRestore` class uses locally available `pg_dump` and `pg_restore` while
  * `DockerPostgresDumpRestore` calls tools that run inside a docker container.
  *
  * Some other utility methods are exposed:
  *   - `listFiles` to list the content of a directory
  *   - `copy` to copy a local file/directory to the target (locally or inside the docker image)
  */
sealed trait PostgresDumpRestore extends DbDumpRestore with NamedLogging {
  protected def port: Int
  protected def plugin: UsePostgres
  protected def dbBasicConfig: DbBasicConfig =
    plugin.dbSetup.basicConfig

  protected implicit def executionContext: ExecutionContext

  def saveDump(node: InstanceReference, tempFile: TempFile)(implicit
      env: TestConsoleEnvironment
  ): Future[Unit] = saveDump(node.name, tempFile)

  def saveDump(nodeName: String, tempFile: TempFile): Future[Unit] = for {
    _ <- createParent(tempFile)
    _ <- runDumpCommand(plugin.generateDbName(nodeName), tempFile.path)
  } yield ()

  def saveDump(node: InstanceReference, dumpFileName: Path): Future[Unit] =
    runDumpCommand(plugin.generateDbName(node.name), dumpFileName)

  def restoreDump(node: InstanceReference, dumpFileName: Path)(implicit
      env: TestConsoleEnvironment,
      traceContext: TraceContext,
  ): Future[Unit] = restoreDump(node.name, dumpFileName)

  def restoreDump(nodeName: String, dumpFileName: Path)(implicit
      traceContext: TraceContext
  ): Future[Unit] = {
    val dbName = plugin.generateDbName(nodeName)
    logger.debug(s"Starting to restore dump for node $nodeName")
    for {
      // somehow, pg_restore -c -C doesn't seem to cleanup the database, so doing it separately
      _ <- CantonGrpcUtil.shutdownAsGrpcError(plugin.recreateDatabaseForNodeWithName(nodeName))
      _ = logger.debug(s"Successfully recreated database for node $nodeName, now restoring dump")
      _ <- runDumpOrRestoreCommand(
        "pg_restore",
        dbName,
        s"--no-privileges --no-owner --dbname=$dbName $dumpFileName",
      )
      _ = logger.debug(s"Successfully restored dump for node $nodeName")
    } yield ()
  }

  protected def runDumpCommand(dbName: String, dumpFileName: Path): Future[Unit] =
    runDumpOrRestoreCommand("pg_dump", dbName, s"--format=c --file=$dumpFileName $dbName")

  protected def runDumpOrRestoreCommand(
      command: String,
      dbName: String,
      extraArgs: String,
  ): Future[Unit]

  protected def parametersAndEnvVariables(
      args: String,
      dbName: String,
  ): (String, Map[String, String]) = {
    val basicConfig = dbBasicConfig
    val dbUserName = PostgresTestDatabase.userName(dbName)
    val dbPassword = PostgresTestDatabase.password
    val host = basicConfig.host

    (
      s"-U $dbUserName -h $host -p $port -w $args",
      Map("PGPASSWORD" -> dbPassword),
    )
  }

  override def databaseName(nodeName: String): String = plugin.generateDbName(nodeName)
}

final case class LocalPostgresDumpRestore(
    plugin: UsePostgres,
    loggerFactory: NamedLoggerFactory,
) extends PostgresDumpRestore {

  override protected implicit def executionContext: ExecutionContext =
    plugin.dbSetupExecutionContext

  protected def port: Int = dbBasicConfig.port

  def createParent(tempFile: TempFile): Future[Unit] = Future {
    s"mkdir -p ${tempFile.parentDirectory}".!
  }

  def listFiles(tempDirectory: File): List[File] =
    if (tempDirectory.exists)
      tempDirectory.list.toList
    else Nil

  def copy(src: File, tempDirectory: TempDirectory): Unit =
    LocalPostgresDumpRestore.copy(src, tempDirectory)

  // In the non-docker case, this is a noop
  def copyToLocal(source: TempDirectory, target: File): Unit = ()

  protected def runDumpOrRestoreCommand(
      command: String,
      dbName: String,
      extraArgs: String,
  ): Future[Unit] = {
    val runner = new CommandRunner(command)
    val (parameters, envVariables) = parametersAndEnvVariables(extraArgs, dbName)

    Future(runner.run(parameters, None, envVariables.toSeq))
  }
}

object LocalPostgresDumpRestore {

  private val lock = new Mutex()

  // in rare cases, this lead to issues with concurrent copying because in the jdk 11 `UnixCopyFile` implementation,
  // `overwrite` means first deleting and then writing the file - thus this is not thread-safe if copying to the same
  // directory
  def copy(src: File, tempDirectory: TempDirectory): Unit = lock.exclusive {
    if (!tempDirectory.directory.exists) tempDirectory.directory.createDirectoryIfNotExists()
    src.copyToDirectory(tempDirectory.directory)(copyOptions = File.CopyOptions(overwrite = true))
  }
}

/** @param port
  *   the port the server listens on inside the container: 5432 for a test container, the configured
  *   port for the CI container
  * @param commandTimeout
  *   if set, a `pg_dump` or `pg_restore` still running after this time is stuck: the sessions on
  *   its database are logged while it still runs, to show what it waits for, then it is stopped and
  *   fails with its output. This takes at most [[DockerPostgresDumpRestore.MaxFailureOverhead]]
  *   longer: set it at least that much below the time the caller waits, so that a stuck dump or
  *   restore shows why. Unset by default, as dumps of large databases can take minutes.
  */
@SuppressWarnings(Array("org.wartremover.warts.Throw"))
final case class DockerPostgresDumpRestore(
    plugin: UsePostgres,
    containerID: String,
    loggerFactory: NamedLoggerFactory,
    port: Int = 5432,
    commandTimeout: Option[FiniteDuration] = None,
) extends PostgresDumpRestore
    with DockerDbDumpRestore {
  import DockerPostgresDumpRestore.*

  override protected implicit def executionContext: ExecutionContext =
    plugin.dbSetupExecutionContext

  protected def runDumpOrRestoreCommand(
      command: String,
      dbName: String,
      extraArgs: String,
  ): Future[Unit] = {
    val (parameters, envVariables) = parametersAndEnvVariables(extraArgs, dbName)
    // Stopped in the container only after the sessions are logged, which happens at the timeout
    val withTimeout = commandTimeout.fold("")(timeout =>
      s"timeout -k ${KillAfter.toSeconds} ${(timeout + SessionsWindow).toSeconds} "
    )
    runBashCommandInDocker(
      s"$withTimeout$command $parameters",
      envVariables,
      onStuck = () => logDatabaseSessions(dbName),
    )
  }

  def createParent(tempFile: TempFile): Future[Unit] =
    runBashCommandInDocker(s"mkdir -p ${tempFile.parentDirectory} && touch $tempFile")

  private def runBashCommandInDocker(
      cmd: String,
      envVars: Map[String, String] = Map.empty,
      onStuck: () => Unit = () => (),
  ): Future[Unit] = Future {
    noTracingLogger.debug(s"Running in container $containerID: $cmd")
    // `timeout` in the container does not help if `docker exec` itself hangs: bound it here too
    val bounds = commandTimeout.map(timeout => Bounds(timeout, timeout + MaxFailureOverhead))
    val result = runInDocker(Seq("bash", "-c", cmd), envVars, bounds, onStuck)
    val message = s"Command in container $containerID ${result.describe}: $cmd${result.outputText}"
    if (result.succeeded) noTracingLogger.debug(message)
    else {
      noTracingLogger.info(message)
      throw new IllegalStateException(message)
    }
  }

  /** Runs `args` in the container. With `bounds`, calls `onStuck` if it runs past `stuckAfter`, and
    * kills `docker exec` at `killAfter`.
    */
  private def runInDocker(
      args: Seq[String],
      envVars: Map[String, String],
      bounds: Option[Bounds],
      onStuck: () => Unit,
  ): DockerExecResult = {
    val command = Seq("docker", "exec") ++
      envVars.toSeq.flatMap { case (name, value) =>
        Seq("--env", s"$name=$value")
      } ++
      (containerID +: args)
    val outputFile = Files.createTempFile("docker-exec-", ".log")
    try {
      val start = System.nanoTime()
      val process = new java.lang.ProcessBuilder(command.asJava)
        .redirectErrorStream(true)
        .redirectOutput(outputFile.toFile)
        .start()
      val returned = blocking(bounds match {
        case None => process.waitFor().discard; true
        case Some(Bounds(stuckAfter, killAfter)) =>
          process.waitFor(stuckAfter.toMillis, TimeUnit.MILLISECONDS) || {
            onStuck()
            val remainingNanos = killAfter.toNanos - (System.nanoTime() - start)
            process.waitFor(math.max(remainingNanos, 0L), TimeUnit.NANOSECONDS)
          }
      })
      if (!returned) {
        process.destroyForcibly().discard
        blocking(process.waitFor(KillAfter.toMillis, TimeUnit.MILLISECONDS)).discard
      }
      DockerExecResult(
        exitCode = Option.when(returned)(process.exitValue()),
        elapsedMs = (System.nanoTime() - start) / 1000000,
        output = Files.readString(outputFile).trim,
      )
    } finally Files.deleteIfExists(outputFile).discard
  }

  /** Logs the sessions on the database, what they wait for and which sessions block them, to tell
    * whether a stuck dump or restore waits for a lock, is slow, or did not start. Runs as the admin
    * user, which sees the queries of all sessions.
    */
  private def logDatabaseSessions(dbName: String): Unit = {
    val query =
      "select pid, usename, application_name, state, wait_event_type, wait_event, " +
        "pg_blocking_pids(pid) as blocked_by, now() - query_start as running_for, " +
        "left(query, 200) as query from pg_stat_activity where datname = current_database()"
    val queryTimeout = SessionsQueryTimeout.toSeconds.toString
    val result = Try(
      runInDocker(
        Seq(
          "timeout",
          queryTimeout,
          "psql",
          "-U",
          dbBasicConfig.username,
          "-h",
          dbBasicConfig.host,
        ) ++
          Seq("-p", port.toString, "-w", "--no-psqlrc", s"--dbname=$dbName", "--command", query),
        Map("PGPASSWORD" -> dbBasicConfig.password, "PGCONNECT_TIMEOUT" -> queryTimeout),
        Some(Bounds(SessionsWindow, SessionsWindow)),
        () => (),
      )
    )
    noTracingLogger.info(
      s"Sessions on database $dbName while a dump or restore is stuck: " +
        result.fold(e => s"could not query pg_stat_activity: $e", r => r.describe + r.outputText)
    )
  }
}

object DockerPostgresDumpRestore {

  /** Exit code of `timeout` when the command timed out. */
  private val TimeoutExitCode = 124

  /** How long `timeout` waits after stopping a command before killing it. */
  private val KillAfter: FiniteDuration = 5.seconds

  /** Time for logging the sessions of a stuck command, before it is stopped. */
  private val SessionsWindow: FiniteDuration = 10.seconds

  /** Bound of the query of the sessions, in the container: below [[SessionsWindow]]. */
  private val SessionsQueryTimeout: FiniteDuration = 5.seconds

  /** Time for the command to stop after `timeout` stops it, and for `docker exec` to return. */
  private val HostGrace: FiniteDuration = 10.seconds

  /** The most a stuck command takes beyond `commandTimeout` to fail: logging the sessions, stopping
    * the command, and killing `docker exec` if it does not return.
    */
  val MaxFailureOverhead: FiniteDuration = SessionsWindow + HostGrace

  private final case class Bounds(stuckAfter: FiniteDuration, killAfter: FiniteDuration)

  private final case class DockerExecResult(
      exitCode: Option[Int],
      elapsedMs: Long,
      output: String,
  ) {
    def succeeded: Boolean = exitCode.contains(0)

    def describe: String = (exitCode match {
      case Some(0) => "succeeded"
      case Some(TimeoutExitCode) => s"timed out (exit code $TimeoutExitCode)"
      case Some(code) => s"failed with exit code $code"
      case None => "did not return, killed docker exec"
    }) + s" after $elapsedMs ms"

    def outputText: String = if (output.nonEmpty) s"\nOutput:\n$output" else ""
  }
}

object PostgresDumpRestore {

  // Set by CI to the name of its Postgres container.
  val CiContainerNameEnvVar = "POSTGRES_CONTAINER_NAME"

  /* If `forceLocal` is true, then we will call the local tools regardless
   * of the fact that we have a TestContainer or not. This can be useful if
   * one wants to keep the dumps. Otherwise, we run the tools inside the Postgres
   * container (TestContainer or CI container), so that their version matches the server's.
   * `dockerCommandTimeout` bounds the tools run inside a container: see `DockerPostgresDumpRestore`. */
  def apply(
      plugin: UsePostgres,
      forceLocal: Boolean,
      dockerCommandTimeout: Option[FiniteDuration] = None,
  ): PostgresDumpRestore =
    plugin.dbSetup match {
      case container: PostgresTestContainerSetup if !forceLocal =>
        DockerPostgresDumpRestore(
          plugin,
          container.getContainerID,
          plugin.loggerFactory,
          commandTimeout = dockerCommandTimeout,
        )

      case ci: PostgresCISetup if !forceLocal =>
        sys.env.get(CiContainerNameEnvVar).filter(_.nonEmpty) match {
          case Some(containerName) =>
            DockerPostgresDumpRestore(
              plugin,
              containerName,
              plugin.loggerFactory,
              port = ci.basicConfig.port,
              commandTimeout = dockerCommandTimeout,
            )
          case None => LocalPostgresDumpRestore(plugin, plugin.loggerFactory)
        }

      case _ => LocalPostgresDumpRestore(plugin, plugin.loggerFactory)
    }
}
