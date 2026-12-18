// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.daml.lf
package engine

import com.daml.nameof.NameOf
import com.daml.scalautil.Statement.discard
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.daml.lf.archive.Dar
import com.digitalasset.daml.lf.command.*
import com.digitalasset.daml.lf.crypto.{Hash, SValueHash}
import com.digitalasset.daml.lf.data.Ref.{Identifier, PackageId, ParticipantId, Party, TypeConId}
import com.digitalasset.daml.lf.data.{CostModel as _, *}
import com.digitalasset.daml.lf.interpretation.{
  ExecutionMode,
  InterpretationConfig,
  Error as IError,
}
import com.digitalasset.daml.lf.language.Ast.*
import com.digitalasset.daml.lf.language.{Ast, LanguageVersion, LookupError, PackageInterface, *}
import com.digitalasset.daml.lf.speedy.Question.Update
import com.digitalasset.daml.lf.speedy.SBuiltinFun.SBFetchTemplate
import com.digitalasset.daml.lf.speedy.SExpr.{SEApp, SEMakeClo, SEValue, SExpr}
import com.digitalasset.daml.lf.speedy.SResult.*
import com.digitalasset.daml.lf.speedy.SValue.SContractId
import com.digitalasset.daml.lf.speedy.Speedy.{Machine, PureMachine, UpdateMachine}
import com.digitalasset.daml.lf.speedy.metrics.MetricPlugins
import com.digitalasset.daml.lf.speedy.{TransactionConductor as TxConductor, *}
import com.digitalasset.daml.lf.stablepackages.StablePackages
import com.digitalasset.daml.lf.testing.snapshot.Snapshot
import com.digitalasset.daml.lf.transaction.validator.TransactionValidator
import com.digitalasset.daml.lf.transaction.{
  FatContractInstance,
  GlobalKey,
  NeedKeyProgression,
  Node,
  SerializationVersion,
  SubmittedTransaction,
  Versioned,
  VersionedTransaction,
  Transaction as Tx,
}
import com.digitalasset.daml.lf.validation.Validation
import com.digitalasset.daml.lf.value.Value.ContractId
import com.digitalasset.daml.lf.value.{ContractIdVersion, Value, ValueCoder}
import com.google.common.annotations.VisibleForTesting

import java.nio.file.Files
import scala.collection.immutable.ArraySeq

/** Allows for evaluating [[com.digitalasset.daml.lf.command.ApiCommands]] and validating
  * [[com.digitalasset.daml.lf.transaction.Transaction]]s. <p>
  *
  * This class does not dereference contract ids or package ids on its own. Instead, when an
  * instance of this class needs to dereference a contract id or package id, it returns a [[Result]]
  * that suspends on a [[Result.Need.Contract]] or [[Result.Need.Package]] question. The caller
  * drives the resulting [[Result.Step]] and resumes it with the requested data. The engine may or
  * may not cache and reuse the provided contract instance or package. <p>
  *
  * The caller must dereference contract and package ids consistently, i.e., if the '''same
  * engine''' returns `result1` and `result2`, `result1` and `result2` request to dereference the
  * same contract or package id, and the caller invokes `result1.resume(x1)` and
  * `result2.resume(x2)`, then `x1` must equal `x2`. <p>
  *
  * The caller may deference ids inconsistently across different engines. Namely, if '''two
  * different engines''' return `result1` and `result2`, then the caller may call
  * `result1.resume(x1)` and `result2.resume(x2)` with `x1 != x2`, even if `result1` and `result2`
  * request to dereference the same id. <p>
  *
  * The class requires a pseudo random generator (`nextRandomInt`) to randomize the preparation
  * time. This generator does not have to be cryptographically secure. <p>
  *
  * This class is thread safe as long `nextRandomInt` is.
  */
class Engine(
    val config: EngineConfig,
    override val loggerFactory: NamedLoggerFactory,
) extends NamedLogging {

  import Engine.*

  config.profileDir.foreach(Files.createDirectories(_))
  config.snapshotDir.foreach(Files.createDirectories(_))

  private[engine] val compiledPackages = ConcurrentCompiledPackages(config.getCompilerConfig)

  private[this] val stablePackageIds = StablePackages.ids(config.allowedLanguageVersions)

  private[engine] val preprocessor =
    new refinement.Preprocessor(
      compiledPackages = compiledPackages,
      loadPackage = loadPackage,
      forbidLocalContractIds = config.forbidLocalContractIds,
      costModel = data.CostModel.EmptyCostModelImplicits,
      loggerFactory = loggerFactory,
    )

  def info = new EngineInfo(config)

  /** Interprets a sequence of commands `cmds` to the corresponding `SubmittedTransaction` and
    * `Tx.Metadata`. Requests data required during the interpretation (such as the contract or
    * package corresponding to a given id) through the `Result` subclasses.
    *
    * The resulting transaction (if any) meets the following properties: <ul> <li>The transaction is
    * well-typed and conforms to the DAML model described by the packages supplied via
    * `Result.Need.Package`. In particular, each contract created by the transaction meets the
    * ensures clauses of the underlying template.</li> <li>The transaction paired with `submitters`
    * is well-authorized according to the ledger model.</li> <li>The transaction is annotated with
    * the packages used during interpretation.</li> </ul>
    *
    * @param packageMap
    *   all the package known by the ledger with their name and version
    * @param packagePreference
    *   the set of package that should be use to resolve package name in command and interface
    *   exercise packageReference should not contain two package with the same name
    * @param submitters
    *   the parties authorizing the root actions (both read and write) of the resulting transaction
    *   ("committers" according to the ledger model)
    * @param cmds
    *   the commands to be interpreted
    * @param participantId
    *   a unique identifier (of the underlying participant) used to derive node and contractId
    *   discriminators
    * @param submissionSeed
    *   the master hash used to derive node and contractId discriminators
    * @param contractIdVersion
    *   The contract ID version to use for local contracts
    */
  def submit(
      packageMap: Map[Ref.PackageId, (Ref.PackageName, Ref.PackageVersion)] = Map.empty,
      packagePreference: Set[Ref.PackageId] = Set.empty,
      submitters: Set[Party],
      cmds: ApiCommands,
      participantId: ParticipantId,
      submissionSeed: crypto.Hash,
      contractIdVersion: ContractIdVersion,
      interpretationConfig: InterpretationConfig,
      prefetchKeys: Seq[ApiContractKey],
  )(implicit traceContext: TraceContext): Result[(SubmittedTransaction, Tx.Metadata)] = {
    val preparationTime = cmds.ledgerEffectiveTime
    val transactionSeed =
      crypto.Hash.deriveTransactionSeed(submissionSeed, participantId, preparationTime)
    for {
      pkgResolution <- preprocessor.buildPackageResolution(packageMap, packagePreference)
      processedCmds <- preprocessor.preprocessApiCommands(pkgResolution, cmds.commands)
      processedPrefetchKeys <- preprocessor.preprocessApiContractKeys(pkgResolution, prefetchKeys)
      _ <- preprocessor.prefetchContractIdsAndKeys(
        processedCmds,
        processedPrefetchKeys,
        unprocessedCommands = Some(cmds.commands),
      )
      // TODO: https://github.com/digital-asset/daml/issues/21933: Preprocessing input size checks should stop submission workflows ASAP
      _ <- preprocessor.getInputCost
      result <-
        executeCommands(
          validating = false,
          submitters = submitters,
          commands = processedCmds,
          ledgerTime = cmds.ledgerEffectiveTime,
          preparationTime = preparationTime,
          seeding = InitialSeeding.TransactionSeed(transactionSeed),
          contractIdVersion = contractIdVersion,
          interpretationConfig = interpretationConfig,
          packageResolution = pkgResolution,
          submissionInfo = Some(
            Engine.SubmissionInfo(participantId, submissionSeed, transactionSeed, submitters)
          ),
          metricPlugins =
            config.snapshotDir.map(_ => new MetricPlugins(config.iterationsBetweenInterruptions)),
        )
      (tx, meta, _) = result
    } yield (tx, meta)
  }

  /** Behaves like `submit`, but it takes a single `ReplayCommand` (instead of `ApiCommands`) as
    * input. It can be used to reinterpret partially an already interpreted transaction.
    *
    * If the command would fail with an unhandled exception, we return a transaction containing a
    * single rollback node. (This is achieving by compiling with `unsafeCompileForReinterpretation`
    * which wraps the command with a catch-everything exception handler.)
    *
    * @param nodeSeed
    *   the seed of the root node as generated during submission. If undefined the contract IDs are
    *   derive using V0 scheme. The value does not matter for other kind of nodes.
    * @param preparationTime
    *   the preparation time used to compute contract IDs
    * @param ledgerEffectiveTime
    *   the ledger effective time used as a result of `getTime` during reinterpretation
    * @param contractIdVersion
    *   The contract ID version to use for local contracts
    */
  def reinterpret(
      submitters: Set[Party],
      command: ReplayCommand,
      nodeSeed: Option[crypto.Hash],
      preparationTime: Time.Timestamp,
      ledgerEffectiveTime: Time.Timestamp,
      contractIdVersion: ContractIdVersion,
      interpretationConfig: InterpretationConfig,
      packageResolution: Map[Ref.PackageName, Ref.PackageId] = Map.empty,
  )(implicit traceContext: TraceContext): Result[(SubmittedTransaction, Tx.Metadata)] =
    for {
      speedyCommand <- preprocessor.preprocessReplayCommand(command)
      result <- executeCommands(
        validating = true, // reinterpret is never used for submission, only for validation.
        catchAll = true,
        submitters = submitters,
        commands = ImmArray(speedyCommand),
        ledgerTime = ledgerEffectiveTime,
        preparationTime = preparationTime,
        seeding = InitialSeeding.RootNodeSeeds(ImmArray(nodeSeed)),
        contractIdVersion = contractIdVersion,
        interpretationConfig = interpretationConfig,
        packageResolution = packageResolution,
        submissionInfo = None,
      )
      (tx, meta, _) = result
    } yield (tx, meta)

  @VisibleForTesting
  def replay(
      submitters: Set[Party],
      tx: SubmittedTransaction,
      ledgerEffectiveTime: Time.Timestamp,
      participantId: Ref.ParticipantId,
      preparationTime: Time.Timestamp,
      submissionSeed: crypto.Hash,
      contractIdVersion: ContractIdVersion,
      interpretationConfig: InterpretationConfig,
      packageResolution: Map[Ref.PackageName, Ref.PackageId] = Map.empty,
  )(implicit traceContext: TraceContext): Result[(SubmittedTransaction, Tx.Metadata)] =
    replayAndCollectMetrics(
      submitters,
      tx,
      ledgerEffectiveTime,
      participantId,
      preparationTime,
      submissionSeed,
      contractIdVersion,
      interpretationConfig,
      packageResolution,
    ).map { case (tx, meta, _) => (tx, meta) }

  private[lf] def replayAndCollectMetrics(
      submitters: Set[Party],
      tx: SubmittedTransaction,
      ledgerEffectiveTime: Time.Timestamp,
      participantId: Ref.ParticipantId,
      preparationTime: Time.Timestamp,
      submissionSeed: crypto.Hash,
      contractIdVersion: ContractIdVersion,
      interpretationConfig: InterpretationConfig,
      packageResolution: Map[Ref.PackageName, Ref.PackageId] = Map.empty,
      metricPlugins: Option[MetricPlugins] = None,
  )(implicit
      traceContext: TraceContext
  ): Result[(SubmittedTransaction, Tx.Metadata, Speedy.Metrics)] =
    replayWithTransactionSeedAndCollectMetrics(
      submitters,
      tx,
      ledgerEffectiveTime,
      preparationTime,
      crypto.Hash.deriveTransactionSeed(submissionSeed, participantId, preparationTime),
      contractIdVersion,
      interpretationConfig,
      packageResolution,
      metricPlugins,
    )

  /** Like `replay`, but with the transaction seed the contract IDs were derived from, e.g. as
    * recorded in a transaction snapshot, instead of deriving it from a submission seed.
    */
  private[lf] def replayWithTransactionSeedAndCollectMetrics(
      submitters: Set[Party],
      tx: SubmittedTransaction,
      ledgerEffectiveTime: Time.Timestamp,
      preparationTime: Time.Timestamp,
      transactionSeed: crypto.Hash,
      contractIdVersion: ContractIdVersion,
      interpretationConfig: InterpretationConfig,
      packageResolution: Map[Ref.PackageName, Ref.PackageId] = Map.empty,
      metricPlugins: Option[MetricPlugins] = None,
  )(implicit
      traceContext: TraceContext
  ): Result[(SubmittedTransaction, Tx.Metadata, Speedy.Metrics)] =
    for {
      commands <- preprocessor.translateTransactionRoots(tx)
      result <- executeCommands(
        validating = true,
        submitters = submitters,
        commands = commands,
        ledgerTime = ledgerEffectiveTime,
        preparationTime = preparationTime,
        seeding = InitialSeeding.TransactionSeed(transactionSeed),
        contractIdVersion = contractIdVersion,
        interpretationConfig = interpretationConfig,
        packageResolution = packageResolution,
        submissionInfo = None,
        metricPlugins = metricPlugins,
      )
    } yield result

  /** Check if the given transaction is a valid result of some single-submitter command.
    *
    * Formally, for all tx, pcs, pkgs, keys: evaluate(validate(tx, ledgerEffectiveTime)) ==
    * Result.unit <==> exists cmds. evaluate(submit(cmds)) = tx where: evaluate(result) =
    * result.consume(pcs, pkgs, keys)
    *
    * A transaction may contain relative contract IDs and still pass validation, but not in the root
    * nodes.
    *
    * This is enforced since commands cannot contain relative contract ids, and we check that root
    * nodes come from commands.
    *
    * @param tx
    *   a complete unblinded Transaction to be validated
    * @param ledgerEffectiveTime
    *   time when the transaction is claimed to be submitted
    */
  @VisibleForTesting
  def validate(
      submitters: Set[Party],
      tx: SubmittedTransaction,
      ledgerEffectiveTime: Time.Timestamp,
      participantId: Ref.ParticipantId,
      preparationTime: Time.Timestamp,
      submissionSeed: crypto.Hash,
      contractIdVersion: ContractIdVersion,
      interpretationConfig: InterpretationConfig,
      packageResolution: Map[Ref.PackageName, Ref.PackageId] = Map.empty,
      metricPlugins: Option[MetricPlugins] = None,
  )(implicit traceContext: TraceContext): Result[Unit] =
    validateAndCollectMetrics(
      submitters,
      tx,
      ledgerEffectiveTime,
      participantId,
      preparationTime,
      submissionSeed,
      contractIdVersion,
      interpretationConfig,
      packageResolution,
      metricPlugins,
    ).map(_ => ())

  private[lf] def validateAndCollectMetrics(
      submitters: Set[Party],
      tx: SubmittedTransaction,
      ledgerEffectiveTime: Time.Timestamp,
      participantId: Ref.ParticipantId,
      preparationTime: Time.Timestamp,
      submissionSeed: crypto.Hash,
      contractIdVersion: ContractIdVersion,
      interpretationConfig: InterpretationConfig,
      packageResolution: Map[Ref.PackageName, Ref.PackageId] = Map.empty,
      metricPlugins: Option[MetricPlugins] = None,
  )(implicit traceContext: TraceContext): Result[Speedy.Metrics] =
    validateWithTransactionSeedAndCollectMetrics(
      submitters,
      tx,
      ledgerEffectiveTime,
      preparationTime,
      crypto.Hash.deriveTransactionSeed(submissionSeed, participantId, preparationTime),
      contractIdVersion,
      interpretationConfig,
      packageResolution,
      metricPlugins,
    )

  /** Like `validate`, but with the transaction seed instead of the submission seed; see
    * `replayWithTransactionSeedAndCollectMetrics`.
    */
  private[lf] def validateWithTransactionSeedAndCollectMetrics(
      submitters: Set[Party],
      tx: SubmittedTransaction,
      ledgerEffectiveTime: Time.Timestamp,
      preparationTime: Time.Timestamp,
      transactionSeed: crypto.Hash,
      contractIdVersion: ContractIdVersion,
      interpretationConfig: InterpretationConfig,
      packageResolution: Map[Ref.PackageName, Ref.PackageId] = Map.empty,
      metricPlugins: Option[MetricPlugins] = None,
  )(implicit traceContext: TraceContext): Result[Speedy.Metrics] =
    // reinterpret
    for {
      result <- replayWithTransactionSeedAndCollectMetrics(
        submitters,
        tx,
        ledgerEffectiveTime,
        preparationTime,
        transactionSeed,
        contractIdVersion,
        interpretationConfig,
        packageResolution,
        metricPlugins,
      )
      (rtx, _, metrics) = result
      validationResult <-
        transaction.Validation
          .isReplayedBy(tx, rtx)
          .fold(
            e => Result.error(Error.Validation.ReplayMismatch(e)),
            _ => Result.done(metrics),
          )
    } yield validationResult

  /** Builds a GlobalKey based on a normalised representation of the provided key
    * @param templateId
    *   \- the templateId associated with the contract key
    * @param key
    *   \- a representation of the key that may be un-normalized
    */
  def buildGlobalKey(templateId: Identifier, key: Value): Result[GlobalKey] =
    preprocessor.buildGlobalKey(
      templateId: Identifier,
      key: Value,
      extendLocalIdForbiddanceToRelativeV2 = false,
    )

  private[engine] def loadPackage(pkgId: PackageId, context: language.Reference): Result[Unit] =
    for {
      pkgO <- Result.needPackage(pkgId)
      pkg <- pkgO match {
        case Some(p) => Result.done(p)
        case None => Result.error(Error.Package.MissingPackage(pkgId, context))
      }
      _ <- compiledPackages.addPackage(pkgId, pkg)
    } yield ()

  @inline
  private[this] def runCompilerSafely[X](funcName: => String, run: => X)(implicit
      traceContext: TraceContext
  ): Result[X] =
    try {
      Result.done(run)
    } catch {
      // The two following error should be prevented by the type checking does by translateCommand
      // so it’s an internal error.
      case speedy.Compiler.PackageNotFound(pkgId, context) =>
        Result.error(
          Error.Preprocessing.Internal(
            funcName,
            s"CompilationError: " + LookupError.MissingPackage.pretty(pkgId, context),
            None,
          )
        )
      case err @ speedy.Compiler.CompilationError(msg) =>
        Result.error(Error.Preprocessing.Internal(funcName, s"CompilationError: $msg", Some(err)))
    }

  // command-list compilation, followed by interpretation
  private def interpretCommands(
      validating: Boolean,
      catchAll: Boolean,
      submitters: Set[Party],
      commands: ImmArray[speedy.Command],
      ledgerTime: Time.Timestamp,
      preparationTime: Time.Timestamp,
      seeding: speedy.InitialSeeding,
      contractIdVersion: ContractIdVersion,
      interpretationConfig: InterpretationConfig,
      packageResolution: Map[Ref.PackageName, Ref.PackageId],
      submissionInfo: Option[Engine.SubmissionInfo],
      metricPlugins: Option[MetricPlugins],
  )(implicit
      traceContext: TraceContext
  ): Result[(SubmittedTransaction, Tx.Metadata, Speedy.Metrics)] =
    for {
      sexpr <-
        runCompilerSafely(
          NameOf.qualifiedNameOfCurrentFunc,
          if (catchAll)
            commands match {
              case ImmArray(cmd) =>
                compiledPackages.compiler.unsafeCompileForReinterpretation(cmd)
              case _ =>
                throw new java.lang.AssertionError(
                  "interpretCommands require exactly one command if catchAll is true"
                )
            }
          else
            compiledPackages.compiler.unsafeCompile(commands),
        )
      result <- interpretExpression(
        validating,
        submitters,
        sexpr,
        ledgerTime,
        preparationTime,
        seeding,
        contractIdVersion,
        interpretationConfig,
        packageResolution,
        submissionInfo,
        metricPlugins,
      )
    } yield result

  private[engine] def executeCommands(
      validating: Boolean,
      catchAll: Boolean = false,
      submitters: Set[Party],
      commands: ImmArray[speedy.Command],
      ledgerTime: Time.Timestamp,
      preparationTime: Time.Timestamp,
      seeding: speedy.InitialSeeding,
      contractIdVersion: ContractIdVersion,
      interpretationConfig: InterpretationConfig,
      packageResolution: Map[Ref.PackageName, Ref.PackageId] = Map.empty,
      submissionInfo: Option[Engine.SubmissionInfo] = None,
      metricPlugins: Option[MetricPlugins] = None,
  )(implicit
      traceContext: TraceContext
  ) =
    config.executionMode match {
      case ExecutionMode.UpdateMachine =>
        interpretCommands(
          validating,
          catchAll,
          submitters,
          commands,
          ledgerTime,
          preparationTime,
          seeding,
          contractIdVersion,
          interpretationConfig,
          packageResolution,
          submissionInfo,
          metricPlugins,
        )
      case ExecutionMode.Conductor =>
        executeCommandsWithConductor(
          validating,
          catchAll,
          submitters,
          commands,
          ledgerTime,
          preparationTime,
          seeding,
          contractIdVersion,
          interpretationConfig,
          packageResolution,
          submissionInfo,
          metricPlugins,
        )
    }

  private[engine] def executeCommandsWithConductor(
      validating: Boolean,
      catchAll: Boolean,
      submitters: Set[Party],
      commands: ImmArray[speedy.Command],
      ledgerTime: Time.Timestamp,
      preparationTime: Time.Timestamp,
      seeding: speedy.InitialSeeding,
      contractIdVersion: ContractIdVersion,
      interpretationConfig: InterpretationConfig,
      packageResolution: Map[Ref.PackageName, Ref.PackageId] = Map.empty,
      submissionInfo: Option[Engine.SubmissionInfo] = None,
      metricPlugins: Option[MetricPlugins] = None,
  )(implicit
      traceContext: TraceContext
  ): Result[(SubmittedTransaction, Tx.Metadata, Speedy.Metrics)] = {
    import TxConductor.Upd

    val conductor = TxConductor(
      compiledPackages = compiledPackages,
      preparationTime = preparationTime,
      initialSeeding = seeding,
      committers = submitters,
      logger = machineLogger(validating),
      authorizationChecker = config.authorizationChecker,
      iterationsBetweenInterruptions = config.iterationsBetweenInterruptions,
      packageResolution = packageResolution,
      interpretationConfig = interpretationConfig,
      contractIdVersion = contractIdVersion,
      limits = config.transactionLimits,
      metricPlugins = metricPlugins,
      transactionTraceMaxLength = config.transactionTraceMaxLength,
    )

    def error(err: Error.Interpretation.Error): Result[Nothing] =
      Result.error(err, Some(conductor.transactionTrace(config.transactionTraceMaxLength)))

    // The call by-name is needed to ensure te `im.resume` are called inside the `try` block.
    def loop[X](upd: => Upd.Step[X]): Result[X] = try
      upd match {
        case Upd.Step.Pure(value) =>
          Result.done(value)
        case Upd.Step.Error(e) =>
          error(Error.Interpretation.DamlException(e))
        case im: Upd.Step.Impure[x, X] =>
          im.fx match {
            case Upd.NeedPackage(pkgId, context) =>
              for {
                pkgO <- Result.needPackage(pkgId)
                pkg <- pkgO match {
                  case Some(p) => Result.done(p)
                  case None => Result.error(Error.Package.MissingPackage(pkgId, context))
                }
                _ <- compiledPackages.addPackage(pkgId, pkg)
                result <- loop(im.resume(compiledPackages))
              } yield result
            case Upd.NeedContract(coid, _) =>
              for {
                contract <- Result.needContract(coid)
                result <- loop(im.resume(contract))
              } yield result
            case Upd.NeedKey(gk, n, progression, _) =>
              resolveNeedKey(gk, n, progression) { (page, hasStarted) =>
                loop(im.resume((page, hasStarted)))
              }
            case Upd.NeedExternalCall(extId, funcId, configHash, input) =>
              for {
                result <- Result.needExternalCall(extId, funcId, configHash, input)
                next <- loop(
                  im.resume(result.left.map(e => Upd.NeedExternalCall.Error(e.message)))
                )
              } yield next
            case Upd.NeedInterruption(abort) =>
              for {
                _ <- Result.needInterruption(abort)
                result <- loop(im.resume(()))
              } yield result
            case Upd.NeedTime =>
              for {
                _ <- Result.unit // to force trampoline
                result <- loop(im.resume(ledgerTime))
              } yield result
          }
      }
    catch {
      // Any exception thrown by the conductor is a bug, so report it as an internal error.
      case scala.util.control.NonFatal(e) =>
        val internalError = e match {
          case SError.Crash(location, msg) =>
            // special case the format of Crash, as its message is often useful during interpreter refactoring.
            Error.Interpretation.Internal(location, msg, None)
          case e =>
            Error.Interpretation.Internal(
              "Engine#executeCommandsWithConductor",
              s"unexpected exception $e",
              Some(e),
            )
        }
        error(internalError)
    }

    for {
      _ <- runCompilerSafely(
        NameOf.qualifiedNameOfCurrentFunc,
        compiledPackages.compiler.unsafeCompile(commands),
      )
      _ <- loop(conductor.handleCommands(commands.toSeq, catchAll = catchAll).start)
      txResult <- Result.done(conductor.finish)
      TxConductor.Result(
        tx,
        inputContracts,
        seeds,
        globalKeyMapping,
        contractOrder,
      ) = txResult.getOrElse(
        throw new NotImplementedError("Error handling in conductor.commit not yet implemented")
      )
      usedPackages <- deps(tx)
      meta = Tx.Metadata(
        submissionSeed = submissionInfo.map(_.submissionSeed),
        preparationTime = preparationTime,
        usedPackages = usedPackages,
        timeBoundaries = conductor.getTimeBoundaries,
        nodeSeeds = seeds,
        globalKeyMapping = globalKeyMapping,
        contractOrder = contractOrder,
        contractKeyMismatches = Map.empty,
      )
      _ <- checkAllowedDeps(usedPackages, interpretationConfig.allowedLanguageVersions)
      _ <- if (validating) Result.unit else checkTransactionLimits(tx, meta, inputContracts)
    } yield (tx, meta, conductor.metrics)
  }

  /** Interprets the given commands under the authority of @submitters,
    *
    * Submitters are a set, in order to support interpreting subtransactions (a subtransaction can
    * be authorized by multiple parties).
    *
    * [[seeding]] is seeding used to derive node seed and contractId discriminator.
    */
  private[engine] def interpretExpression(
      validating: Boolean,
      /* See documentation for `Speedy.Machine` for the meaning of this field */
      submitters: Set[Party],
      sexpr: SExpr,
      ledgerTime: Time.Timestamp,
      preparationTime: Time.Timestamp,
      seeding: speedy.InitialSeeding,
      contractIdVersion: ContractIdVersion,
      interpretationConfig: InterpretationConfig,
      packageResolution: Map[Ref.PackageName, Ref.PackageId],
      submissionInfo: Option[Engine.SubmissionInfo] = None,
      metricPlugins: Option[MetricPlugins] = None,
  )(implicit
      traceContext: TraceContext
  ): Result[(SubmittedTransaction, Tx.Metadata, Speedy.Metrics)] = {

    val machine = new UpdateMachine(
      sexpr = SEApp(sexpr, ArraySeq(SValue.SToken)),
      compiledPackages = compiledPackages,
      profile = new Profile(),
      iterationsBetweenInterruptions = config.iterationsBetweenInterruptions,
      packageResolution = packageResolution,
      validating = validating,
      preparationTime = preparationTime,
      interpretationConfig = interpretationConfig,
      contractIdVersion = contractIdVersion,
      ptx = PartialTransaction
        .initial(
          seeding,
          submitters,
          config.authorizationChecker,
        ),
      committers = submitters,
      limits = config.transactionLimits,
      initialGasBudget = config.gasBudget,
      costModel = CostModel.Empty,
      initialEnvSize = 512,
      initialKontStackSize = 128,
      metricPlugins = metricPlugins,
      logger = machineLogger(validating),
    )
    interpretLoop(machine, ledgerTime, submissionInfo)
  }

  @SuppressWarnings(Array("org.wartremover.warts.Return"))
  @scala.annotation.nowarn("msg=return statement uses an exception to pass control to the caller")
  private[engine] def deps(tx: VersionedTransaction): Result[Set[PackageId]] = {
    val nodePkgIds =
      tx.nodes.values.collect { case node: Node.Action => node.packageIds }.flatten.toSet
    val deps = nodePkgIds.foldLeft(nodePkgIds)((acc, pkgId) =>
      acc | compiledPackages
        .getPackageDependencies(pkgId)
        .getOrElse(
          return Result.error(
            Error.Interpretation.Internal(
              NameOf.qualifiedNameOfCurrentFunc,
              s"INTERNAL ERROR: Missing dependencies of package $pkgId",
              None,
            )
          )
        )
    )
    Result.done(deps)
  }

  private lazy val enricher = refinement.Enricher(
    compiledPackages,
    loadPackage,
    addTypeInfo = true,
    addFieldNames = true,
    addTrailingNoneFields = true,
    forbidLocalContractIds = false,
    loggerFactory = loggerFactory,
  )

  private[engine] def checkAllowedDeps(
      deps: Set[PackageId],
      allowedLangVersions: Seq[language.LanguageVersion],
  ): Result[Unit] = {
    val disallowedPackages =
      deps.view
        .map(pkgId => (pkgId, compiledPackages.signatures(pkgId).languageVersion))
        .filterNot { case (pkgId, langVer) =>
          (
            (allowedLangVersions.contains(langVer) || stablePackageIds(pkgId))
          )
        }

    disallowedPackages.headOption match {
      case Some((pkgId, pkg)) =>
        Result.error(
          Error.Package.AllowedLanguageVersion(pkgId, pkg, allowedLangVersions)
        )
      case None =>
        Result.unit
    }
  }

  private[engine] def checkTransactionLimits(
      tx: SubmittedTransaction,
      metadata: Tx.Metadata,
      inputContracts: Map[ContractId, FatContractInstance],
  ): Result[Unit] = {
    val errors =
      TransactionValidator.validate(tx, metadata, inputContracts, config.transactionLimits)

    Result.assert(errors.isEmpty)(
      Error.Validation(Error.Validation.TransactionLimitExceeded(errors))
    )
  }

  private[this] def resolveNeedKey[R](
      gk: GlobalKey,
      n: Int,
      progression: NeedKeyProgression.CanContinue,
  )(
      resume: (
          Vector[(FatContractInstance, Hash.HashingMethod, Hash => Boolean)],
          NeedKeyProgression.HasStarted,
      ) => Result[R]
  ): Result[R] = {
    def wrapHasStarted(
        overflow: Vector[Result.Need.Key.Response.ContractEntry],
        callerProgression: NeedKeyProgression.HasStarted,
    ): NeedKeyProgression.HasStarted =
      if (overflow.nonEmpty)
        NeedKeyProgression.InProgress(
          Engine.BufferedKeyContracts(overflow, callerProgression)
        )
      else
        callerProgression match {
          case inProgress: NeedKeyProgression.InProgress =>
            NeedKeyProgression.InProgress(
              Engine.BufferedKeyContracts(Vector.empty, inProgress)
            )
          case NeedKeyProgression.Finished =>
            NeedKeyProgression.Finished
        }

    def resumeWithNeededEntries(
        entries: Vector[Result.Need.Key.Response.ContractEntry],
        callerHasStarted: NeedKeyProgression.HasStarted,
    ): Result[R] = {
      import cats.instances.either.*
      import cats.instances.vector.*
      import cats.syntax.traverse.*
      val (enginePage, engineRest) = entries.splitAt(n)
      enginePage.traverse {
        case Result.Need.Key.Response.AuthenticableFatContractInstance(
              contractInstance,
              expectedHashingMethod,
              idValidator,
            ) =>
          Right((contractInstance, expectedHashingMethod, idValidator))
        case Result.Need.Key.Response.UnsupportedContractIdVersion(coid) =>
          Left(interpretation.Error.UnsupportedContractId(coid))
      } match {
        case Left(err) => Result.error(Error.Interpretation.DamlException(err))
        case Right(sanitizedPage) =>
          resume(sanitizedPage, wrapHasStarted(engineRest, callerHasStarted))
      }
    }

    def askCaller(callerToken: NeedKeyProgression.CanContinue): Result[R] =
      for {
        response <- Result.needKey(gk, n, callerToken)
        result <- resumeWithNeededEntries(response.contracts, response.hasStarted)
      } yield result

    progression match {
      case NeedKeyProgression.InProgress(
            Engine.BufferedKeyContracts(overflow, callerProgression)
          ) =>
        if (overflow.nonEmpty) {
          // We have buffered contracts from a previous caller response.
          // Serve from the buffer without asking the caller.
          resumeWithNeededEntries(overflow, callerProgression)
        } else {
          // Empty buffer — unwrap the caller progression.
          callerProgression match {
            case callerCanContinue: NeedKeyProgression.CanContinue =>
              askCaller(callerCanContinue)
            case NeedKeyProgression.Finished =>
              resume(Vector.empty, NeedKeyProgression.Finished)
          }
        }
      case NeedKeyProgression.Unstarted =>
        // No buffer — ask the caller directly.
        askCaller(NeedKeyProgression.Unstarted)
      case NeedKeyProgression.InProgress(_) =>
        Result.error(
          Error.Interpretation.Internal(
            NameOf.qualifiedNameOfCurrentFunc,
            "Invalid NeedKeyProgression token",
            None,
          )
        )
    }
  }

  private[engine] def interpretLoop(
      machine: UpdateMachine,
      time: Time.Timestamp,
      submissionInfo: Option[Engine.SubmissionInfo] = None,
  )(implicit
      traceContext: TraceContext
  ): Result[(SubmittedTransaction, Tx.Metadata, Speedy.Metrics)] = {
    val abort = () => {
      machine.abort()
      Some(machine.transactionTrace(config.transactionTraceMaxLength))
    }

    def finish: Result[(SubmittedTransaction, Tx.Metadata, Speedy.Metrics)] =
      machine.finish match {
        case Right(
              UpdateMachine.Result(
                tx,
                inputContracts,
                _,
                nodeSeeds,
                globalKeyMapping,
                contractOrder,
                contractKeyMismatches,
              )
            ) =>
          deps(tx).flatMap { deps =>
            if (config.paranoid) {
              (for {
                // check the transaction can be serialized and deserialized
                encoded <- TransactionCoder
                  .encodeTransaction(tx)
                  .left
                  .map("transaction encoding fails: " + _)
                decoded <- TransactionCoder
                  .decodeTransaction(encoded)
                  .left
                  .map("transaction decoding fails: " + _)
                _ <- Either.cond(
                  tx == decoded,
                  (),
                  "transaction encoding/decoding is not idempotent",
                )
                // check that impoverishment is indempotent on engine output
                poor = refinement.Enricher.impoverish(tx)
                _ <- Either.cond(
                  tx == poor,
                  (),
                  "transaction impoverishment is not idempotent on engine output",
                )
                // check that impoverishment remove the data added by enrichement
                rich <- enricher
                  .enrichVersionedTransaction(tx)
                  .consume(Result.lookupHandler())
                  .left
                  .map("transaction enrichment fails: " + _)
                poor = refinement.Enricher.impoverish(rich)
                _ <- Either.cond(
                  tx == poor,
                  (),
                  "transaction enrichment/impoverishment is not idempotent",
                )
              } yield ()).fold(err => throw new java.lang.AssertionError(err), identity)
            }

            val meta = Tx.Metadata(
              submissionSeed = submissionInfo.map(_.submissionSeed),
              preparationTime = machine.preparationTime,
              usedPackages = deps,
              timeBoundaries = machine.getTimeBoundaries,
              nodeSeeds = nodeSeeds,
              globalKeyMapping = globalKeyMapping,
              contractOrder = contractOrder,
              contractKeyMismatches = contractKeyMismatches,
            )

            config.profileDir.foreach { dir =>
              val desc = Engine.profileDesc(tx)
              val profileBaseName = s"${meta.preparationTime}-$desc"
                .replaceAll("[/\\\\]", "_") // Avoid directory escape
              val profileFile = dir.resolve(s"$profileBaseName.json")
              machine.profile.name = profileBaseName
              machine.profile.writeSpeedscopeJson(profileFile)
            }
            val snapshotResult = config.snapshotDir.zip(submissionInfo).flatMap {
              case (
                    dir,
                    Engine
                      .SubmissionInfo(participantId, submissionSeed, transactionSeed, submitters),
                  ) =>
                // Ensure OSes don't complain about filename characters - e.g. ':'
                val snapshotFile =
                  dir.resolve(s"snapshot-${participantId.replaceAll("[^a-zA-Z0-9-_\\.]", "_")}.bin")
                val metricPlugins =
                  machine.metrics.totalCount(_.stepCount).toList.map { stepCount =>
                    Snapshot.MetricPlugin
                      .newBuilder()
                      .setName("StepCount")
                      .setTotal(stepCount)
                      .build()
                  } ++
                    machine.metrics.totalCount(_.txNodeCount).toList.map { txNodeCount =>
                      Snapshot.MetricPlugin
                        .newBuilder()
                        .setName("TxNodeCount")
                        .setTotal(txNodeCount)
                        .build()
                    } ++
                    machine.metrics.totalCount(_.fetchNodeCount).toList.map { fetchNodeCount =>
                      Snapshot.MetricPlugin
                        .newBuilder()
                        .setName("FetchNodeCount")
                        .setTotal(fetchNodeCount)
                        .build()
                    }
                SnapshotRecorder
                  .transactionEntry(
                    tx = tx,
                    participantId = participantId,
                    submitters = submitters,
                    ledgerTime = time,
                    preparationTime = meta.preparationTime,
                    submissionSeed = Some(submissionSeed),
                    transactionSeed = transactionSeed,
                    contractIdVersion = machine.contractIdVersion,
                    packageResolution = machine.packageResolution,
                    inputContracts = inputContracts,
                    keyLookups = globalKeyMapping,
                    usedPackages = deps,
                    interpretationConfig = machine.interpretationConfig,
                    metricPlugins = metricPlugins.toSeq,
                  )
                  .fold(
                    err => Some(("TransactionCoder.encodeTransaction", err)),
                    txEntry => {
                      SnapshotRecorder.append(snapshotFile, txEntry)
                      machine.metrics.reset()
                      None
                    },
                  )
            }

            snapshotResult match {
              case Some((loc, ValueCoder.EncodeError(errMsg))) =>
                Result.error(Error.Interpretation.Internal(loc, errMsg, None))

              case None =>
                for {
                  _ <- checkAllowedDeps(deps, machine.interpretationConfig.allowedLanguageVersions)
                  _ <-
                    if (machine.validating) Result.unit
                    else checkTransactionLimits(tx, meta, inputContracts)
                } yield (tx, meta, machine.metrics)
            }
          }
        case Left(err) =>
          handleError(
            err = err,
            compiledPackages = compiledPackages,
            machineLogger = machine.logger,
            iterationsBetweenInterruptions = machine.iterationsBetweenInterruptions,
            detailMsg = None,
          )
      }

    @scala.annotation.tailrec
    def loop: Result[(SubmittedTransaction, Tx.Metadata, Speedy.Metrics)] =
      machine.run() match {

        case SResultQuestion(question) =>
          question match {

            case Question.Update.NeedTime(callback) =>
              callback(time)
              loop

            case Question.Update.NeedPackage(pkgId, context, callback) =>
              for {
                pkgO <- Result.needPackage(pkgId)
                pkg <- pkgO match {
                  case Some(p) => Result.done(p)
                  case None => Result.error(Error.Package.MissingPackage(pkgId, context))
                }
                _ <- compiledPackages.addPackage(pkgId, pkg)
                _ = callback(compiledPackages)
                result <- interpretLoop(machine, time, submissionInfo)
              } yield result

            case Question.Update.NeedContract(coid, _, callback) =>
              for {
                contract <- Result.needContract(coid)
                (coinst, hashMethod, authenticator) = contract
                _ = callback(coinst, hashMethod, authenticator)
                result <- interpretLoop(machine, time, submissionInfo)
              } yield result

            case Question.Update.NeedKey(
                  gk,
                  n,
                  canContinue,
                  _,
                  callback,
                ) =>
              resolveNeedKey(gk, n, canContinue) { (page, hasStarted) =>
                callback(page, hasStarted)
                interpretLoop(machine, time, submissionInfo)
              }

            case Question.Update.NeedExternalCall(
                  extensionId,
                  functionId,
                  configHash,
                  input,
                  callback,
                ) =>
              for {
                result <- Result.needExternalCall(extensionId, functionId, configHash, input)
                speedyResult = result.left.map(e =>
                  Question.Update.NeedExternalCall.Error(e.message)
                )
                _ = callback(speedyResult)
                next <- interpretLoop(machine, time, submissionInfo)
              } yield next
          }

        case SResultInterruption =>
          for {
            _ <- Result.needInterruption(abort)
            result <- interpretLoop(machine, time, submissionInfo)
          } yield result

        case _: SResultFinal =>
          finish

        case SResultError(err) =>
          handleError(
            err = err,
            compiledPackages = compiledPackages,
            machineLogger = machine.logger,
            iterationsBetweenInterruptions = machine.iterationsBetweenInterruptions,
            detailMsg = Some(machine.transactionTrace(config.transactionTraceMaxLength)),
          )
      }

    loop
  }

  def clearPackages(): Unit = compiledPackages.clear()

  /** This function can be used to give a package to the engine pre-emptively, rather than having
    * the engine to ask about it through [[Result.Need.Package]].
    *
    * Returns a [[Result]] because the package might need another package to be loaded.
    */
  def preloadPackage(pkgId: PackageId, pkg: Package): Result[Unit] =
    compiledPackages.addPackage(pkgId, pkg)

  /** This method checks a Dar file is self-consistent (it contains all its dependencies and only
    * those dependencies), contains only well-formed packages (See Daml-LF spec for more details)
    * and uses only the allowed language versions (as described by the engine config). This is not
    * affected by [[com.digitalasset.daml.lf.engine.EngineConfig.packageValidation]] flag in
    * [config]. Package in [pkgIds] but not in [pkgs] are assumed to be preloaded.
    */
  def validateDar(dar: Dar[(PackageId, Package)]): Either[Error.Package.Error, Unit] = {
    val pkgIdDepGraph: Map[PackageId, Set[PackageId]] =
      dar.all.toMap.view.mapValues(_.imports.pkgIds).toMap
    val mainPackageId: PackageId = dar.main._1

    val mentioned = Graphs.transitiveClosure(pkgIdDepGraph, mainPackageId).diff(stablePackageIds)
    val included = pkgIdDepGraph.keys.toSet.diff(stablePackageIds)
    val darPackages = dar.all.toMap

    for {
      // first do Version check, copied as-is from validateDar pre-imports-rework
      _ <- darPackages
        .collectFirst {
          case (pkgId, pkg)
              if !stablePackageIds.contains(pkgId) && !config.allowedLanguageVersions
                .contains(pkg.languageVersion) =>
            Error.Package.AllowedLanguageVersion(
              pkgId,
              pkg.languageVersion,
              config.allowedLanguageVersions,
            )
        }
        .toLeft(())

      // meat of the package checks, to check if included = mentioned
      _ <- Either.cond(
        included == mentioned,
        (),
        // we set transitiveDependencies to Set.empty because our logic does not generate it anymore
        Error.Package.DarSelfConsistency(
          mainPackageId = mainPackageId,
          missingDependencies = mentioned.diff(included),
          extraDependencies = included.diff(mentioned),
        ),
      )

      // rest of copied check from validateDar pre-imports-rework
      pkgInterface = PackageInterface(darPackages)
      _ <- {
        darPackages.iterator
          // we trust already loaded packages
          .collect {
            case (pkgId, pkg) if !compiledPackages.contains(pkgId) =>
              Validation.checkPackage(pkgInterface, pkgId, pkg)
          }
          .collectFirst { case Left(err) => Error.Package.Validation(err) }
      }.toLeft(())
    } yield ()
  }

  /** Given a contract argument of the given template id, calculate the interface view of that API.
    */
  def computeInterfaceView(
      templateId: Identifier,
      argument: Value,
      interfaceId: Identifier,
  )(implicit traceContext: TraceContext): Result[Versioned[Value]] = {
    val logger = machineLogger(validating = true)
    @scala.annotation.nowarn("msg=dead code following this construct")
    def interpret(machine: PureMachine, abort: () => Option[String]): Result[SValue] =
      machine.run() match {
        case SResult.SResultInterruption =>
          for {
            _ <- Result.needInterruption(abort)
            result <- interpret(machine, abort)
          } yield result
        case SResultFinal(v) => Result.done(v)
        case SResultError(err) =>
          handleError(
            err = err,
            compiledPackages = compiledPackages,
            machineLogger = logger,
            iterationsBetweenInterruptions = config.iterationsBetweenInterruptions,
            detailMsg = None,
          )
        case SResultQuestion(nothing) => nothing: Nothing
      }
    for {
      expr <- preprocessor.preprocessInterfaceView(templateId, argument, interfaceId)
      sexpr <- runCompilerSafely(
        NameOf.qualifiedNameOfCurrentFunc,
        compiledPackages.compiler.unsafeCompileInterfaceView(expr),
      )
      machine = Machine.fromPureSExpr(
        compiledPackages,
        sexpr,
        logger,
        config.iterationsBetweenInterruptions,
      )
      r <- interpret(machine, () => { machine.abort(); None })
      view = r.toNormalizedValue
      version =
        if (Value.hasUint256(view)) SerializationVersion.minUint256
        else machine.assignSerializationVersion(hasKey = false)
    } yield Versioned(version, view)
  }

  private def machineLogger(validating: Boolean)(implicit traceContext: TraceContext) = {
    val loggingConfig =
      if (validating) config.validationPhaseLogging else config.submissionPhaseLogging
    MachineLogger(loggingConfig.enabled, loggingConfig.logLevel, loggingConfig.matching)
  }

  /** Computes the hash of a Create node. Used for producing fat contract instances after
    * absolutizing the contract IDs of a transaction produced by the engine.
    *
    * @param create
    *   the Create node for which the hash is computed
    * @param contractIdSubstitution
    *   a substitution for contract IDs to be applied by the engine to the create argument before
    *   hashing
    * @param hashingMethod
    *   the hashing method to use
    * @return
    *   a Result containing the computed hash. When [hashingMethod] is
    *   [[com.digitalasset.daml.lf.crypto.Hash.HashingMethod.TypedNormalForm]], returns a failed
    *   [[Result]] if [create] is ill-typed or if its package is unavailable.
    */
  def hashCreateNode(
      create: Node.Create,
      contractIdSubstitution: ContractId => ContractId,
      hashingMethod: Hash.HashingMethod,
  ): Result[Hash] = {
    import Engine.Syntax.*
    import Engine.mkInterpretationError

    val templateId = create.templateId
    val pkgId = templateId.packageId
    val createArg = create.arg.mapCid(contractIdSubstitution)
    val packageName = create.packageName

    def mkHashingError(msg: String): Error.Interpretation =
      mkInterpretationError(
        IError.ContractHashingError(create.coid, create.templateId, create.arg, msg)
      )

    hashingMethod match {
      case Hash.HashingMethod.Legacy =>
        Hash
          .hashContractInstance(templateId, createArg, packageName, upgradeFriendlyUnsafe = false)
          .left
          .map(mkHashingError)
          .toResult
      case Hash.HashingMethod.UpgradeFriendlyUnsafe =>
        Hash
          .hashContractInstance(templateId, createArg, packageName, upgradeFriendlyUnsafe = true)
          .left
          .map(mkHashingError)
          .toResult
      case Hash.HashingMethod.TypedNormalForm =>
        for {
          _ <-
            if (!compiledPackages.contains(pkgId))
              loadPackage(pkgId, language.Reference.Template(templateId.toRef))
            else Result.unit
          sValue <- new ValueTranslator(
            compiledPackages.pkgInterface,
            forbidLocalContractIds = true,
            forbidTrailingNones = true,
          )
            .translateValue(Ast.TTyCon(templateId), createArg)
            .left
            .map(error =>
              mkInterpretationError(
                IError.Upgrade(
                  IError.Upgrade.TranslationFailed(
                    Some(create.coid),
                    create.templateId,
                    create.templateId,
                    create.arg,
                    error,
                  )
                )
              )
            )
            .toResult
          hash <- SValueHash
            .hashContractInstance(packageName, templateId.qualifiedName, sValue)
            .left
            .map(error => mkHashingError(error.msg))
            .toResult
        } yield hash
    }
  }

  /** Validates [instance] against [targetPackageId] by performing the following checks:
    *   - Verifies that the argument type checks against the target package
    *   - Verifies that the ensures clause does not evaluate to false or throw
    *   - Checks that the metadata in the contract is consistent with that produced by the target
    *     package
    *   - Hashes the contract instance using the specified hashing method
    *   - Validates this hash using the provided [idValidator]
    *
    * @param instance
    *   the contract instance to validate
    * @param targetPackageId
    *   the target package id against which the instance is validated
    * @param contractIdSubstitution
    *   a substitution for contract IDs to be applied by the engine to the contract instance before
    *   validation
    * @param hashingMethod
    *   the hash type to use for validation
    * @param idValidator
    *   a function that checks whether a given hash is valid
    * @return
    *   a Result containing a [Right(())] on success and a [Left(_)] when validation fails. On other
    *   errors like missing packages or internal errors, a failed `Result` is returned.
    */
  def validateContractInstance(
      instance: FatContractInstance,
      targetPackageId: PackageId,
      contractIdSubstitution: ContractId => ContractId,
      hashingMethod: Hash.HashingMethod,
      idValidator: Hash => Boolean,
  )(implicit traceContext: TraceContext): Result[Either[IError, Unit]] = {
    val substitutedInstance = instance.mapCid(contractIdSubstitution)

    def internalError(msg: String): Result[Either[IError, Unit]] =
      Result.error(Error.Interpretation.Internal(NameOf.qualifiedNameOfCurrentFunc, msg, None))

    def interpret(
        machine: UpdateMachine,
        abort: () => Option[String],
    ): Result[Either[IError, Unit]] =
      machine.run() match {
        case SResult.SResultQuestion(question) =>
          question match {
            case Update.NeedContract(contractId, _, callback) =>
              if (contractId != substitutedInstance.contractId)
                internalError(
                  s"expected contract id ${substitutedInstance.contractId}, got $contractId"
                )
              else {
                discard(callback(substitutedInstance, hashingMethod, idValidator))
                interpret(machine, abort)
              }
            case Update.NeedPackage(pkgId, context, callback) =>
              for {
                pkgO <- Result.needPackage(pkgId)
                pkg <- pkgO match {
                  case Some(p) => Result.done(p)
                  case None => Result.error(Error.Package.MissingPackage(pkgId, context))
                }
                _ <- compiledPackages.addPackage(pkgId, pkg)
                _ = callback(compiledPackages)
                result <- interpret(machine, abort)
              } yield result
            case _ => internalError(s"unexpected question from speedy: $question")
          }
        case SResult.SResultFinal(_) =>
          Result.done(Right(()))
        case SResult.SResultError(error) =>
          error match {
            case SError.InterpretationError(error) =>
              Result.done(Left(error))
            case SError.UnhandledException(excp) =>
              computeFailureStatus(
                excp,
                compiledPackages = compiledPackages,
                machineLogger = machine.logger,
                iterationsBetweenInterruptions = machine.iterationsBetweenInterruptions,
                detailMsg = None,
              ).flatMap(err => Result.done(Left(err)))
            case crash: SError.Crash =>
              handleNotExceptionError(crash, None)
          }
        case SResult.SResultInterruption =>
          for {
            _ <- Result.needInterruption(abort)
            result <- interpret(machine, abort)
          } yield result
      }

    // TODO(#39443) remove the annotation
    @SuppressWarnings(Array("com.digitalasset.canton.EnforceVisibleForTesting"))
    val machine =
      Speedy.Machine.fromUpdateSExpr(
        compiledPackages = compiledPackages,
        transactionSeed = crypto.Hash.hashPrivateKey("ContractValidationImpl.validate"),
        updateSE = SEMakeClo(
          ArraySeq.empty,
          1,
          SBFetchTemplate(TypeConId(targetPackageId, substitutedInstance.templateId.qualifiedName))(
            SEValue(SContractId(substitutedInstance.contractId))
          ),
        ),
        committers = Set.empty,
        logger = machineLogger(validating = true),
      )

    interpret(machine, () => { machine.abort(); None })
  }
}

object Engine {

  type Packages = Map[PackageId, Package]

  private[engine] final case class SubmissionInfo(
      participantId: Ref.ParticipantId,
      submissionSeed: crypto.Hash,
      transactionSeed: crypto.Hash,
      submitters: Set[Ref.Party],
  )

  def initialSeeding(
      submissionSeed: crypto.Hash,
      participant: Ref.ParticipantId,
      preparationTime: Time.Timestamp,
  ): InitialSeeding =
    InitialSeeding.TransactionSeed(
      crypto.Hash.deriveTransactionSeed(submissionSeed, participant, preparationTime)
    )

  private def profileDesc(tx: VersionedTransaction): String =
    if (tx.roots.length == 1) {
      val makeDesc = (kind: String, tmpl: Ref.Identifier, extra: Option[String]) =>
        s"$kind:${tmpl.qualifiedName.name}${extra.map(extra => s":$extra").getOrElse("")}"
      tx.nodes.get(tx.roots(0)).toList.head match {
        case _: Node.Rollback => "rollback"
        case create: Node.Create => makeDesc("create", create.templateId, None)
        case exercise: Node.Exercise =>
          makeDesc("exercise", exercise.templateId, Some(exercise.choiceId))
        case fetch: Node.Fetch => makeDesc("fetch", fetch.templateId, None)
        case lookup: Node.QueryByKey => makeDesc("lookup", lookup.templateId, None)
      }
    } else {
      s"compound:${tx.roots.length}"
    }

  def DevConfig: EngineConfig =
    EngineConfig(allowedLanguageVersions = LanguageVersion.allLfVersions)
  def DevEngine(loggerFactory: NamedLoggerFactory): Engine = new Engine(DevConfig, loggerFactory)

  private def mkInterpretationError(error: IError) =
    Error.Interpretation(Error.Interpretation.DamlException(error), None)

  private final case class BufferedKeyContracts(
      overflow: Vector[Result.Need.Key.Response.ContractEntry],
      callerProgression: NeedKeyProgression.HasStarted,
  ) extends NeedKeyProgression.Token

  private object Syntax {
    implicit class EitherOps[A](val e: Either[Error, A]) extends AnyVal {
      def toResult: Result[A] = e.fold(Result.error(_), Result.done(_))
    }
  }

  private def handleNotExceptionError(
      err: SError.NotAnException,
      detailMsg: Option[String],
  ) =
    err match {
      case SError.InterpretationError(error) =>
        Result.error(Error.Interpretation.DamlException(error), detailMsg)
      case err @ SError.Crash(where, reason) =>
        Result.error(Error.Interpretation.Internal(where, reason, Some(err)))
    }

  private def handleError(
      err: SError,
      compiledPackages: CompiledPackages,
      machineLogger: MachineLogger,
      iterationsBetweenInterruptions: Long,
      detailMsg: Option[String],
  ): Result[Nothing] =
    err match {
      case err: SError.NotAnException => handleNotExceptionError(err, detailMsg)
      case SError.UnhandledException(excp) =>
        raiseFailureWithStatus(
          excp,
          compiledPackages = compiledPackages,
          machineLogger = machineLogger,
          iterationsBetweenInterruptions = iterationsBetweenInterruptions,
          detailMsg = detailMsg,
        )
    }

  private[engine] def computeFailureStatus(
      excp: SValue.SAny,
      compiledPackages: CompiledPackages,
      machineLogger: MachineLogger,
      iterationsBetweenInterruptions: Long,
      detailMsg: Option[String],
  ): Result[IError.FailureStatus] = {

    def illFormedException =
      Result.error(
        Error.Interpretation.Internal(
          NameOf.qualifiedNameOfCurrentFunc,
          "ill-formed exception",
          None,
        )
      )

    def makeFailureStatus(
        name: Ref.TypeConId,
        message: String,
    ) =
      Result.done(
        IError.FailureStatus(
          "UNHANDLED_EXCEPTION/" + name.qualifiedName.toString,
          Ast.FCInvalidGivenCurrentSystemStateOther.cantonCategoryId,
          message,
          Map(),
        )
      )

    excp match {
      case Speedy.SArithmeticError(msg) =>
        makeFailureStatus(Speedy.SArithmeticError.tyCon, msg)
      case SValue.SAny(Ast.TTyCon(excTyp), svalue) =>
        val machine = Speedy.Machine.fromPureSExpr(
          compiledPackages = compiledPackages,
          expr = SExpr.SEApp(SExpr.SEVal(SExpr.ExceptionMessageDefRef(excTyp)), ArraySeq(svalue)),
          logger = machineLogger,
          iterationsBetweenInterruptions = iterationsBetweenInterruptions,
          profile = new Profile,
        )

        @scala.annotation.nowarn("msg=dead code following this construct")
        def loop(): Result[IError.FailureStatus] =
          machine.run() match {
            case SResultFinal(result) =>
              result match {
                case SValue.SText(msg) =>
                  makeFailureStatus(excTyp, msg)
                case otherwise =>
                  Result.error(
                    Error.Interpretation.Internal(
                      NameOf.qualifiedNameOfCurrentFunc,
                      s"except a Text got ${otherwise.toUnnormalizedValue}",
                      None,
                    )
                  )
              }
            case SResultError(err) =>
              err match {
                case SError.UnhandledException(sAny) =>
                  sAny match {
                    case SValue.SAny(Ast.TTyCon(exceptionId), value) =>
                      makeFailureStatus(
                        excTyp,
                        s"<Failed to calculate message as ${exceptionId.qualifiedName.toString} was thrown during conversion>",
                      )
                    case _ =>
                      illFormedException
                  }
                case err: SError.NotAnException =>
                  handleNotExceptionError(err, detailMsg)
              }
            case SResult.SResultInterruption =>
              Result.needInterruption(() => detailMsg).flatMap(_ => loop())
            case SResultQuestion(nothing) =>
              nothing
          }

        loop()
      case _ =>
        illFormedException
    }
  }

  private[lf] def raiseFailureWithStatus(
      excp: SValue.SAny,
      compiledPackages: CompiledPackages,
      machineLogger: MachineLogger,
      iterationsBetweenInterruptions: Long,
      detailMsg: Option[String],
  ): Result[Nothing] =
    computeFailureStatus(
      excp,
      compiledPackages,
      machineLogger,
      iterationsBetweenInterruptions,
      detailMsg,
    ).flatMap(err => Result.error(Error.Interpretation.DamlException(err), detailMsg))
}
