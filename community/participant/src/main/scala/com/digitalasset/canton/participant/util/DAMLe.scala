// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.util

import cats.data.EitherT
import cats.syntax.either.*
import com.digitalasset.canton.data.{
  CantonTimestamp,
  ExternalCallKey,
  ExternalCallReplayData,
  LedgerTimeBoundaries,
}
import com.digitalasset.canton.interactive.InteractiveSubmissionEnricher
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.participant.protocol.EngineController.GetEngineAbortStatus
import com.digitalasset.canton.participant.store.ReplayContractLookup
import com.digitalasset.canton.participant.util.DAMLe.*
import com.digitalasset.canton.protocol.*
import com.digitalasset.canton.topology.ParticipantId
import com.digitalasset.canton.topology.client.TopologySnapshot
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.ContractValidator.ContractAuthenticatorFn
import com.digitalasset.canton.util.PackageConsumer.PackageResolver
import com.digitalasset.canton.util.Thereafter.syntax.*
import com.digitalasset.canton.{LfCommand, LfPackageId, LfPartyId}
import com.digitalasset.daml.lf.data.Ref.{PackageId, PackageName}
import com.digitalasset.daml.lf.data.{ImmArray, Ref}
import com.digitalasset.daml.lf.engine.{Enricher as _, *}
import com.digitalasset.daml.lf.interpretation
import com.digitalasset.daml.lf.interpretation.InterpretationConfig
import com.digitalasset.daml.lf.language.{Ast, LanguageVersion}
import com.digitalasset.daml.lf.transaction.{FatContractInstance, NeedKeyProgression}
import com.digitalasset.daml.lf.value.ContractIdVersion

import java.nio.file.Path
import scala.annotation.tailrec
import scala.concurrent.ExecutionContext
import scala.util.{Failure, Success}

object DAMLe {

  /** @param allUsedPackageIds
    *   All the packages used by the Daml Engine during reinterpretation: action node packages and
    *   all their direct and transitive dependencies
    * @param actionNodePackageIds
    *   Only the packages directly referenced by action nodes. This is a subset of
    *   `allUsedPackageIds`
    */
  final case class UsedPackages(
      allUsedPackageIds: Set[PackageId],
      actionNodePackageIds: Set[PackageId],
  )

  final case class ReInterpretationResult(
      transaction: LfVersionedTransaction,
      metadata: TransactionMetadata,
      usedPackages: UsedPackages,
      timeBoundaries: LedgerTimeBoundaries,
  )

  def newEngine(
      enableLfDev: Boolean,
      enableLfBeta: Boolean,
      enableStackTraces: Boolean,
      executionMode: interpretation.ExecutionMode = interpretation.ExecutionMode.UpdateMachine,
      profileDir: Option[Path] = None,
      snapshotDir: Option[Path] = None,
      iterationsBetweenInterruptions: Long =
        10000, // 10000 is the default value in the engine configuration,
      transactionLimits: interpretation.LimitConfig = interpretation.LimitConfig.Off,
      paranoidMode: Boolean,
      submissionPhaseLogging: EngineLoggingConfig,
      validationPhaseLogging: EngineLoggingConfig,
      loggerFactory: NamedLoggerFactory,
  ): Engine =
    new Engine(
      EngineConfig(
        allowedLanguageVersions = maxVersion(enableLfDev, enableLfBeta),
        // The package store contains only validated packages, so we can skip validation upon loading
        packageValidation = false,
        stackTraceMode = enableStackTraces,
        profileDir = profileDir,
        snapshotDir = snapshotDir,
        forbidLocalContractIds = true,
        transactionLimits = transactionLimits,
        iterationsBetweenInterruptions = iterationsBetweenInterruptions,
        paranoid = paranoidMode,
        submissionPhaseLogging = submissionPhaseLogging,
        validationPhaseLogging = validationPhaseLogging,
        executionMode = executionMode,
      ),
      loggerFactory,
    )

  private def maxVersion(enableLfDev: Boolean, enableLfBeta: Boolean) =
    if (enableLfDev) LanguageVersion.allLfVersions
    else if (enableLfBeta) LanguageVersion.earlyAccessLfVersions
    else LanguageVersion.stableLfVersions

  /** Resolves packages by [[com.digitalasset.daml.lf.data.Ref.PackageId]]. The returned packages
    * must have been validated so that [[com.digitalasset.daml.lf.engine.Engine]] can skip
    * validation.
    */
  private type Enricher[I, O] = I => TraceContext => EitherT[
    FutureUnlessShutdown,
    ReinterpretationError,
    O,
  ]
  type TransactionEnricher = Enricher[LfVersionedTransaction, LfVersionedTransaction]
  type ContractEnricher =
    Enricher[(FatContractInstance, Set[LfPackageId], Boolean), FatContractInstance]

  sealed trait ReinterpretationError extends PrettyPrintingFromCompanion

  final case class EngineError(cause: Error) extends ReinterpretationError {
    override def prettyCompanion: PrettyPrintingCompanion[EngineError] = EngineError
  }

  object EngineError extends PrettyPrintingCompanion[EngineError] {
    override protected val pretty: Pretty[EngineError] = adHocPrettyInstance
  }

  final case class EngineAborted(reason: String) extends ReinterpretationError {
    override def prettyCompanion: PrettyPrintingCompanion[EngineAborted] = EngineAborted
  }

  object EngineAborted extends PrettyPrintingCompanion[EngineAborted] {
    override protected val pretty: Pretty[EngineAborted] = prettyOfClass(
      param("reason", _.reason.doubleQuoted)
    )
  }

  final case class EnrichmentError(reason: String) extends ReinterpretationError {
    override def prettyCompanion: PrettyPrintingCompanion[EnrichmentError] = EnrichmentError
  }

  object EnrichmentError extends PrettyPrintingCompanion[EnrichmentError] {
    override protected val pretty: Pretty[EnrichmentError] = adHocPrettyInstance
  }

  final case class UnableToHashLegacyContractKey(packageId: LfPackageId)
      extends ReinterpretationError {
    override def prettyCompanion: PrettyPrintingCompanion[UnableToHashLegacyContractKey] =
      UnableToHashLegacyContractKey
  }

  object UnableToHashLegacyContractKey
      extends PrettyPrintingCompanion[UnableToHashLegacyContractKey] {
    override protected val pretty: Pretty[UnableToHashLegacyContractKey] = adHocPrettyInstance
  }

  final case class ExternalCallReplayMissing(
      key: ExternalCallKey
  ) extends ReinterpretationError {
    override def prettyCompanion: PrettyPrintingCompanion[ExternalCallReplayMissing] =
      ExternalCallReplayMissing
  }

  object ExternalCallReplayMissing extends PrettyPrintingCompanion[ExternalCallReplayMissing] {
    override protected val pretty: Pretty[ExternalCallReplayMissing] = prettyOfClass(
      param("key", _.key)
    )
  }

  trait HasReinterpret {
    def reinterpret(
        contracts: ReplayContractLookup,
        contractAuthenticator: ContractAuthenticatorFn,
        submitters: Set[LfPartyId],
        command: LfCommand,
        topologySnapshot: TopologySnapshot,
        ledgerTime: CantonTimestamp,
        preparationTime: CantonTimestamp,
        rootSeed: Option[LfHash],
        packageResolution: Map[Ref.PackageName, Ref.PackageId],
        expectFailure: Boolean,
        getEngineAbortStatus: GetEngineAbortStatus,
        externalCallReplayData: () => ExternalCallReplayData,
        enrichKeyUsingCreatingPackage: Boolean,
    )(implicit traceContext: TraceContext): EitherT[
      FutureUnlessShutdown,
      ReinterpretationError,
      ReInterpretationResult,
    ]
  }

  private final case class ContinuationToken(rest: Vector[FatContractInstance])
      extends NeedKeyProgression.Token

}

/** Represents a Daml runtime instance for interpreting commands. Provides an abstraction for the
  * Daml engine handling requests for contract instance lookup as well as in resolving packages. The
  * recommended execution context is to use a work stealing pool.
  *
  * @param resolvePackage
  *   A resolver for resolving packages
  * @param ec
  *   The execution context where Daml interpretation and validation are execution
  */
class DAMLe(
    participantId: ParticipantId,
    resolvePackage: PackageResolver,
    engine: Engine,
    interpretationConfig: InterpretationConfig,
    protected val loggerFactory: NamedLoggerFactory,
)(implicit ec: ExecutionContext)
    extends NamedLogging
    with HasReinterpret {

  import DAMLe.{EngineAborted, EngineError, ReinterpretationError}

  logger.debug(engine.info.show)(TraceContext.empty)

  // TODO(i21582) Because we do not hash suffixed CIDs, we need to disable validation of suffixed CIDs otherwise enrichment
  // will fail. Remove this when we hash and sign suffixed CIDs
  private lazy val engineForEnrichment = new Engine(
    engine.config.copy(forbidLocalContractIds = false),
    loggerFactory,
  )
  private lazy val interactiveSubmissionEnricher = new InteractiveSubmissionEnricher(
    engineForEnrichment,
    new PackageResolver {
      override protected def resolveInternal(
          packageId: PackageId
      )(implicit traceContext: TraceContext): FutureUnlessShutdown[Option[Ast.Package]] =
        resolvePackage
          .resolve(packageId, PackageResolver.ignoreMissingPackage)
          .thereafter {
            case Failure(ex) =>
              logger.error(s"Package resolution failed for [$packageId]", ex)
            case _ => ()
          }
    },
  )

  /** Enrich transaction values by re-hydrating record labels and identifiers
    */
  val enrichTransaction: TransactionEnricher = { transaction => implicit traceContext =>
    EitherT.liftF(interactiveSubmissionEnricher.enrichVersionedTransaction(transaction))
  }

  /** Enrich create node values by re-hydrating record labels and identifiers
    */
  val enrichContract: ContractEnricher = {
    case (createNode, targetPackageIds, enrichKeyUsingCreatingPackage) =>
      implicit traceContext =>
        interactiveSubmissionEnricher
          .enrichContract(createNode, targetPackageIds, enrichKeyUsingCreatingPackage)
          .leftFlatMap {
            case e: InteractiveSubmissionEnricher.GeneralEnrichmentError =>
              EitherT.leftT[FutureUnlessShutdown, FatContractInstance](
                EnrichmentError(e.message): ReinterpretationError
              )
            case e: InteractiveSubmissionEnricher.MissingLegacyKeyPackageError =>
              EitherT.leftT[FutureUnlessShutdown, FatContractInstance](
                UnableToHashLegacyContractKey(e.creatingPackageId): ReinterpretationError
              )
          }
  }

  override def reinterpret(
      contracts: ReplayContractLookup,
      contractAuthenticator: ContractAuthenticatorFn,
      submitters: Set[LfPartyId],
      command: LfCommand,
      topologySnapshot: TopologySnapshot,
      ledgerTime: CantonTimestamp,
      preparationTime: CantonTimestamp,
      rootSeed: Option[LfHash],
      packageResolution: Map[PackageName, PackageId],
      expectFailure: Boolean,
      getEngineAbortStatus: GetEngineAbortStatus,
      externalCallReplayData: () => ExternalCallReplayData,
      enrichKeyUsingCreatingPackage: Boolean,
  )(implicit traceContext: TraceContext): EitherT[
    FutureUnlessShutdown,
    ReinterpretationError,
    ReInterpretationResult,
  ] = {

    @SuppressWarnings(Array("org.wartremover.warts.PartialFunctionApply"))
    def peelAwayRootLevelRollbackNode(
        tx: LfVersionedTransaction
    ): Either[Error, LfVersionedTransaction] =
      if (!expectFailure) {
        Right(tx)
      } else {
        def err(msg: String): Left[Error, LfVersionedTransaction] =
          Left(
            Error.Interpretation(
              Error.Interpretation.Internal("engine.reinterpret", msg, None),
              transactionTrace = None,
            )
          )

        tx.roots.get(0).map(nid => nid -> tx.nodes(nid)) match {
          case Some((rootNid, LfNodeRollback(children))) =>
            children.toSeq match {
              case Seq(singleChildNodeId) =>
                tx.nodes(singleChildNodeId) match {
                  case _: LfActionNode =>
                    Right(
                      LfVersionedTransaction(
                        tx.version,
                        tx.nodes - rootNid,
                        ImmArray(singleChildNodeId),
                      )
                    )
                  case LfNodeRollback(_) =>
                    err(s"Root-level rollback node not expected to parent another rollback node")
                }
              case Seq() => err(s"Root-level rollback node not expected to have no child node")
              case multipleChildNodes =>
                err(
                  s"Root-level rollback node not expect to have more than one child, but found ${multipleChildNodes.length}"
                )
            }
          case nonRollbackNode =>
            err(
              s"Expected failure to be turned into a root rollback node, but encountered $nonRollbackNode"
            )
        }
      }

    val result = engine.reinterpret(
      submitters = submitters,
      command = command,
      nodeSeed = rootSeed,
      preparationTime = preparationTime.toLf,
      ledgerEffectiveTime = ledgerTime.toLf,
      packageResolution = packageResolution,
      contractIdVersion = ContractIdVersion.V1,
      interpretationConfig = interpretationConfig,
    )

    for {
      txWithMetadata <- EitherT(
        handleResult(
          topologySnapshot,
          ledgerTime,
          contracts,
          contractAuthenticator,
          result,
          getEngineAbortStatus,
          externalCallReplayData,
        )
      )
      (tx, metadata) = txWithMetadata

      peeledTxE = peelAwayRootLevelRollbackNode(tx).leftMap(EngineError.apply)
      txNoRootRollback <- EitherT.fromEither[FutureUnlessShutdown](
        peeledTxE: Either[ReinterpretationError, LfVersionedTransaction]
      )
    } yield {
      ReInterpretationResult(
        transaction = txNoRootRollback,
        metadata = TransactionMetadata.fromLf(ledgerTime, metadata),
        usedPackages = UsedPackages(
          actionNodePackageIds = tx.nodes.values.view
            .collect { case node: LfActionNode => node.packageIds }
            .flatten
            .toSet,
          allUsedPackageIds = metadata.usedPackages,
        ),
        timeBoundaries = LedgerTimeBoundaries(metadata.timeBoundaries),
      )
    }
  }

  private[this] def handleResult[A](
      topologySnapshot: TopologySnapshot,
      ledgerTime: CantonTimestamp,
      contractLookup: ReplayContractLookup,
      contractAuthenticator: ContractAuthenticatorFn,
      result: Result[A],
      getEngineAbortStatus: GetEngineAbortStatus,
      externalCallReplayData: () => ExternalCallReplayData,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Either[ReinterpretationError, A]] = {
    def handleExternalCall(
        externalCallKey: ExternalCallKey,
        resume: Either[Result.Need.ExternalCall.Error, String] => Result.Step[A],
    ): FutureUnlessShutdown[Either[ReinterpretationError, A]] =
      externalCallReplayData().outputFor(externalCallKey) match {
        case None =>
          FutureUnlessShutdown.pure(Left(ExternalCallReplayMissing(externalCallKey)))

        case Some(storedOutput) =>
          logger.debug(
            s"Replaying recorded external call result for extension=${externalCallKey.extensionId}, function=${externalCallKey.functionId}"
          )
          drive(resume(Right(storedOutput.toHexString)))
      }

    @tailrec
    def iterateOverInterrupts(step: Result.Step[A]): Either[EngineAborted, Result.Step[A]] =
      step match {
        case im: Result.Step.Impure[x, A] =>
          im.fx match {
            case Result.Need.Interruption(_) =>
              getEngineAbortStatus().reasonO match {
                case Some(reason) =>
                  logger.info(s"Aborting engine computation, reason = $reason")
                  Left(EngineAborted(reason))
                case None => iterateOverInterrupts(im.resume(()))
              }
            case _ => Right(step)
          }
        case _ => Right(step)
      }

    def drive(step: Result.Step[A]): FutureUnlessShutdown[Either[ReinterpretationError, A]] =
      step match {
        case Result.Step.Pure(completedResult) =>
          FutureUnlessShutdown.pure(Right(completedResult))

        case Result.Step.Error(err) => FutureUnlessShutdown.pure(Left(EngineError(err)))

        case im: Result.Step.Impure[x, A] =>
          im.fx match {
            case Result.Need.Package(packageId) =>
              resolvePackage
                .resolve(
                  packageId,
                  PackageResolver
                    .crashOnMissingPackage(topologySnapshot, participantId, ledgerTime),
                )
                .transformWithHandledAborted {
                  case Success(pkg) =>
                    drive(im.resume(pkg))
                  case Failure(ex) =>
                    logger.error(s"Package resolution failed for [$packageId]", ex)
                    FutureUnlessShutdown.failed(ex)
                }

            case Result.Need.Key(key, n, mbToken) =>
              val keyContracts = mbToken match {
                case NeedKeyProgression.Unstarted => contractLookup.lookupKey(key).toVector
                case NeedKeyProgression.InProgress(ContinuationToken(rest)) => rest
                case _ => throw new IllegalStateException("unexpected continuation token")
              }
              val (result, rest) = keyContracts.splitAt(n)
              val hasStarted: NeedKeyProgression.HasStarted =
                if (rest.nonEmpty) NeedKeyProgression.InProgress(ContinuationToken(rest))
                else NeedKeyProgression.Finished
              FutureUnlessShutdown
                .pure(result)
                .flatMap { r =>
                  val entries = r.map { contract =>
                    CantonContractIdVersion.extractCantonContractIdVersion(
                      contract.contractId
                    ) match {
                      case Right(version) =>
                        Result.Need.Key.Response.AuthenticableFatContractInstance(
                          contract,
                          version.contractHashingMethod,
                          hash => contractAuthenticator(contract, hash).isRight,
                        )
                      case Left(_) =>
                        Result.Need.Key.Response.UnsupportedContractIdVersion(
                          contract.contractId
                        )
                    }
                  }
                  drive(im.resume(Result.Need.Key.Response(entries, hasStarted)))
                }

            case Result.Need.Contract(acoid) =>
              val response: Result.Need.Contract.Response =
                CantonContractIdVersion.extractCantonContractIdVersion(acoid) match {
                  case Right(version) =>
                    contractLookup.lookupInst(acoid) match {
                      case Some(contract) =>
                        Result.Need.Contract.Found(
                          contract,
                          version.contractHashingMethod,
                          hash => contractAuthenticator(contract, hash).isRight,
                        )
                      case None => Result.Need.Contract.NotFound
                    }
                  case Left(_) =>
                    Result.Need.Contract.UnsupportedIdVersion
                }
              FutureUnlessShutdown
                .pure(response)
                .flatMap(r => drive(im.resume(r)))

            case Result.Need.Interruption(_) =>
              // Run the interruption loop asynchronously to avoid blocking the calling thread.
              // Using a `Future` as a trampoline also makes the recursive call to `drive` stack safe.
              FutureUnlessShutdown.pure(iterateOverInterrupts(im.resume(()))).flatMap {
                case Left(abort) => FutureUnlessShutdown.pure(Left(abort))
                case Right(next) => drive(next)
              }

            case Result.Need.Prefetch(_, _) =>
              // we do not need to prefetch here as Canton includes the keys as a static map in Phase 3
              drive(im.resume(()))

            case Result.Need.ExternalCall(extensionId, functionId, configHash, input) =>
              val externalCallKey = ExternalCallKey(
                extensionId,
                functionId,
                configHash,
                input,
              )
              handleExternalCall(externalCallKey, im.resume)
          }
      }

    drive(result.start)
  }

}
