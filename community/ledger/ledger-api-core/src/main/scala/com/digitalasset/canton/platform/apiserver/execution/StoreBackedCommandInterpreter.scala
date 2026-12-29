// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.apiserver.execution

import cats.syntax.all.*
import com.daml.metrics.{Timed, Tracked}
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.data.{CantonTimestamp, LedgerTimeBoundaries}
import com.digitalasset.canton.ledger.api
import com.digitalasset.canton.ledger.api.DisclosedContract
import com.digitalasset.canton.ledger.api.util.TimeProvider
import com.digitalasset.canton.ledger.participant.state
import com.digitalasset.canton.ledger.participant.state.index.ContractStore
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.logging.LoggingContextWithTrace.implicitExtractTraceContext
import com.digitalasset.canton.logging.{
  LoggingContextWithTrace,
  NamedLoggerFactory,
  NamedLogging,
  TracedLogger,
}
import com.digitalasset.canton.metrics.LedgerApiServerMetrics
import com.digitalasset.canton.platform.*
import com.digitalasset.canton.platform.apiserver.services.ErrorCause
import com.digitalasset.canton.platform.execution.{ExternalCallHandler, ExternalCallMode}
import com.digitalasset.canton.protocol.{
  CantonContractIdVersion,
  LfFatContractInst,
  LfInterpretationConfig,
}
import com.digitalasset.canton.time.NonNegativeFiniteDuration
import com.digitalasset.canton.topology.SynchronizerId
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.ContractValidator.ContractAuthenticatorFn
import com.digitalasset.canton.util.FutureInstances.*
import com.digitalasset.canton.util.MonadUtil
import com.digitalasset.canton.util.PackageConsumer.PackageResolver
import com.digitalasset.canton.util.Thereafter.syntax.*
import com.digitalasset.daml.lf.crypto
import com.digitalasset.daml.lf.data.{ImmArray, Ref, Time}
import com.digitalasset.daml.lf.engine.*
import com.digitalasset.daml.lf.transaction.{
  GlobalKey,
  NeedKeyProgression,
  Node,
  SubmittedTransaction,
  Transaction,
}
import com.digitalasset.daml.lf.value.ContractIdVersion

import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong
import scala.collection.View
import scala.concurrent.{ExecutionContext, Future}
import scala.util.chaining.scalaUtilChainingOps

private[apiserver] trait CommandInterpreter {

  def interpret(
      commands: api.Commands,
      interpretationConfig: LfInterpretationConfig,
      submissionSeed: crypto.Hash,
  )(implicit
      loggingContext: LoggingContextWithTrace,
      ec: ExecutionContext,
  ): FutureUnlessShutdown[Either[ErrorCause, CommandInterpretationResult]]
}

/** @param ec
  *   [[scala.concurrent.ExecutionContext]] that will be used for scheduling CPU-intensive
  *   computations performed by an [[com.digitalasset.daml.lf.engine.Engine]].
  */
final class StoreBackedCommandInterpreter(
    engine: Engine,
    participant: Ref.ParticipantId,
    packageResolver: PackageResolver,
    contractStore: ContractStore,
    metrics: LedgerApiServerMetrics,
    contractAuthenticator: ContractAuthenticatorFn,
    prefetchingRecursionLevel: PositiveInt,
    val loggerFactory: NamedLoggerFactory,
    dynParamGetter: DynamicSynchronizerParameterGetter,
    timeProvider: TimeProvider,
    externalCallHandler: ExternalCallHandler,
)(implicit
    ec: ExecutionContext
) extends CommandInterpreter
    with NamedLogging {

  import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*

  override def interpret(
      commands: api.Commands,
      interpretationConfig: LfInterpretationConfig,
      submissionSeed: crypto.Hash,
  )(implicit
      loggingContext: LoggingContextWithTrace,
      ec: ExecutionContext,
  ): FutureUnlessShutdown[Either[ErrorCause, CommandInterpretationResult]] = {
    val interpretationTimeNanos = new AtomicLong(0L)
    val start = System.nanoTime()
    for {
      ledgerTimeRecordTimeToleranceO <- dynParamGetter
        // TODO(i15313):
        // We should really pass the synchronizerId here, but it is not available within the ledger API for 2.x.
        .getLedgerTimeRecordTimeTolerance(None)
        .leftMap { error =>
          logger.info(
            s"Cannot retrieve ledgerTimeRecordTimeTolerance: $error. Command interpretation time will not be limited."
          )
        }
        .value
        .map(_.toOption)
      submissionResult <- submitToEngine(
        commands,
        interpretationConfig,
        submissionSeed,
        interpretationTimeNanos,
      )
      submission <- consume(
        commands.actAs,
        commands.readAs,
        submissionResult,
        commands.disclosedContracts,
        interpretationTimeNanos,
        commands.commands.ledgerEffectiveTime,
        ledgerTimeRecordTimeToleranceO,
      )

    } yield submission.flatMap { case (updateTx, meta) =>
      val interpretationTimeNanos = System.nanoTime() - start
      commandInterpretationResult(
        commands,
        submissionSeed,
        updateTx,
        meta,
        interpretationTimeNanos,
      )
    }
  }

  private def commandInterpretationResult(
      commands: api.Commands,
      submissionSeed: crypto.Hash,
      updateTx: SubmittedTransaction,
      meta: Transaction.Metadata,
      interpretationTimeNanos: Long,
  )(implicit
      tc: TraceContext
  ): Either[ErrorCause.DisclosedContractsSynchronizerIdMismatch, CommandInterpretationResult] = {

    val usedDisclosedContracts = {
      val inputContractIds = updateTx.inputContracts
      commands.disclosedContracts.filter(c =>
        inputContractIds.contains(c.fatContractInstance.contractId)
      )
    }

    StoreBackedCommandInterpreter
      .considerDisclosedContractsSynchronizerId(
        commands.synchronizerId,
        usedDisclosedContracts.map { disclosed =>
          disclosed.fatContractInstance.contractId -> disclosed.synchronizerIdO
        },
        logger,
      )
      .map { prescribedSynchronizerIdO =>
        CommandInterpretationResult(
          submitterInfo = state.SubmitterInfo(
            commands.actAs.toList,
            commands.readAs.toList,
            commands.userId,
            commands.commandId.unwrap,
            commands.deduplicationPeriod,
            commands.submissionId.map(_.unwrap),
            externallySignedSubmission = None,
            transactionHash = None,
            accountId = commands.accountId,
          ),
          optSynchronizerId = prescribedSynchronizerIdO,
          transactionMeta = state.TransactionMeta(
            commands.commands.ledgerEffectiveTime,
            commands.workflowId.map(_.unwrap),
            meta.preparationTime,
            submissionSeed,
            LedgerTimeBoundaries(meta.timeBoundaries),
            Some(meta.usedPackages),
            Some(meta.nodeSeeds),
            Some(
              updateTx.nodes
                .collect { case (nodeId, node: Node.Action) if node.byKey => nodeId }
                .to(ImmArray)
            ),
          ),
          transaction = updateTx,
          dependsOnLedgerTime = meta.dependsOnTime,
          interpretationTimeNanos = interpretationTimeNanos,
          processedDisclosedContracts = usedDisclosedContracts.map(_.fatContractInstance),
        )
      }
  }

  private def submitToEngine(
      commands: api.Commands,
      interpretationConfig: LfInterpretationConfig,
      submissionSeed: crypto.Hash,
      interpretationTimeNanos: AtomicLong,
  )(implicit
      loggingContext: LoggingContextWithTrace
  ): FutureUnlessShutdown[Result[(SubmittedTransaction, Transaction.Metadata)]] =
    Tracked.futureUS(
      metrics.execution.engineRunning,
      FutureUnlessShutdown.outcomeF(Future(trackSyncExecution(interpretationTimeNanos) {
        // The actAs and readAs parties are used for two kinds of checks by the ledger API server:
        // When looking up contracts during command interpretation, the engine should only see contracts
        // that are visible to at least one of the actAs or readAs parties. This visibility check is not part of the
        // Daml ledger model.
        // When checking Daml authorization rules, the engine verifies that the actAs parties are sufficient to
        // authorize the resulting transaction.
        val commitAuthorizers = commands.actAs
        engine.submit(
          packageMap = commands.packageMap,
          packagePreference = commands.packagePreferenceSet,
          submitters = commitAuthorizers,
          cmds = commands.commands,
          participantId = participant,
          submissionSeed = submissionSeed,
          prefetchKeys = commands.prefetchKeys,
          contractIdVersion = ContractIdVersion.V1,
          interpretationConfig = interpretationConfig,
        )
      })),
    )

  // TODO(#30398): add unit testing of the NUCK lookups (especially the intersection with explicit disclosure)
  private def consume[A](
      actAs: Set[Ref.Party],
      readAs: Set[Ref.Party],
      result: Result[A],
      disclosedContracts: ImmArray[DisclosedContract],
      interpretationTimeNanos: AtomicLong,
      ledgerEffectiveTime: Time.Timestamp,
      ledgerTimeRecordTimeToleranceO: Option[NonNegativeFiniteDuration],
  )(implicit
      loggingContext: LoggingContextWithTrace
  ): FutureUnlessShutdown[Either[ErrorCause, A]] = {
    import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.TimerOnShutdownSyntax
    val readers = actAs ++ readAs

    val lookupActiveContractTime = new AtomicLong(0L)
    val lookupActiveContractCount = new AtomicLong(0L)

    val lookupContractKeyTime = new AtomicLong(0L)
    val lookupContractKeyCount = new AtomicLong(0L)

    val disclosedContractsByKey: Map[GlobalKey, Vector[LfFatContractInst]] =
      disclosedContracts.foldLeft(Map.empty[GlobalKey, Vector[LfFatContractInst]]) {
        case (map, disclosedContract) =>
          disclosedContract.fatContractInstance.contractKeyWithMaintainers match {
            case Some(key) =>
              map.+(
                key.globalKey -> map
                  .getOrElse(key.globalKey, Vector.empty)
                  .appended(disclosedContract.fatContractInstance)
              )
            case None =>
              map
          }
      }

    val disclosedContractsById: Map[ContractId, LfFatContractInst] =
      disclosedContracts.iterator
        .map(c => c.fatContractInstance.contractId -> c.fatContractInstance)
        .toMap

    def disclosedOrStoreLookup(acoid: ContractId): FutureUnlessShutdown[Option[LfFatContractInst]] =
      disclosedContractsById.get(acoid) match {
        case Some(fatContract) => FutureUnlessShutdown.pure(Some(fatContract))
        case None => timedLookup(acoid)
      }

    def timedLookup(acoid: ContractId): FutureUnlessShutdown[Option[LfFatContractInst]] = {
      val start = System.nanoTime
      Timed
        .futureUS(
          metrics.execution.lookupActiveContract,
          FutureUnlessShutdown.outcomeF(contractStore.lookupActiveContract(readers, acoid)),
        )
        .map {
          _.tap { _ =>
            lookupActiveContractTime.addAndGet(System.nanoTime() - start)
            lookupActiveContractCount.incrementAndGet()
          }
        }
    }

    def disclosedOrStoreNKeyLookup(
        key: GlobalKey,
        limit: Int,
        progression: NeedKeyProgression.CanContinue,
    ): FutureUnlessShutdown[(Vector[LfFatContractInst], NeedKeyProgression.HasStarted)] =
      StoreBackedCommandInterpreter.disclosedOrStoreNKeyLookup(
        key = key,
        limit = limit,
        progression = progression,
        disclosedContracts = disclosedContractsByKey.getOrElse(key, Vector.empty),
        disclosedContractsById = disclosedContractsById,
        contractStore = contractStore,
        metrics = metrics,
        readers = readers,
        lookupContractKeyTime = lookupContractKeyTime,
        lookupContractKeyCount = lookupContractKeyCount,
      )

    def resolveStep(step: Result.Step[A]): FutureUnlessShutdown[Either[ErrorCause, A]] =
      step match {
        case Result.Step.Pure(r) => FutureUnlessShutdown.pure(Right(r))

        case Result.Step.Error(err) => FutureUnlessShutdown.pure(Left(ErrorCause.DamlLf(err)))

        case im: Result.Step.Impure[x, A] =>
          im.fx match {
            case Result.Need.Contract(acoid) =>
              (CantonContractIdVersion.extractCantonContractIdVersion(acoid) match {
                case Right(version) =>
                  disclosedOrStoreLookup(acoid).map[Result.Need.Contract.Response] {
                    case Some(contract) =>
                      Result.Need.Contract.Found(
                        contract,
                        version.contractHashingMethod,
                        hash => contractAuthenticator(contract, hash).isRight,
                      )
                    case None => Result.Need.Contract.NotFound
                  }

                case Left(_) =>
                  FutureUnlessShutdown.pure[Result.Need.Contract.Response](
                    Result.Need.Contract.UnsupportedIdVersion
                  )

              }).flatMap(response =>
                resolveStep(
                  Tracked.value(
                    metrics.execution.engineRunning,
                    trackSyncExecution(interpretationTimeNanos)(im.resume(response)),
                  )
                )
              )

            case Result.Need.Key(key, limit, continuationToken) =>
              disclosedOrStoreNKeyLookup(key, limit, continuationToken)
                .flatMap { case (fcis, token) =>
                  val entries: Vector[Result.Need.Key.Response.ContractEntry] = fcis.map { fci =>
                    CantonContractIdVersion.extractCantonContractIdVersion(fci.contractId) match {
                      case Right(version) =>
                        Result.Need.Key.Response.AuthenticableFatContractInstance(
                          fci,
                          version.contractHashingMethod,
                          hash => contractAuthenticator(fci, hash).isRight,
                        )
                      case Left(_) =>
                        Result.Need.Key.Response.UnsupportedContractIdVersion(fci.contractId)
                    }
                  }
                  resolveStep(
                    Tracked.value(
                      metrics.execution.engineRunning,
                      trackSyncExecution(interpretationTimeNanos)(
                        im.resume(Result.Need.Key.Response(entries, token))
                      ),
                    )
                  )
                }

            case Result.Need.Package(packageId) =>
              packageResolver
                .resolve(packageId, PackageResolver.ignoreMissingPackage)
                .flatMap { maybePackage =>
                  resolveStep(
                    Tracked.value(
                      metrics.execution.engineRunning,
                      trackSyncExecution(interpretationTimeNanos)(im.resume(maybePackage)),
                    )
                  )
                }

            case Result.Need.Interruption(abort) =>
              // We want to prevent the interpretation to run indefinitely and use all the resources.
              // For this purpose, we check the following condition:
              //
              //    Ledger Effective Time + skew > wall clock
              //
              // The skew is given by the dynamic synchronizer parameter `ledgerTimeRecordTimeTolerance`.
              //
              // As defined in the "Time on Daml Ledgers" chapter of the documentation, if this condition
              // is true, then the Record Time (assigned later on when the transaction is sequenced) is already
              // out of bounds, and the sequencer will reject the transaction. We can therefore abort the
              // interpretation and return an error to the application.

              // Using a `Future` as a trampoline to make the recursive call to `resolveStep` stack safe.
              def resume(): FutureUnlessShutdown[Either[ErrorCause, A]] =
                FutureUnlessShutdown
                  .outcomeF {
                    Future {
                      Tracked.value(
                        metrics.execution.engineRunning,
                        trackSyncExecution(interpretationTimeNanos)(im.resume(())),
                      )
                    }
                  }
                  .flatMap(resolveStep)

              ledgerTimeRecordTimeToleranceO match {
                // Fall back to not checking if the tolerance could not be retrieved
                case None => resume()

                case Some(ledgerTimeRecordTimeTolerance) =>
                  val currentTime = timeProvider.getCurrentTime

                  // A limit beyond the timestamp range cannot be exceeded
                  val limitExceeded = CantonTimestamp(ledgerEffectiveTime)
                    .safeAdd(ledgerTimeRecordTimeTolerance)
                    .exists(limit => currentTime.isAfter(limit.toInstant))

                  if (limitExceeded) {
                    val error: ErrorCause = ErrorCause
                      .InterpretationTimeExceeded(
                        ledgerEffectiveTime,
                        ledgerTimeRecordTimeTolerance,
                        abort(),
                      )
                    FutureUnlessShutdown.pure(Left(error))
                  } else resume()
              }

            case Result.Need.Prefetch(coids, keys) =>
              // Trigger loading through the state cache and the batch aggregator.
              // Loading of contracts is a multi-stage process.
              // - start with N items
              // - trigger a single load in contractStore (1:1)
              // - visit the mutableStateCache which will use the read through lookup
              // - the read through lookup will ask the contract reader
              // - the contract reader will ask the batchLoader
              // - the batch loader will put independent requests together into db batches and respond
              val disclosedCids = disclosedContractsById.keySet
              val initialCids = coids.toSet.diff(disclosedCids)
              // load all contracts

              // The lookups are deliberately unbounded: they must be issued concurrently so that
              // the batch loader (see above) can combine them into few DB queries, which in turn
              // bounds the DB load. The number of contract ids and keys is chosen by the engine and
              // is not capped here.
              val loadContractsF = for {
                contractsById <- MonadUtil
                  .parTraverseUnbounded(initialCids.toSeq)(contractStore.lookupContractState(_))
                  .map(_.flatMap(_.toContractOption.toList))
                contractsByKey <- MonadUtil
                  .parTraverseUnbounded(keys.toSeq) { case (key, limit) =>
                    contractStore.lookupContractKey(Set.empty, key, None, limit)
                  }
                  .map(_.flatMap(_.contracts))
                contracts = contractsById ++ contractsByKey
                res <- recursiveLoad(
                  prefetchingRecursionLevel.value - 1,
                  disclosedCids,
                  contracts,
                )
              } yield res

              FutureUnlessShutdown
                .outcomeF(loadContractsF)
                .flatMap(_ => resolveStep(im.resume(())))

            case Result.Need.ExternalCall(extensionId, functionId, configHash, input) =>
              externalCallHandler
                .handleExternalCall(
                  extensionId,
                  functionId,
                  configHash,
                  input,
                  ExternalCallMode.Submission,
                )
                .flatMap { result =>
                  resolveStep(
                    Tracked.value(
                      metrics.execution.engineRunning,
                      trackSyncExecution(interpretationTimeNanos)(im.resume(result)),
                    )
                  )
                }
          }
      }

    resolveStep(result.start).thereafter { _ =>
      metrics.execution.lookupActiveContractPerExecution
        .update(lookupActiveContractTime.get(), TimeUnit.NANOSECONDS)
      metrics.execution.lookupActiveContractCountPerExecution
        .update(lookupActiveContractCount.get)
      metrics.execution.lookupContractKeyPerExecution
        .update(lookupContractKeyTime.get(), TimeUnit.NANOSECONDS)
      metrics.execution.lookupContractKeyCountPerExecution
        .update(lookupContractKeyCount.get())
      metrics.execution.engine
        .update(interpretationTimeNanos.get(), TimeUnit.NANOSECONDS)
    }
  }

  /** recursively prefetch contract ids up to a certain level */
  private def recursiveLoad(
      depth: Int,
      loaded: Set[ContractId],
      justLoaded: Seq[LfFatContractInst],
  )(implicit
      loggingContext: LoggingContextWithTrace
  ): Future[Set[ContractId]] =
    if (justLoaded.isEmpty || depth <= 0) {
      Future.successful(loaded)
    } else {
      val found =
        justLoaded.foldLeft(Set.empty[ContractId])((acc, contract) => contract.collectCids(acc))
      val fresh = found -- loaded
      // Unbounded for the same reason as in `resolveStep`: concurrent lookups let the batch
      // loader combine them into few DB queries.
      MonadUtil
        .parTraverseUnbounded(fresh.toSeq)(contractStore.lookupContractState)
        .map(_.flatMap(_.toContractOption.toList))
        .flatMap(recursiveLoad(depth - 1, loaded ++ fresh, _))
    }

  private def trackSyncExecution[T](atomicNano: AtomicLong)(computation: => T): T = {
    val start = System.nanoTime()
    val result = computation
    atomicNano.addAndGet(System.nanoTime() - start)
    result
  }

}

object StoreBackedCommandInterpreter {

  sealed trait StoreNeedKeyContinuationToken extends NeedKeyProgression.Token
  object StoreNeedKeyContinuationToken {
    final case class ContinueDisclosed(usedFromDisclosed: Int) extends StoreNeedKeyContinuationToken
    final case class ContinueFromStore(token: Option[Long]) extends StoreNeedKeyContinuationToken
  }

  def disclosedOrStoreNKeyLookup(
      key: GlobalKey,
      limit: Int,
      progression: NeedKeyProgression.CanContinue,
      disclosedContracts: Vector[LfFatContractInst],
      disclosedContractsById: Map[ContractId, LfFatContractInst],
      contractStore: ContractStore,
      metrics: LedgerApiServerMetrics,
      readers: Set[Ref.Party],
      lookupContractKeyTime: AtomicLong,
      lookupContractKeyCount: AtomicLong,
  )(implicit
      ec: ExecutionContext,
      loggingContext: LoggingContextWithTrace,
  ): FutureUnlessShutdown[(Vector[LfFatContractInst], NeedKeyProgression.HasStarted)] = {
    def storeLookup(
        key: GlobalKey,
        limit: Int,
        token: StoreNeedKeyContinuationToken.ContinueFromStore,
    ): FutureUnlessShutdown[(Vector[LfFatContractInst], NeedKeyProgression.HasStarted)] =
      timedNKeyLookup(
        key,
        limit,
        token,
        contractStore = contractStore,
        metrics = metrics,
        readers = readers,
        lookupContractKeyTime = lookupContractKeyTime,
        lookupContractKeyCount = lookupContractKeyCount,
      )

    val token = progression match {
      case NeedKeyProgression.Unstarted => StoreNeedKeyContinuationToken.ContinueDisclosed(0)
      case NeedKeyProgression.InProgress(t: StoreNeedKeyContinuationToken) => t
      case NeedKeyProgression.InProgress(invalidToken) =>
        throw new IllegalArgumentException(s"Invalid token provided $invalidToken")
    }
    def filterNotDisclosedAndPrepend(prefix: Vector[LfFatContractInst])(
        result: (Vector[LfFatContractInst], NeedKeyProgression.HasStarted)
    ): (Vector[LfFatContractInst], NeedKeyProgression.HasStarted) = {
      val (contracts, hasStarted) = result
      val contractsNotDisclosed =
        contracts.filterNot(contract => disclosedContractsById.contains(contract.contractId))
      (prefix ++ contractsNotDisclosed, hasStarted)
    }

    token match {
      case StoreNeedKeyContinuationToken.ContinueDisclosed(usedFromDisclosed) =>
        val (fromDisclosed, remainingFromDisclosed) =
          disclosedContracts.drop(usedFromDisclosed).splitAt(limit)
        if (remainingFromDisclosed.nonEmpty) {
          FutureUnlessShutdown.pure(
            fromDisclosed -> NeedKeyProgression.InProgress(
              StoreNeedKeyContinuationToken.ContinueDisclosed(usedFromDisclosed + limit)
            )
          )
        } else {
          storeLookup(
            key,
            limit - fromDisclosed.size,
            StoreNeedKeyContinuationToken.ContinueFromStore(None),
          ).map(filterNotDisclosedAndPrepend(fromDisclosed))
        }

      case storeToken: StoreNeedKeyContinuationToken.ContinueFromStore =>
        storeLookup(
          key,
          limit,
          storeToken,
        ).map(filterNotDisclosedAndPrepend(Vector.empty))
    }
  }

  def timedNKeyLookup(
      key: GlobalKey,
      limit: Int,
      continuationToken: StoreNeedKeyContinuationToken.ContinueFromStore,
      contractStore: ContractStore,
      metrics: LedgerApiServerMetrics,
      readers: Set[Ref.Party],
      lookupContractKeyTime: AtomicLong,
      lookupContractKeyCount: AtomicLong,
  )(implicit
      executionContext: ExecutionContext,
      loggingContext: LoggingContextWithTrace,
  ): FutureUnlessShutdown[(Vector[LfFatContractInst], NeedKeyProgression.HasStarted)] = {
    import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.TimerOnShutdownSyntax

    if (limit <= 0)
      FutureUnlessShutdown.pure(
        Vector.empty -> NeedKeyProgression.InProgress(
          StoreNeedKeyContinuationToken.ContinueFromStore(None)
        )
      )
    else {
      val start = System.nanoTime
      Timed
        .futureUS(
          metrics.execution.lookupNContractKey,
          FutureUnlessShutdown.outcomeF(
            contractStore
              .lookupContractKey(
                readers = readers,
                key = key,
                pageToken = continuationToken.token,
                limit = limit,
              )
              .map(contractKeyPage =>
                (
                  contractKeyPage.contracts,
                  contractKeyPage.nextPageToken.fold[NeedKeyProgression.HasStarted](
                    NeedKeyProgression.Finished
                  )(token =>
                    NeedKeyProgression.InProgress(
                      StoreNeedKeyContinuationToken.ContinueFromStore(Some(token))
                    )
                  ),
                )
              )
          ),
        )
        .map {
          _.tap { _ =>
            lookupContractKeyTime.addAndGet(System.nanoTime() - start)
            lookupContractKeyCount.incrementAndGet()
          }
        }
    }
  }

  def considerDisclosedContractsSynchronizerId(
      prescribedSynchronizerIdO: Option[SynchronizerId],
      disclosedContractsUsedInInterpretation: ImmArray[(ContractId, Option[SynchronizerId])],
      logger: TracedLogger,
  )(implicit
      tc: TraceContext
  ): Either[ErrorCause.DisclosedContractsSynchronizerIdMismatch, Option[SynchronizerId]] = {
    val disclosedContractsSynchronizerIds: View[(ContractId, SynchronizerId)] =
      disclosedContractsUsedInInterpretation.toSeq.view.collect {
        case (contractId, Some(synchronizerId)) => contractId -> synchronizerId
      }

    val synchronizerIdsOfDisclosedContracts = disclosedContractsSynchronizerIds.map(_._2).toSet
    if (synchronizerIdsOfDisclosedContracts.sizeIs > 1) {
      // Reject on diverging synchronizer ids for used disclosed contracts
      Left(
        ErrorCause.DisclosedContractsSynchronizerIdsMismatch(
          disclosedContractsSynchronizerIds.toMap
        )
      )
    } else
      disclosedContractsSynchronizerIds.headOption match {
        case None =>
          // If no disclosed contracts with a specified synchronizer id, use the prescribed one (if specified)
          Right(prescribedSynchronizerIdO)
        case Some((_, synchronizerIdOfDisclosedContracts)) =>
          prescribedSynchronizerIdO
            .map {
              // Both prescribed and from disclosed contracts synchronizer id - check for equality
              case prescribed if synchronizerIdOfDisclosedContracts == prescribed =>
                Right(Some(prescribed))
              case mismatchingPrescribed =>
                Left(
                  ErrorCause.PrescribedSynchronizerIdMismatch(
                    disclosedContractIds = disclosedContractsSynchronizerIds.map(_._1).toSet,
                    synchronizerIdOfDisclosedContracts = synchronizerIdOfDisclosedContracts,
                    commandsSynchronizerId = mismatchingPrescribed,
                  )
                )
            }
            // If the prescribed synchronizer id is not specified, use the synchronizer id of the disclosed contracts
            .getOrElse {
              logger.debug(
                s"Using the synchronizer id ($synchronizerIdOfDisclosedContracts) of the disclosed contracts used in command interpretation (${disclosedContractsSynchronizerIds
                    .map(_._1)
                    .mkString("[", ",", "]")}) as the prescribed synchronizer id."
              )
              Right(Some(synchronizerIdOfDisclosedContracts))
            }
      }
  }
}
