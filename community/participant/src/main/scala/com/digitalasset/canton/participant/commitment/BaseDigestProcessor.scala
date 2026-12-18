// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.commitment

import cats.syntax.eq.*
import cats.syntax.functor.*
import cats.{Applicative, Functor}
import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.data.{CantonTimestamp, Offset}
import com.digitalasset.canton.discard.Implicits.*
import com.digitalasset.canton.health.HealthComponent
import com.digitalasset.canton.ledger.participant.state.InternalIndexService
import com.digitalasset.canton.lifecycle.UnlessShutdown.{AbortedDueToShutdown, Outcome}
import com.digitalasset.canton.lifecycle.{
  FutureUnlessShutdown,
  PromiseUnlessShutdown,
  UnlessShutdown,
}
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.logging.{ErrorLoggingContext, NamedLogging}
import com.digitalasset.canton.participant.commitment.BaseDigestProcessor.{
  CheckpointToBeWritten,
  ContractChange,
  ContractChangeBatch,
  NotCheckpointFence,
  ProcessingContext,
}
import com.digitalasset.canton.participant.commitment.DigestProcessorState.{
  Initial,
  Started,
  Starting,
  Stopped,
  Stopping,
}
import com.digitalasset.canton.participant.metrics.CommitmentMetrics
import com.digitalasset.canton.participant.store.AcsDigestStore
import com.digitalasset.canton.participant.store.AcsDigestStore.{Checkpoint, CheckpointType}
import com.digitalasset.canton.protocol.LfContractId
import com.digitalasset.canton.topology.client.TopologySnapshot
import com.digitalasset.canton.topology.{ParticipantId, SynchronizerId}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.Thereafter.syntax.ThereafterAsyncOps
import com.digitalasset.canton.util.{ErrorUtil, FutureUnlessShutdownUtil, TryUtil}
import com.digitalasset.canton.{LedgerParticipantId, LfPartyId, ReassignmentCounter}
import com.google.common.annotations.VisibleForTesting
import org.apache.pekko.stream.KillSwitch

import java.util.concurrent.atomic.AtomicReference
import scala.collection.immutable
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

trait BaseDigestProcessor extends NamedLogging {

  implicit protected val executionContext: ExecutionContext

  protected def timeouts: ProcessingTimeout

  def synchronizerId: SynchronizerId

  def thisParticipantId: ParticipantId
  def thisLfParticipantId: LedgerParticipantId = thisParticipantId.toLf

  protected def startPipelineInternal()(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[(KillSwitch, Future[Unit])]

  @VisibleForTesting
  private[canton] def metrics: CommitmentMetrics
  protected def acsDigestStore: AcsDigestStore

  def writeCheckpoint(checkpointToBeWritten: CheckpointToBeWritten)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Unit] =
    acsDigestStore.insertCheckpointTime(checkpointToBeWritten.toCheckpoint).map { _ =>
      metrics.checkpointWatermark.updateValue(checkpointToBeWritten.recordTimeInclusive.toMicros)
    }

  private val state: AtomicReference[DigestProcessorState] =
    new AtomicReference(Initial)

  // Needs to be lazy because of initialization order of `metrics` in implementations of BaseDigestProcessor.
  // This is not a problem, as the health of a component doesn't change often.
  private lazy val healthReporter: AcsCommitmentComponentHealthReporter =
    AcsCommitmentComponentHealthReporter(toString, metrics.digestProcessorHealth, loggerFactory)

  def health: HealthComponent = healthReporter.healthComponent

  private def reportHealth(state: DigestProcessorState)(implicit traceContext: TraceContext): Unit =
    healthReporter.reportHealth(state.health)

  def isStartingOrStarted: Boolean = state.get() match {
    case _: Starting | _: Started => true
    case Initial | _: Stopping | _: Stopped => false
  }

  def isStoppingOrStopped: Boolean = state.get() match {
    case _: Stopping | _: Stopped => true
    case _ => false
  }

  @VisibleForTesting
  private[commitment] def stateInternal: DigestProcessorState = state.get()

  /** @return
    *   a future that completes once the processing pipeline has started up. If the processor hasn't
    *   been started yet, or it has been
    *   [[com.digitalasset.canton.participant.commitment.DigestProcessorState.Stopped]], or is in
    *   the process of
    *   [[com.digitalasset.canton.participant.commitment.DigestProcessorState.Stopping]], the
    *   returned future is completed.
    */
  final def startingFuture: FutureUnlessShutdown[Unit] = state.get() match {
    case Initial => FutureUnlessShutdown.unit
    case Starting(startingComplete) => startingComplete.void
    case Started(_, _) => FutureUnlessShutdown.unit
    case Stopping(_) => FutureUnlessShutdown.unit
    case Stopped(_, startOutcome) => FutureUnlessShutdown(Future.fromTry(startOutcome))
  }

  /** @return
    *   a future that completes once the processing pipeline has completed. If the processor hasn't
    *   been started yet, the returned future is completed. If the processor has been stopped
    *   already, the returned future reflects the stop reason, i.e.
    *   [[com.digitalasset.canton.lifecycle.FutureUnlessShutdown.unit]] for an ordinary shutdown, or
    *   a failed [[com.digitalasset.canton.lifecycle.FutureUnlessShutdown]] if the processor was
    *   stopped with a failure.
    */
  final def completionFuture: FutureUnlessShutdown[Unit] =
    state.get() match {
      case Initial => FutureUnlessShutdown.unit
      case Starting(startingComplete) => startingComplete.flatMap(_.completionFuture)
      case Started(_, completionFuture) => completionFuture
      case Stopping(stoppingComplete) => stoppingComplete
      case Stopped(reason, _) => FutureUnlessShutdown.fromTry(reason)
    }

  final def startAsync()(implicit traceContext: TraceContext): Unit = {
    val startedPromise = PromiseUnlessShutdown.unsupervised[Started]()
    val starting = Starting(startedPromise.futureUS)
    if (state.compareAndSet(Initial, starting)) {
      reportHealth(starting)
      runPipeline(starting, startedPromise)
    }
  }

  final def start()(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = {
    startAsync()
    startingFuture
  }

  private def runPipeline(
      starting: Starting,
      startingCompleted: PromiseUnlessShutdown[Started],
  )(implicit traceContext: TraceContext): Unit = {
    val startedF = startPipelineInternal().thereafter {
      case Success(Outcome((ks, pipelineCompleted))) =>
        val completionPromise = PromiseUnlessShutdown.unsupervised[Unit]()
        val startedState = Started(ks, completionPromise.futureUS)

        if (state.compareAndSet(starting, startedState)) {
          reportHealth(startedState)
          // If the state was successfully set to `Started`,
          // try to update the state to `Stopped` upon completion of the pipeline.
          pipelineCompleted.onComplete { completionResult =>
            // The CAS is used to only update the state if the processor hasn't been explicitly stopped in the meantime.
            val stoppedState = Stopped(completionResult, TryUtil.unitUS)
            if (state.compareAndSet(startedState, stoppedState)) {
              reportHealth(stoppedState)
            }
          }
        }

        // `completionPromise` must be completed regardless of whether the state update was successful or not,
        // because `completionFuture` might have been called between setting the state to `Starting` and a call to `stop`.
        completionPromise
          .completeWithUS(FutureUnlessShutdown.outcomeF(pipelineCompleted))
          .discard

        // Similarly, `startingCompleted` must be completed with the `startedState` regardless of whether the state update was successful or not,
        // because `startingFuture` might have been called between setting the state to `Starting` and a call to `stop`.
        startingCompleted.outcome_(startedState)

      case Success(AbortedDueToShutdown) =>
        val stoppedState = Stopped(TryUtil.unit, Success(AbortedDueToShutdown))
        // if `startupPipelineInternal` was aborted due to shutdown,
        // try to set the processor's state to `Stopped`, since it hasn't started up successfully
        if (state.compareAndSet(starting, stoppedState)) {
          reportHealth(stoppedState)
        }
        startingCompleted.shutdown_()

      case Failure(ex) =>
        val failedState = Stopped(Failure(ex), Failure(ex))
        // startup of the processing pipeline failed, try to set the state to stopped
        if (state.compareAndSet(starting, failedState)) {
          reportHealth(failedState)
        }
        startingCompleted.failure(ex)
    }
    FutureUnlessShutdownUtil.doNotAwaitUnlessShutdown(
      startedF,
      s"Failed to start digest processor for $synchronizerId",
    )
  }

  final def stop()(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = {
    val stoppingCompletePromise = PromiseUnlessShutdown.unsupervised[Unit]()
    val stoppingState = Stopping(stoppingCompletePromise.futureUS)

    val prevState = state.getAndUpdate {
      case Initial => Stopped.success
      case Starting(_) | Started(_, _) => stoppingState
      case stoppingInProgress @ (Stopping(_) | Stopped(_, _)) => stoppingInProgress
    }

    prevState match {
      case Initial =>
        // nothing to do, the digest processor hasn't even been started yet, and it is considered stopped.
        reportHealth(Stopped.success)
        FutureUnlessShutdown.unit
      case Starting(startingComplete) =>
        reportHealth(stoppingState)
        stoppingCompletePromise
          .completeWithUS(
            startingComplete
              .flatMap { case Started(ks, completionFuture) =>
                ks.shutdown()
                completionFuture
              }
              .thereafter {
                case Success(_) =>
                  state.set(Stopped.success)
                  reportHealth(Stopped.success)
                case Failure(ex) =>
                  val failedStop = Stopped(Failure(ex), Failure(ex))
                  state.set(failedStop)
                  reportHealth(failedStop)
              }
          )
          .futureUS
      case Started(killSwitch, completionFuture) =>
        reportHealth(stoppingState)
        killSwitch.shutdown()
        stoppingCompletePromise
          .completeWithUS(
            completionFuture.thereafter {
              case Success(_) =>
                // a successful completion of the pipeline or AbortedDueToShutdown are both
                // considered safe states and lead to a successful `Stopped` state.
                state.set(Stopped.success)
                reportHealth(Stopped.success)
              case Failure(ex) =>
                val failedStop = Stopped(Failure(ex), TryUtil.unitUS)
                state.set(failedStop)
                reportHealth(failedStop)
            }
          )
          .futureUS

      case Stopping(stoppingComplete) =>
        // nothing to do, the processor is already being stopped
        stoppingComplete
      case Stopped(reason, _) =>
        // nothing to do, the processor was already stopped before
        FutureUnlessShutdown.fromTry(reason)
    }
  }

  /** Returns a mapping between parties and the participants to which they are fully onboarded (i.e.
    * onboarding flag is false).
    * @param topologySnapshot
    *   the topology snapshot for looking up the party hosting information
    * @param parties
    *   the parties for which to load the hosting participants
    * @return
    */
  protected def getOnboardedParticipantsOfParties(
      topologySnapshot: TopologySnapshot,
      parties: Set[LfPartyId],
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Map[LfPartyId, Set[LedgerParticipantId]]] =
    topologySnapshot
      .activeParticipantsOfPartiesWithInfoIgnoringFreeze(parties.toSeq)
      .map { partyIdToPartyInfoMap =>
        val onboardingCompleted = partyIdToPartyInfoMap.view
          .mapValues(info =>
            info.participants.view.collect {
              case (pid, attr) if !attr.onboarding => pid.toLf
            }.toSet
          )
          .toMap
        onboardingCompleted
      }

  protected def getContractChangeBatches(
      counterpartiesSet: Set[LfPartyId],
      activeContractsOfCounterparties: Seq[InternalIndexService.ActiveContract],
      topologySnapshot: TopologySnapshot,
      timepoint: Timepoint,
      enableAdditionalConsistencyChecks: Boolean,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[ProcessingContext[NotCheckpointFence[ContractChangeBatch]]] = {

    val stakeholdersOfContracts =
      activeContractsOfCounterparties.iterator.flatMap(_.stakeholders).toSet

    for {
      // get the map of (party -> Set of participants where it is onboarded)
      partyToParticipant <- getOnboardedParticipantsOfParties(
        topologySnapshot,
        stakeholdersOfContracts,
      )
    } yield {
      val contractChanges =
        activeContractsOfCounterparties.iterator.map { activeContractOfCounterparty =>
          // emit the classification update for all stakeholders of the current stakeholder batch
          // of the contract and their respective hosting participants.
          val counterpartyStakeholders =
            activeContractOfCounterparty.stakeholders.iterator
              .filter(counterpartiesSet.contains)
              .toSet

          val locallyHostedStakeholders =
            activeContractOfCounterparty.stakeholders.iterator.filter { sh =>
              partyToParticipant.getOrElse(sh, Set.empty).contains(thisLfParticipantId)
            }.toSeq

          ContractChange(
            counterpartyStakeholders,
            locallyHostedStakeholders,
            activeContractOfCounterparty.contractId,
            activeContractOfCounterparty.reassignmentCounter,
            isActivation = true,
          )
        }.toSeq

      val counterpartiesToParticipant = activeContractsOfCounterparties.iterator
        .flatMap(_.stakeholders)
        .distinct
        .filter(counterpartiesSet)
        .map(party => party -> partyToParticipant.getOrElse(party, Set.empty))
        .toMap

      ProcessingContext(
        timepoint,
        NotCheckpointFence(
          topologySnapshot,
          ContractChangeBatch.create(
            counterpartiesToParticipant,
            contractChanges,
            enableAdditionalConsistencyChecks,
          ),
        ),
      )
    }
  }

  override def toString: String = s"${getClass.getSimpleName}($synchronizerId)"
}

sealed trait DigestProcessorState extends Product with Serializable {
  def health: AcsCommitmentHealthState
}
object DigestProcessorState {

  case object Initial extends DigestProcessorState {
    override def health: AcsCommitmentHealthState =
      AcsCommitmentHealthState.NotInitialized
  }
  final case class Starting(startingComplete: FutureUnlessShutdown[Started])
      extends DigestProcessorState {
    override def health: AcsCommitmentHealthState = AcsCommitmentHealthState.Starting
  }
  final case class Started(killSwitch: KillSwitch, completionFuture: FutureUnlessShutdown[Unit])
      extends DigestProcessorState {
    override def health: AcsCommitmentHealthState = AcsCommitmentHealthState.Started
  }
  final case class Stopping(stoppingComplete: FutureUnlessShutdown[Unit])
      extends DigestProcessorState {
    override def health: AcsCommitmentHealthState = AcsCommitmentHealthState.Stopping
  }
  final case class Stopped(reason: Try[Unit], startOutcome: Try[UnlessShutdown[Unit]])
      extends DigestProcessorState {
    override def health: AcsCommitmentHealthState = (reason, startOutcome) match {
      case (Success(_), Success(_)) => AcsCommitmentHealthState.Stopped
      case (_, Failure(t)) => AcsCommitmentHealthState.failed(t)
      case (Failure(t), _) => AcsCommitmentHealthState.failed(t)
    }
  }
  object Stopped {
    val success: Stopped = Stopped(TryUtil.unit, TryUtil.unitUS)
  }
}

object BaseDigestProcessor {

  type Checkpointing_Input = ProcessingContext[InternalIndexService.AcsUpdate]
  type Checkpointing_Output = ProcessingContext[CheckpointFenceOr[InternalIndexService.AcsUpdate]]

  type Classifcation_Input = Checkpointing_Output
  type Classification_Output = ProcessingContext[CheckpointFenceOr[Classification]]

  type DigestAccumulator_Input = Classification_Output
  type DigestAccumulator_Output = CheckpointWritten

  /** Holds some data that we thread through the pipeline for a given input event.
    */
  final case class ProcessingContext[+T](
      timepoint: Timepoint,
      value: T,
  )(implicit val traceContext: TraceContext) {
    def offset: Offset = timepoint.offset
    def recordTime: CantonTimestamp = timepoint.recordTime

    def withValue[U](newValue: U): ProcessingContext[U] = copy(value = newValue)

    def map[U](f: T => U): ProcessingContext[U] = copy(value = f(value))

    def traverse[F[_], U](f: T => F[U])(implicit F: Functor[F]): F[ProcessingContext[U]] =
      F.map(f(value))(u => copy(value = u))
  }

  /** Data type to represent a checkpointing fence or some event to be processed. While this is
    * isomorphic to Either[Unit, A], the explicit type adds clarity.
    */
  sealed trait CheckpointFenceOr[+A] extends Product with Serializable {
    def map[B](f: A => B): CheckpointFenceOr[B] = this match {
      case fence: CheckpointFence => fence
      case NotCheckpointFence(topologySnapshot, value) =>
        NotCheckpointFence(topologySnapshot, f(value))
    }

    def getOption: Option[A] = this match {
      case _: CheckpointFence => None
      case NotCheckpointFence(_, x) => Some(x)
    }

    def traverse[F[_], B](f: A => F[B])(implicit F: Applicative[F]): F[CheckpointFenceOr[B]] =
      this match {
        case fence: CheckpointFence => F.pure(fence)
        case NotCheckpointFence(topologySnapshot, value) =>
          F.map(f(value))(b => NotCheckpointFence(topologySnapshot, b))
      }

    @VisibleForTesting
    private[commitment] def tryValue: A = this match {
      case _: CheckpointFence => throw new NoSuchElementException("CheckpointFence")
      case NotCheckpointFence(_, value) => value
    }

    @VisibleForTesting
    private[commitment] def toEither: Either[CheckpointType, A] = this match {
      case CheckpointFence(tpe) => Left(tpe)
      case NotCheckpointFence(_, value) => Right(value)
    }
  }
  final case class CheckpointFence(checkpointType: CheckpointType)
      extends CheckpointFenceOr[Nothing]

  final case class NotCheckpointFence[+A](topologySnapshot: TopologySnapshot, value: A)
      extends CheckpointFenceOr[A]
      with PrettyPrintingFromCompanion {
    def withValue[B](newValue: B): NotCheckpointFence[B] = copy(value = newValue)

    override def prettyCompanion: PrettyPrintingCompanion[NotCheckpointFence[Any]] =
      NotCheckpointFence
  }

  object NotCheckpointFence extends PrettyPrintingCompanion[NotCheckpointFence[Any]] {
    override protected val pretty: Pretty[NotCheckpointFence[Any]] =
      prettyOfClass(
        unnamedParam(c => prettyOfString[Any](_.toString).treeOf(c.value))
      )
  }

  /** The output of classification describes which digests need to be updated
    */
  sealed trait Classification extends Product with Serializable

  /** Defines which digests (party and participant) need to be updated with the hash of the
    * contract.
    * @param stakeholders
    *   the parties for which the digest needs to be updated with the hash of the contract and the
    *   locally hosted stakeholders.
    * @param locallyHostedStakeholders
    *   the stakeholders of the contract that are hosted by the processing participant. This
    *   collection does not contain duplicates.
    */
  final case class ContractChange(
      stakeholders: Set[LfPartyId],
      locallyHostedStakeholders: Seq[LfPartyId],
      cid: LfContractId,
      rc: ReassignmentCounter,
      isActivation: Boolean,
  )

  /** Data type for holding multiple
    * [[com.digitalasset.canton.participant.commitment.BaseDigestProcessor.ContractChange]]s.
    * @param partyHostings
    *   The participants hosting parties. All parties that are stakeholders of [[changes]], and only
    *   those parties, must have an entry in the map, even if the party is not hosted on any
    *   participant.
    * @param changes
    *   The contract changes for stakeholders mentioned in [[partyHostings]].
    */
  final case class ContractChangeBatch private (
      partyHostings: Map[LfPartyId, Set[LedgerParticipantId]],
      changes: immutable.Iterable[ContractChange],
  ) extends Classification

  object ContractChangeBatch {
    def create(
        partyHostings: Map[LfPartyId, Set[LedgerParticipantId]],
        changes: immutable.Iterable[ContractChange],
        enableConsistencyChecks: Boolean,
    )(implicit elc: ErrorLoggingContext): ContractChangeBatch = {
      if (enableConsistencyChecks) {
        val allStakeholders = changes.iterator.flatMap(_.stakeholders).toSet
        val hostedParties = partyHostings.keySet

        ErrorUtil.requireArgument(
          allStakeholders === hostedParties,
          s"""Not all stakeholders are hosted or not all hosted parties are stakeholders:
           |all stakeholders = $allStakeholders
           |hosted parties = $hostedParties
           |contract changes = $changes""".stripMargin,
        )
      }
      ContractChangeBatch(partyHostings, changes)
    }

    @VisibleForTesting
    def tryCreate(
        partyHostings: Map[LfPartyId, Set[LedgerParticipantId]],
        changes: ContractChange*
    )(implicit elc: ErrorLoggingContext): ContractChangeBatch =
      create(partyHostings, changes, enableConsistencyChecks = true)
  }

  sealed trait PartyTopologyChange extends Classification with PrettyPrintingFromCompanion {
    def party: LfPartyId
    def participant: LedgerParticipantId
  }

  /** When a party is being onboarded to a participant.
    */
  final case class PartyOnboardingToParticipant(
      override val party: LfPartyId,
      override val participant: LedgerParticipantId,
  ) extends PartyTopologyChange {
    override def prettyCompanion: PrettyPrintingCompanion[PartyOnboardingToParticipant] =
      PartyOnboardingToParticipant
  }

  object PartyOnboardingToParticipant
      extends PrettyPrintingCompanion[PartyOnboardingToParticipant] {
    override protected val pretty: Pretty[PartyOnboardingToParticipant] =
      prettyOfClass(
        param("party", _.party),
        param("participant", _.participant),
      )
  }

  sealed trait PartyHostingChange extends PartyTopologyChange

  /** When a party has been added to a participant.
    */
  final case class PartyAddedToParticipant(
      override val party: LfPartyId,
      override val participant: LedgerParticipantId,
  ) extends PartyHostingChange {
    override def prettyCompanion: PrettyPrintingCompanion[PartyAddedToParticipant] =
      PartyAddedToParticipant
  }

  object PartyAddedToParticipant extends PrettyPrintingCompanion[PartyAddedToParticipant] {
    override protected val pretty: Pretty[PartyAddedToParticipant] =
      prettyOfClass(
        param("party", _.party),
        param("participant", _.participant),
      )
  }

  /** When a party has been removed from a participant.
    */
  final case class PartyRemovedFromParticipant(
      override val party: LfPartyId,
      override val participant: LedgerParticipantId,
  ) extends PartyHostingChange {
    override def prettyCompanion: PrettyPrintingCompanion[PartyRemovedFromParticipant] =
      PartyRemovedFromParticipant
  }

  object PartyRemovedFromParticipant extends PrettyPrintingCompanion[PartyRemovedFromParticipant] {
    override protected val pretty: Pretty[PartyRemovedFromParticipant] =
      prettyOfClass(
        param("party", _.party),
        param("participant", _.participant),
      )
  }

  /** When a checkpoint has been written, meaning that all digests up the offset (inclusive) have
    * been persisted.
    */
  final case class CheckpointWritten(
      recordTimeInclusive: CantonTimestamp,
      offsetInclusive: Offset,
      checkpointType: CheckpointType,
  )

  /** Used to signal that a checkpoint should be written, because all digests up to and including
    * `offsetInclusive` have been persisted.
    */
  final case class CheckpointToBeWritten(
      recordTimeInclusive: CantonTimestamp,
      offsetInclusive: Offset,
      checkpointType: CheckpointType,
  ) {
    def toCheckpointWritten: CheckpointWritten =
      CheckpointWritten(
        recordTimeInclusive,
        offsetInclusive,
        checkpointType,
      )

    def toCheckpoint: Checkpoint = Checkpoint(
      offset = offsetInclusive,
      recordTime = recordTimeInclusive,
      checkpointType = checkpointType,
    )
  }

  object CheckpointToBeWritten {
    def apply(
        timepoint: Timepoint,
        checkpointType: CheckpointType,
    ): CheckpointToBeWritten = CheckpointToBeWritten(
      timepoint.recordTime,
      timepoint.offset,
      checkpointType,
    )
  }

  object CheckpointWritten {
    def apply(timepoint: Timepoint, tpe: CheckpointType): CheckpointWritten =
      CheckpointWritten(timepoint.recordTime, timepoint.offset, tpe)
  }

  /** Tracks changes to the hosting relationship per party.
    */
  class TopologyChangeTracker(
      private val deltas: Map[LfPartyId, Set[LedgerParticipantId] => Set[LedgerParticipantId]]
  ) {

    /** Returns a function that updates a party to participants map by adding the association from
      * the given party to the given participant.
      */
    def addPartyToParticipant(
        party: LfPartyId,
        participant: LedgerParticipantId,
    ): TopologyChangeTracker =
      new TopologyChangeTracker(
        deltas.updatedWith(party)(
          _.map(_.andThen(s => s + participant)).orElse(Some(s => s + participant))
        )
      )

    /** Returns a function that updates a party to participants map by removing the association from
      * the given party to the given participant.
      */
    def removePartyFromParticipant(
        party: LfPartyId,
        participant: LedgerParticipantId,
    ): TopologyChangeTracker = new TopologyChangeTracker(
      deltas.updatedWith(party)(
        _.map(_.andThen(s => s - participant)).orElse(Some(s => s - participant))
      )
    )

    def applyPendingTopologyChanges(
        map: Map[LfPartyId, Set[LedgerParticipantId]]
    ): Map[LfPartyId, Set[LedgerParticipantId]] =
      if (deltas.isEmpty) map
      else {
        map.view.map { case kv @ (party, participants) =>
          deltas.get(party).map(f => (party, f(participants))).getOrElse(kv)
        }.toMap
      }
  }

  object TopologyChangeTracker {
    val empty: TopologyChangeTracker = new TopologyChangeTracker(Map.empty)
  }
}
