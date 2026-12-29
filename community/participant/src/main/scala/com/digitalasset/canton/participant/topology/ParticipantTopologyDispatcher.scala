// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.topology

import cats.data.EitherT
import cats.syntax.either.*
import cats.syntax.eq.*
import com.daml.nameof.NameOf.functionFullName
import com.digitalasset.canton.SynchronizerAlias
import com.digitalasset.canton.common.sequencer.{
  SequencerBasedRegisterTopologyTransactionHandle,
  SequencerConnectClient,
}
import com.digitalasset.canton.concurrent.{FutureSupervisor, HasFutureSupervision}
import com.digitalasset.canton.config.{LocalNodeConfig, ProcessingTimeout, TopologyConfig}
import com.digitalasset.canton.crypto.{Crypto, SynchronizerCrypto}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.health.admin.data.TopologyQueueStatus
import com.digitalasset.canton.lifecycle.*
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.participant.store.SyncPersistentState
import com.digitalasset.canton.participant.sync.SyncPersistentStateManager
import com.digitalasset.canton.participant.synchronizer.SynchronizerRegistryError
import com.digitalasset.canton.sequencing.client.SequencerClient
import com.digitalasset.canton.time.{Clock, SynchronizerTimeTracker}
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.client.SynchronizerTopologyClientWithInit
import com.digitalasset.canton.topology.store.{TopologyStore, TopologyStoreId}
import com.digitalasset.canton.topology.transaction.*
import com.digitalasset.canton.topology.transaction.SignedTopologyTransaction.GenericSignedTopologyTransaction
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.*
import com.digitalasset.canton.util.Thereafter.syntax.*
import com.digitalasset.canton.version.ParticipantProtocolFeatureFlags
import com.digitalasset.nonempty.NonEmpty

import scala.collection.concurrent.TrieMap
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, ExecutionContextExecutor}

trait ParticipantTopologyDispatcherHandle {

  /** Signal synchronizer connection such that we resume topology transaction dispatching
    *
    * When connecting / reconnecting to a synchronizer, we will first attempt to push out all
    * pending topology transactions until we have caught up with the authorized store.
    *
    * This will guarantee that all parties known on this participant are active once the
    * synchronizer is marked as ready to process transactions.
    */
  def synchronizerConnected()(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SynchronizerRegistryError, Unit]

}

// Not final because of testing / mocking
class ParticipantTopologyDispatcher(
    val manager: AuthorizedTopologyManager,
    participantId: ParticipantId,
    state: SyncPersistentStateManager,
    topologyManagerLookup: PhysicalSynchronizerId => Option[SynchronizerTopologyManager],
    topologyConfig: TopologyConfig,
    crypto: Crypto,
    clock: Clock,
    config: LocalNodeConfig,
    override protected val timeouts: ProcessingTimeout,
    override protected val futureSupervisor: FutureSupervisor,
    val loggerFactory: NamedLoggerFactory,
)(implicit override protected val executionContext: ExecutionContext)
    extends NamedLogging
    with FlagCloseable
    with HasFutureSupervision {

  /** map of active synchronizer outboxes, i.e. where we are connected and actively try to push
    * topology state onto the synchronizers
    */
  private[topology] val synchronizers =
    new TrieMap[PhysicalSynchronizerId, NonEmpty[Seq[SynchronizerOutbox]]]()

  def queueStatus: TopologyQueueStatus = {
    val (dispatcher, clients) = synchronizers.values.foldLeft((0, 0)) {
      case ((disp, clts), outbox) =>
        (
          disp + outbox.map(_.queueSize).sum,
          clts + outbox.map(_.targetClient.numPendingChanges).sum,
        )
    }
    TopologyQueueStatus(
      manager = managerQueueSize,
      dispatcher = dispatcher,
      clients = clients,
    )
  }

  def synchronizerDisconnected(
      synchronizerId: PhysicalSynchronizerId
  )(implicit traceContext: TraceContext): Unit =
    synchronizers.remove(synchronizerId) match {
      case Some(outboxes) =>
        LifeCycle.close(outboxes)(logger)
      case None =>
        logger.debug(s"Topology pusher already disconnected from $synchronizerId")
    }

  def awaitIdle(synchronizerId: PhysicalSynchronizerId, timeout: Duration)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SynchronizerRegistryError, Boolean] =
    synchronizers
      .get(synchronizerId)
      .fold(
        EitherT.leftT[FutureUnlessShutdown, Boolean](
          SynchronizerRegistryError.SynchronizerRegistryInternalError
            .InvalidState(
              "Can not await idle without the synchronizer being connected"
            ): SynchronizerRegistryError
        )
      )(x =>
        EitherT.right[SynchronizerRegistryError](
          // Unbounded: these are the outboxes of a single synchronizer, which are few, and the
          // waits must overlap.
          MonadUtil.parTraverseUnbounded(x.forgetNE)(_.awaitIdle(timeout)).map(_.forall(identity))
        )
      )

  private def getState(synchronizerId: PhysicalSynchronizerId)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SynchronizerRegistryError, SyncPersistentState] =
    EitherT
      .fromEither[FutureUnlessShutdown](
        state
          .get(synchronizerId)
          .toRight(
            SynchronizerRegistryError.SynchronizerRegistryInternalError
              .InvalidState("No persistent state for synchronizer")
          )
      )

  private def managerQueueSize: Int =
    manager.queueSize + synchronizers.keys.flatMap(topologyManagerLookup).map(_.queueSize).sum

  // connect to manager
  manager.addObserver(new TopologyManagerObserver {
    override def addedNewTransactions(
        timestamp: CantonTimestamp,
        transactions: Seq[SignedTopologyTransaction[TopologyChangeOp, TopologyMapping]],
    )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = {
      val num = transactions.size
      // Unbounded: this notifies the outboxes of the connected synchronizers, which are few.
      MonadUtil
        .parTraverseUnbounded(
          synchronizers.values.toList
            .flatMap(_.forgetNE)
            .collect { case outbox: StoreBasedSynchronizerOutbox => outbox }
        )(_.newTransactionsAdded(timestamp, num))
        .map(_ => ())
    }
  })

  def trustSynchronizer(synchronizerId: PhysicalSynchronizerId)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SynchronizerRegistryError, Unit] = {
    val logicalSynchronizerId = synchronizerId.logical
    val requiredFeatureFlagsForPV =
      ParticipantProtocolFeatureFlags.requiredFeatureFlagsByPV.getOrElse(
        synchronizerId.protocolVersion,
        Set.empty,
      )

    def alreadyTrustedInStore(
        store: TopologyStore[?]
    ): EitherT[FutureUnlessShutdown, SynchronizerRegistryError, Boolean] =
      EitherT.right(
        synchronizeWithClosing(functionFullName)(
          store
            .findPositiveTransactions(
              asOf = CantonTimestamp.MaxValue,
              asOfInclusive = true,
              isProposal = false,
              types = Seq(SynchronizerTrustCertificate.code),
              filterUid = Some(NonEmpty(Seq, participantId.uid)),
              filterNamespace = None,
            )
            .map(_.toTopologyState.exists {
              case SynchronizerTrustCertificate(`participantId`, `logicalSynchronizerId`, _) => true
              case _ => false
            })
        )
      )

    def trustSynchronizer(
        state: SyncPersistentState
    ): EitherT[FutureUnlessShutdown, SynchronizerRegistryError, Unit] =
      MonadUtil.unlessM(
        alreadyTrustedInStore(manager.store)
      ) {
        synchronizeWithClosing(functionFullName) {
          manager
            .proposeAndAuthorize(
              TopologyChangeOp.Replace,
              SynchronizerTrustCertificate(
                participantId,
                logicalSynchronizerId,
                requiredFeatureFlagsForPV,
              ),
              serial = None,
              signingKeys = Seq.empty,
              namespacesToSignFor = Seq.empty,
              protocolVersion = state.staticSynchronizerParameters.protocolVersion,
              expectFullAuthorization = true,
              waitToBecomeEffective = None,
            )
            .bimap(
              SynchronizerRegistryError.ConfigurationErrors.CanNotIssueSynchronizerTrustCertificate
                .Error(_),
              _ => (),
            )
        }
      }

    // check if cert already exists in the synchronizer store
    getState(synchronizerId).flatMap(state =>
      MonadUtil.unlessM(
        alreadyTrustedInStore(state.topologyStore)
      )(
        trustSynchronizer(state)
      )
    )
  }

  def onboardToSynchronizer(
      psid: PhysicalSynchronizerId,
      alias: SynchronizerAlias,
      sequencerConnectClient: SequencerConnectClient,
      onboardingTransactions: Option[NonEmpty[Seq[GenericSignedTopologyTransaction]]],
  )(implicit
      executionContext: ExecutionContextExecutor,
      traceContext: TraceContext,
  ): EitherT[FutureUnlessShutdown, SynchronizerRegistryError, Boolean] =
    getState(psid).flatMap { state =>
      SynchronizerOnboardingOutbox
        .initiateOnboarding(
          alias,
          psid,
          participantId,
          sequencerConnectClient,
          manager.store,
          topologyConfig,
          timeouts,
          loggerFactory
            .append("psid", psid.toString)
            .appendUnnamedKey("onboarding", "onboarding"),
          SynchronizerCrypto(crypto, state.staticSynchronizerParameters),
          onboardingTransactions,
        )
    }

  def createHandler(
      synchronizerAlias: SynchronizerAlias,
      client: SynchronizerTopologyClientWithInit,
      sequencerClient: SequencerClient,
      timeTracker: SynchronizerTimeTracker,
      disableAuthorizedStoreDispatching: Boolean,
  ): ParticipantTopologyDispatcherHandle = {
    val synchronizerLoggerFactory =
      loggerFactory.append("psid", sequencerClient.psid.toString)
    new ParticipantTopologyDispatcherHandle {
      val handle = new SequencerBasedRegisterTopologyTransactionHandle(
        sequencerClient,
        participantId,
        timeTracker,
        clock,
        config.topology,
        timeouts,
        synchronizerLoggerFactory,
      )

      override def synchronizerConnected()(implicit
          traceContext: TraceContext
      ): EitherT[FutureUnlessShutdown, SynchronizerRegistryError, Unit] =
        for {
          state <- getState(sequencerClient.psid)
          topologyManager <- EitherT.fromOption[FutureUnlessShutdown](
            topologyManagerLookup(sequencerClient.psid),
            SynchronizerRegistryError.SynchronizerRegistryInternalError.InvalidState(
              s"Cannot find topology manager for ${sequencerClient.psid} even thought the participant is connected to the synchronizer."
            ): SynchronizerRegistryError,
          )
          queueBasedSynchronizerOutbox = new QueueBasedSynchronizerOutbox(
            synchronizerAlias = synchronizerAlias,
            memberId = participantId,
            handle = handle,
            targetClient = client,
            synchronizerOutboxQueue = topologyManager.outboxQueue,
            targetStore = state.topologyStore,
            timeouts = timeouts,
            loggerFactory = synchronizerLoggerFactory,
            crypto = SynchronizerCrypto(crypto, state.staticSynchronizerParameters),
            topologyConfig = topologyConfig,
          )

          // The store-based outbox is hooked up automatically by way of being added
          // to the synchronizers map. The topology manager for the authorized store
          // dynamically looks up all registered store-based outboxes and notifies them of
          // new transactions.
          storeBasedSynchronizerOutboxO = Option.unless(disableAuthorizedStoreDispatching)(
            new StoreBasedSynchronizerOutbox(
              synchronizerAlias = synchronizerAlias,
              memberId = participantId,
              handle = handle,
              targetClient = client,
              authorizedStore = manager.store,
              targetStore = state.topologyStore,
              timeouts = timeouts,
              loggerFactory = loggerFactory,
              crypto = SynchronizerCrypto(crypto, state.staticSynchronizerParameters),
              topologyConfig = topologyConfig,
              futureSupervisor = futureSupervisor,
            )
          )
          psid = client.psid
          _ = ErrorUtil.requireState(
            !synchronizers.contains(psid),
            s"topology pusher for $psid already exists",
          )
          _ = if (disableAuthorizedStoreDispatching)
            logger.info(
              s"Not pushing the authorized store to $synchronizerAlias, as the onboarding transactions were provided at registration"
            )
          outboxes = NonEmpty(
            Seq,
            queueBasedSynchronizerOutbox,
            storeBasedSynchronizerOutboxO.toList*
          )
          _ = synchronizers += psid -> outboxes

          // attach the queue-based outbox to the SynchronizerTopologyManager.
          _ = topologyManager.addObserver(new TopologyManagerObserver {
            override def addedNewTransactions(
                timestamp: CantonTimestamp,
                transactions: Seq[SignedTopologyTransaction[TopologyChangeOp, TopologyMapping]],
            )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] =
              queueBasedSynchronizerOutbox.newTransactionsAdded(
                timestamp,
                transactions.size,
              )
          })

          // Unbounded: these are the outboxes of a single synchronizer, which are few.
          _ <- MonadUtil.parTraverseUnbounded_(outboxes.forgetNE)(
            _.startup().leftMap(
              SynchronizerRegistryError.InitialOnboardingError.Error(_): SynchronizerRegistryError
            )
          )
        } yield ()
    }
  }
}

/** Utility class to dispatch the initial set of onboarding transactions to a synchronizer
  *
  * Generally, when we onboard to a new synchronizer, we only want to onboard with the minimal set
  * of topology transactions that are required to join a synchronizer. Otherwise, if we e.g. have
  * registered one million parties and then subsequently roll a key, we'd send an enormous amount of
  * unnecessary topology transactions.
  */
private class SynchronizerOnboardingOutbox(
    synchronizerAlias: SynchronizerAlias,
    val psid: PhysicalSynchronizerId,
    participantId: ParticipantId,
    sequencerConnectClient: SequencerConnectClient,
    val authorizedStore: TopologyStore[TopologyStoreId.AuthorizedStore],
    override protected val topologyConfig: TopologyConfig,
    val timeouts: ProcessingTimeout,
    val loggerFactory: NamedLoggerFactory,
    override protected val crypto: SynchronizerCrypto,
    providedOnboardingTransactions: Option[NonEmpty[Seq[GenericSignedTopologyTransaction]]],
) extends StoreBasedSynchronizerOutboxDispatchHelper
    with FlagCloseable {

  override protected val memberId: Member = participantId

  private def run()(implicit
      traceContext: TraceContext,
      ec: ExecutionContext,
  ): EitherT[FutureUnlessShutdown, SynchronizerRegistryError, Boolean] = (for {
    initialTransactions <- providedOnboardingTransactions match {
      case Some(transactions) => validateProvidedTransactions(transactions)
      case None => loadInitialTransactionsFromStore()
    }
    _ = logger.debug(
      s"Sending ${initialTransactions.size} onboarding transactions to $synchronizerAlias"
    )
    _result <- dispatch(initialTransactions)
      .leftMap(err =>
        SynchronizerRegistryError.InitialOnboardingError.Error(
          err.toString
        ): SynchronizerRegistryError
      )
  } yield true).thereafter { _ =>
    close()
  }

  private def loadInitialTransactionsFromStore()(implicit
      traceContext: TraceContext,
      ec: ExecutionContext,
  ): EitherT[FutureUnlessShutdown, SynchronizerRegistryError, Seq[
    GenericSignedTopologyTransaction
  ]] =
    for {
      candidates <- EitherT.right(
        synchronizeWithClosing(functionFullName)(
          authorizedStore
            .findParticipantOnboardingTransactions(participantId, psid.logical)
        )
      )
      applicable <- EitherT.right(
        synchronizeWithClosing(functionFullName)(onlyApplicable(candidates))
      )
      converted <- synchronizeWithClosing(functionFullName)(
        TopologySigningHelper
          .convertTransactions(applicable, protocolVersion, crypto, topologyConfig)
          .leftMap[SynchronizerRegistryError](
            SynchronizerRegistryError.TopologyConversionError.Error(_)
          )
      )
      _ <- EitherT.fromEither[FutureUnlessShutdown](initializedWith(converted))
    } yield converted

  /** Validates onboarding transactions provided by the operator at connect time. They must only
    * contain onboarding mappings (NamespaceDelegation, OwnerToKeyMapping,
    * SynchronizerTrustCertificate), with exactly one OwnerToKeyMapping and exactly one
    * SynchronizerTrustCertificate.
    */
  private def validateProvidedTransactions(
      transactions: Seq[GenericSignedTopologyTransaction]
  )(implicit
      traceContext: TraceContext,
      ec: ExecutionContext,
  ): EitherT[FutureUnlessShutdown, SynchronizerRegistryError, Seq[
    GenericSignedTopologyTransaction
  ]] =
    for {
      applicable <- EitherT.right(
        synchronizeWithClosing(functionFullName)(onlyApplicable(transactions))
      )
      _ <- EitherT.fromEither[FutureUnlessShutdown](
        TopologyStore
          .validateInitialParticipantDispatchingTransactions(participantId, applicable)
          .leftMap(
            SynchronizerRegistryError.InitialOnboardingError.Error(_): SynchronizerRegistryError
          )
      )
      wrongSynchronizer = applicable.map(_.mapping).collect {
        case cert: SynchronizerTrustCertificate if cert.synchronizerId =!= psid.logical =>
          cert.synchronizerId
      }
      _ <- EitherT.fromEither[FutureUnlessShutdown](
        Either.cond(
          wrongSynchronizer.isEmpty,
          (),
          SynchronizerRegistryError.InitialOnboardingError.Error(
            s"Provided onboarding transactions target synchronizer(s) ${wrongSynchronizer
                .mkString(", ")} instead of ${psid.logical}"
          ): SynchronizerRegistryError,
        )
      )
      wrongVersion = applicable.filterNot(_.transaction.isAdmissibleFor(protocolVersion))
      _ <- EitherT.fromEither[FutureUnlessShutdown](
        Either.cond(
          wrongVersion.isEmpty,
          (),
          SynchronizerRegistryError.InitialOnboardingError.Error(
            s"Provided onboarding transactions are not serialized for the synchronizer's protocol " +
              s"version $protocolVersion: ${wrongVersion.map(_.mapping).mkString(", ")}"
          ): SynchronizerRegistryError,
        )
      )
    } yield applicable.sortBy(TopologyStore.initialParticipantDispatchingOrder)

  private def dispatch(transactions: Seq[GenericSignedTopologyTransaction])(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SequencerConnectClient.Error, Unit] =
    sequencerConnectClient.registerOnboardingTopologyTransactions(
      participantId,
      transactions,
    )

  private def initializedWith(
      initial: Seq[GenericSignedTopologyTransaction]
  )(implicit traceContext: TraceContext): Either[SynchronizerRegistryError, Unit] = {
    val (haveEncryptionKey, haveSigningKey) =
      initial.map(_.mapping).foldLeft((false, false)) {
        case ((haveEncryptionKey, haveSigningKey), OwnerToKeyMapping(`participantId`, keys)) =>
          (
            haveEncryptionKey || keys.exists(!_.isSigning),
            haveSigningKey || keys.exists(_.isSigning),
          )
        case (acc, _) => acc
      }
    if (!haveEncryptionKey) {
      Left(
        SynchronizerRegistryError.InitialOnboardingError.Error(
          "Can not onboard as local participant doesn't have a valid encryption key"
        )
      )
    } else if (!haveSigningKey) {
      Left(
        SynchronizerRegistryError.InitialOnboardingError.Error(
          "Can not onboard as local participant doesn't have a valid signing key"
        )
      )
    } else Either.unit
  }

}

object SynchronizerOnboardingOutbox {
  def initiateOnboarding(
      synchronizerAlias: SynchronizerAlias,
      synchronizerId: PhysicalSynchronizerId,
      participantId: ParticipantId,
      sequencerConnectClient: SequencerConnectClient,
      authorizedStore: TopologyStore[TopologyStoreId.AuthorizedStore],
      topologyConfig: TopologyConfig,
      timeouts: ProcessingTimeout,
      loggerFactory: NamedLoggerFactory,
      crypto: SynchronizerCrypto,
      providedOnboardingTransactions: Option[NonEmpty[Seq[GenericSignedTopologyTransaction]]],
  )(implicit
      traceContext: TraceContext,
      ec: ExecutionContext,
  ): EitherT[FutureUnlessShutdown, SynchronizerRegistryError, Boolean] = {
    val outbox = new SynchronizerOnboardingOutbox(
      synchronizerAlias,
      synchronizerId,
      participantId,
      sequencerConnectClient,
      authorizedStore,
      topologyConfig,
      timeouts,
      loggerFactory,
      crypto,
      providedOnboardingTransactions,
    )
    outbox.run().transform { res =>
      outbox.close()
      res
    }
  }
}
