// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.multihostedparties

import cats.Monad
import com.digitalasset.canton.concurrent.Threading
import com.digitalasset.canton.config.CantonRequireTypes.InstanceName
import com.digitalasset.canton.config.ConsoleCommandTimeout
import com.digitalasset.canton.config.RequireTypes.{NonNegativeLong, PositiveInt}
import com.digitalasset.canton.crypto.TestHash
import com.digitalasset.canton.data.{CantonTimestamp, Offset}
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.examples.java.cycle as M
import com.digitalasset.canton.integration.*
import com.digitalasset.canton.integration.plugins.UseBftSequencer.MultiSynchronizer
import com.digitalasset.canton.integration.plugins.{UseBftSequencer, UsePostgres}
import com.digitalasset.canton.integration.tests.sequencer.channel.SequencerChannelProtocolTestExecHelpers
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.participant.admin.party.PartyReplicationStatus.{
  PartyReplicationAuthorization,
  PartyReplicationError,
  ReplicationMode,
  ReplicationParams,
  protocolVersionRepresentativeFor,
}
import com.digitalasset.canton.participant.admin.party.acsreplication.AcsReplicationStatus
import com.digitalasset.canton.participant.admin.party.acsreplication.AcsReplicationStatus.AcsReplicationParameters.AcsReplicationDestination
import com.digitalasset.canton.participant.admin.party.{
  PartyReplicationIndexingWorkflow,
  PartyReplicationStatus,
}
import com.digitalasset.canton.participant.config.{
  AcsReplicationSourceConfig,
  AcsReplicationTargetConfig,
  ParticipantBatchingConfig,
}
import com.digitalasset.canton.participant.party.AcsReplicationTestInterceptorImpl
import com.digitalasset.canton.participant.protocol.party.TargetParticipantAcsPersistence
import com.digitalasset.canton.participant.protocol.party.acsreplication.{
  AcsReplicationSourceParticipantProcessor,
  AcsReplicationTargetParticipantProcessor,
}
import com.digitalasset.canton.participant.store.AcsReplicationStateManager
import com.digitalasset.canton.participant.util.JavaCodegenUtil.ContractIdSyntax
import com.digitalasset.canton.resource.MemoryStorage
import com.digitalasset.canton.sequencing.protocol.channel.SequencerChannelId
import com.digitalasset.canton.topology.transaction.ParticipantPermission
import com.digitalasset.canton.topology.{ParticipantId, PartyId}
import com.digitalasset.canton.util.MonadUtil
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.canton.{RepairCounter, config}
import io.scalaland.chimney.dsl.*

import scala.annotation.nowarn
import scala.concurrent.Future
import scala.concurrent.duration.*
import scala.util.chaining.scalaUtilChainingOps

/** Objectives:
  *   - Test the behavior of the [[AcsReplicationSourceParticipantProcessor]] and
  *     [[AcsReplicationTargetParticipantProcessor]] in replicating a party's active contracts via
  *     the online party replication participant protocol from a source participant SP to a target
  *     participant TP.
  *   - Test that TP-side conflict detection properly handles concurrent contract archives and
  *     unassignments of contracts before they are replicated to the target participant.
  *   - Test that replication completes when each TP request is larger than the SP's ACS queue. The
  *     two batch sizes are configured on different participants, so neither operator can rule this
  *     out.
  *
  * Setup:
  *   - 2 participants, a source and a target participant to perform party replication
  *   - 2 synchronizers with 1 sequencer/mediator each: the "da" synchronizer is used for party
  *     replication while the "acme" synchronizer only exists as a target for an unassignment of a
  *     contract during party replication.
  */
@nowarn("msg=match may not be exhaustive")
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.While"))
sealed trait OnlinePartyReplicationParticipantProtocolTest
    extends CommunityIntegrationTest
    with SharedEnvironment
    with SequencerChannelProtocolTestExecHelpers
    with HasCycleUtils {
  registerPlugin(
    new UseBftSequencer(
      loggerFactory,
      sequencerGroups = MultiSynchronizer(
        Seq(Set("sequencer1"), Set("sequencer2")).map(_.map(InstanceName.tryCreate))
      ),
    )
  )

  private val aliceName = "Alice"

  private var alice: PartyId = _

  override lazy val environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition.P2_S1M1_S1M1
      .addConfigTransforms(
        ConfigTransforms
          .enableAlphaOnlinePartyReplicationSupport()*
      )
      .addConfigTransform(ConfigTransforms.enableMultiSynchronizerTopologyFeatureFlag)
      .withSetup { implicit env =>
        import env.*
        // More frequent ACS commitments by configuring a smaller reconciliation interval.
        sequencer1.topology.synchronizer_parameters.propose_update(
          synchronizerId = daId,
          _.update(reconciliationInterval = config.PositiveDurationSeconds.ofSeconds(10)),
        )

        participants.local.start()
        participants.local.synchronizers.connect_local(sequencer1, daName)
        participants.all.dars.upload(CantonExamplesPath, synchronizerId = daId)
        alice = participant1.parties.enable(
          aliceName,
          synchronizeParticipants = Seq(participant2),
          synchronizer = Some(daName),
        )
        participant1.synchronizers.connect_local(sequencer2, acmeName)
        participant1.dars.upload(CantonExamplesPath, synchronizerId = acmeId)
        participant1.parties.enable(aliceName, synchronizer = Some(acmeName)).discard
      }

  // OnlinePartyReplication messages require dev protocol version for added safety
  // to ensure that they aren't accidentally used in production.
  "Replicate a party's active contracts from a source to a target participant" onlyRunWith ProtocolVersion.dev in {
    implicit env =>
      import env.*
      val (sourceParticipant, targetParticipant) = (participant1, participant2)

      // Create a handful of contracts on the source participant
      val numContracts = 120
      createCycleContracts(sourceParticipant, alice, (1 to numContracts).map(i => s"cycle $i"))
      logger.info(s"Created $numContracts contracts on the source participant")

      // Remember two of the contracts near the "end" so we can deactivate them later during ACS replication
      val (nThLastCycleIndexForArchival, nThLastCycleIndexForUnassign) = (2, 3)
      require(
        numContracts > nThLastCycleIndexForArchival && numContracts > nThLastCycleIndexForUnassign
      )
      val cycleToArchive = sourceParticipant.ledger_api.javaapi.state.acs
        .await(M.Cycle.COMPANION)(
          alice,
          cycle => cycle.data.id == s"cycle ${numContracts - nThLastCycleIndexForArchival}",
        )
      val cycleToUnassign = sourceParticipant.ledger_api.javaapi.state.acs
        .await(M.Cycle.COMPANION)(
          alice,
          cycle => cycle.data.id == s"cycle ${numContracts - nThLastCycleIndexForUnassign}",
        )

      // Create one cycle contract on the target participant owner by the admin so that the TP vets the cycle packages
      createCycleContract(targetParticipant, targetParticipant.adminParty, "admin cycle")

      // Host Alice as an observer on the target participant to represent the authorization to replicate the party.
      // This mainly serves to provide a timestamp for the ACS snapshot.
      Seq(sourceParticipant, targetParticipant).foreach { participant =>
        participant.topology.party_to_participant_mappings
          .propose_delta(
            alice,
            adds = Seq((targetParticipant.id, ParticipantPermission.Observation)),
            requiresPartyToBeOnboarded = true,
            store = daId,
            mustFullyAuthorize = participant == targetParticipant,
          )
          .discard
      }
      // Wait for partyToParticipant mapping to become effective on the target participant
      val partyToTargetParticipantEffectiveAt = eventually() {
        val p2p = targetParticipant.topology.party_to_participant_mappings
          .list(daId, filterParty = alice.filterString)
          .loneElement

        p2p.item.participants.map(_.participantId) should contain theSameElementsAs Seq(
          sourceParticipant.id,
          targetParticipant.id,
        )

        CantonTimestamp.assertFromInstant(p2p.context.validFrom)
      }

      // Wait for partyToParticipant mapping to become effective on the source participant via ledger api
      eventually() {
        val offsetPartyOnboardingOnTPO = (for {
          ptp <- sourceParticipant.ledger_api.updates.topology_transactions(
            completeAfter = PositiveInt.two,
            partyIds = Seq(alice),
            synchronizerFilter = Some(daId),
          )
          topologyEvent <- ptp.topologyTransaction.events
          offset = ptp.topologyTransaction.offset
          partyOnboarding <- topologyEvent.event.participantAuthorizationOnboarding.toList
        } yield (partyOnboarding, offset)).collect {
          case (onboarding, offset)
              if onboarding.participantId == targetParticipant.id.uid.toProtoPrimitive =>
            Offset.tryFromLong(offset)
        }.lastOption
        offsetPartyOnboardingOnTPO.nonEmpty shouldBe true
      }

      // Run a ping to make sure the AcsInspection does not get upset about the timestamp at the end
      // of the event log.
      sourceParticipant.health.ping(sourceParticipant)

      val Seq(spClient, tpClient) = Seq(sourceParticipant, targetParticipant).map(
        _.testing.state_inspection.getSequencerChannelClient(daId).value
      )

      asyncExec("ping1")(spClient.ping(sequencer1.id, ignorePoolCapacityExhaustion = false))
      asyncExec("ping2")(tpClient.ping(sequencer1.id, ignorePoolCapacityExhaustion = false))

      val channelId = SequencerChannelId.tryCreate("channel1")
      val requestId =
        TestHash.build.addString("OnlinePartyReplicationParticipantProtocolTest").finish()

      def noOpProgressAndCompletionCallback[T]: T => Unit = _ => ()
      def noOpProgressAndCompletionCallback2[T, U]: (T, U) => Unit = (_, _) => ()
      val inMemoryStorageForTesting = new MemoryStorage(loggerFactory, timeouts)
      val replicationParams = AcsReplicationStatus.AcsReplicationParameters(
        requestId,
        alice,
        daId,
        sourceParticipant.id,
        targetParticipant.id,
        timestamp = partyToTargetParticipantEffectiveAt,
        AcsReplicationDestination.Persistence,
      )
      val initialStatus = AcsReplicationStatus(
        replicationParams,
        testedProtocolVersion,
        replicationO = Some(
          AcsReplicationStatus.PersistentProgress(
            processedContractCount = NonNegativeLong.zero,
            nextPersistenceCounter = RepairCounter.Genesis,
            acsHashO = None,
            fullyProcessedAcs = false,
          )
        ),
      )

      def inMemoryAcsReplicationStateManager(pid: ParticipantId) =
        new AcsReplicationStateManager(
          pid,
          inMemoryStorageForTesting,
          futureSupervisor,
          exitOnFatalFailures = false,
          loggerFactory,
          timeouts,
        ).tap(_.add(initialStatus).value.futureValueUS.value)

      // The SP's ACS queue holds 20 contracts, fewer than each TP request of 21. So the SP serves
      // each request in two parts: the 20 contracts of its full queue, then the single remaining
      // contract.
      val sourceConfig = AcsReplicationSourceConfig(
        acsBatchSize = PositiveInt.tryCreate(10),
        acsReaderMaxQueueSize = PositiveInt.tryCreate(20),
      )
      val targetConfig = AcsReplicationTargetConfig(acsBatchSize = PositiveInt.tryCreate(21))

      val agreedAt = env.environment.clock.now
      val sourceReplicationProgressState = inMemoryAcsReplicationStateManager(sourceParticipant.id)
      val sourceProcessor = asyncExec("Initialize SP processor")(
        AcsReplicationSourceParticipantProcessor.initialize(
          daId,
          alice,
          requestId,
          partyToTargetParticipantEffectiveAt,
          sourceParticipant.id,
          excludedStakeholders = Set.empty,
          agreedAt,
          sourceParticipant.underlying.value.participantServices.ledgerApiIndexServiceContainer.asEval.value.internalIndexService,
          sourceReplicationProgressState,
          noOpProgressAndCompletionCallback,
          noOpProgressAndCompletionCallback2,
          sourceConfig,
          sourceParticipant.underlying.value.sync.participantNodePersistentState.value.ledgerApiStore,
          futureSupervisor,
          exitOnFatalFailures = false,
          timeouts,
          loggerFactory,
        )
      )
      val connectedSynchronizer =
        targetParticipant.underlying.value.sync.connectedSynchronizerForAlias(daName).value

      // This flag, when set to true will unblock the target participant processor.
      var canTargetParticipantProceed: Boolean = false
      val handfulOfContractsCountToProcessBeforePausing = 4
      val replicationProgressState = inMemoryAcsReplicationStateManager(targetParticipant.id)
      val targetProcessorLoggerFactory = loggerFactory
        .append("psid", connectedSynchronizer.psid.toProtoPrimitive)
        .append("partyId", alice.toProtoPrimitive)
        .append("requestId", requestId.toHexString)
      val acsTransferContractHandler =
        new TargetParticipantAcsPersistence(
          requestId,
          connectedSynchronizer.psid,
          partyToTargetParticipantEffectiveAt,
          new TargetParticipantAcsPersistence.PersistsContractsImpl(
            targetParticipant.underlying.value.sync.participantNodePersistentState
          ),
          connectedSynchronizer.ephemeral.requestTracker,
          connectedSynchronizer.synchronizerHandle.syncPersistentState.partyReplicationIndexingStoreIfOnPREnabled
            .getOrElse(throw new IllegalStateException("Expect store when OnPR enabled")),
          targetProcessorLoggerFactory,
        )

      val targetProcessor =
        new AcsReplicationTargetParticipantProcessor(
          connectedSynchronizer.psid,
          alice,
          requestId,
          partyToTargetParticipantEffectiveAt,
          excludedStakeholders = Set.empty,
          sourceParticipant.id,
          agreedAt,
          replicationProgressState,
          noOpProgressAndCompletionCallback,
          noOpProgressAndCompletionCallback2,
          acsTransferContractHandler,
          targetConfig,
          futureSupervisor,
          exitOnFatalFailures = false,
          timeouts,
          targetProcessorLoggerFactory,
          AcsReplicationTestInterceptorImpl
            .targetParticipantProceedsIf(
              // wait for a handful of contracts
              canTargetParticipantProceed || _.processedContractCount.unwrap < handfulOfContractsCountToProcessBeforePausing
            ),
        )
      // Like the AcsReplicator, register the processors so that their progress updates are accepted.
      asyncExec("Register SP processor")(
        sourceReplicationProgressState.update_(requestId, _.setProcessor(sourceProcessor))
      )
      asyncExec("Register TP processor")(
        replicationProgressState.update_(requestId, _.setProcessor(targetProcessor))
      )
      val targetParticipantIndexingWorkflow = new PartyReplicationIndexingWorkflow(
        targetParticipant.underlying.value.sync.participantNodePersistentState.map(_.contractStore),
        pauseSynchronizerIndexingDuringPartyReplication = true,
        ParticipantBatchingConfig(),
        loggerFactory,
      )

      val sessionKeyOwner = true
      val noSessionKeyOwner = false
      // Connect both participants. It does not matter which participant connects first.
      asyncExec("Connect source and target participants")(
        MonadUtil.parTraverseUnbounded_(
          Seq(
            ("source", spClient, sourceProcessor, participant2, noSessionKeyOwner),
            ("target", tpClient, targetProcessor, participant1, sessionKeyOwner),
          )
        ) { case (role, client, processor, recipientParticipant, keyOwner) =>
          clue(s"connect $role participant to sequencer channel")(
            client.connectToSequencerChannel(
              sequencer1.id,
              channelId,
              recipientParticipant.id,
              processor,
              isSessionKeyOwner = keyOwner,
              partyToTargetParticipantEffectiveAt,
            )
          )
        }
      )

      eventually() {
        sourceProcessor.isChannelConnected shouldBe true
        targetProcessor.isChannelConnected shouldBe true
      }

      Future {
        // Have the test play the role of the PartyReplicator and drive the source processor.
        // This is necessary since reading the ACS via pekko is asynchronous and thus the SP
        // processor needs to regularly check if a partially available ACS batch is not fully
        // available for responding to the TP.
        clue("Regularly ensure the SP does not get stuck")(
          while (!sourceProcessor.hasChannelCompleted) {
            sourceProcessor.progressAcsReplication()
            Threading.sleep(1000)
          }
        )
      }.discard

      // Check that archiving a contract that is still unknown on the TP
      // does not cause problem with the conflict detection activeness check
      // such as the alarm: "Request with failed activeness check is approved."
      clue("archiving one of the contracts in the replicating ACS") {
        sourceParticipant.ledger_api.javaapi.commands.submit(
          Seq(alice),
          Seq(cycleToArchive.id.exerciseArchive().commands.loneElement),
          optTimeout = None, // don't wait for response from TP where indexing is paused
        )
      }

      // Check that unassigning a contract that does not yet exist on the TP
      // does not cause problem with the conflict detection activeness check.
      clue("unassigning one of the contracts in the replicating ACS") {
        participant1.ledger_api.commands
          .submit_unassign(
            alice,
            Seq(cycleToUnassign.id.toLf),
            daId,
            acmeId,
            timeout = None, // don't wait for response from TP
          )
          .reassignmentId
      }

      // Create a few contracts to buffer and flush without timeout as the TP will not
      // witness the events until after OnPR completes.
      val lastContractIndex = 104
      (101 until lastContractIndex).foreach { i =>
        clue(s"Creating contract $i")(
          createCycleContract(sourceParticipant, alice, s"cycle $i", optTimeout = None)
        )
      }

      // Set the flag and wake up the target participant processor to resume OnPR.
      logger.info("Unblocking the target participant processor")
      canTargetParticipantProceed = true
      targetProcessor.progressAcsReplication()

      clue("SP and TP complete although each TP request exceeds the SP's queue") {
        eventually(timeUntilSuccess = 2.minute) {
          sourceProcessor.hasChannelCompleted shouldBe true
          targetProcessor.hasChannelCompleted shouldBe true
        }
      }

      logger.info("Sequencer channel based party replication processing completed on SP and TP")

      // Since this tests the party replication sequencer-channel protocol at a "lower level"
      // directly instantiating source and target participant protocol processors rather than
      // via the PartyReplicator, explicitly index the replicated ACS so that the changes
      // become visible via the Ledger API. Indexing is only started after ACS replication has
      // completed above.
      logger.info("Index contract activation changes on TP")
      val indexingStore =
        connectedSynchronizer.synchronizerHandle.syncPersistentState.partyReplicationIndexingStoreIfOnPREnabled
          .getOrElse(throw new IllegalStateException("Expect store when OnPR enabled"))
      val recordOrderPublisher = connectedSynchronizer.ephemeral.recordOrderPublisher
      val pureCrypto = connectedSynchronizer.synchronizerHandle.syncPersistentState.pureCryptoApi

      val partyReplicationStatus =
        replicationProgressState.get(requestId).map(fromAcsReplicationStatus)

      Monad[FutureUnlessShutdown]
        .tailRecM(
          partyReplicationStatus
            .map(_.setIndexing())
            .flatMap(_.indexingO)
            .getOrElse(fail("indexing just created"))
        )(
          targetParticipantIndexingWorkflow
            .indexNextContractActivationChangeBatch(
              replicationParams.partyId.toLf,
              replicationParams.synchronizerId,
              _,
              indexingStore,
              recordOrderPublisher,
              pureCrypto,
            )
            .map(updatedProgress =>
              // Or stop if we are done indexing
              Either
                .cond(updatedProgress.isIndexingCurrentlyAlmostDone, Right(()), updatedProgress)
            )
        )
        .futureValueUS

      clue(s"Creating contract $lastContractIndex")(
        createCycleContract(
          sourceParticipant,
          alice,
          s"cycle $lastContractIndex",
          optTimeout = Some(ConsoleCommandTimeout.defaultLedgerCommandsTimeout),
        )
      )

      logger.info("Check that the contracts are now visible on TP via the Ledger API")
      val sourceContractIds = sourceParticipant.ledger_api.state.acs
        .of_party(
          alice,
          // don't count the IncompleteUnassigned contract
          resultFilter = _.contractEntry.activeContract.nonEmpty,
        )
        .map(_.contractId)
        .toSet
      eventually() {
        val targetContractIds = targetParticipant.ledger_api.state.acs
          .of_party(alice)
          .map(_.contractId)
          .toSet

        logger.info(s"sourceContractIds: $sourceContractIds")
        logger.info(s"targetContractIds: $targetContractIds")
        targetContractIds should not be empty
        targetContractIds.size shouldBe sourceContractIds.size
        targetContractIds shouldBe sourceContractIds
      }

      logger.info("Check that the contracts are now visible on TP in the canton-internal stores")
      val targetCantonContracts = targetParticipant.testing.state_inspection
        .findContracts(
          daName,
          None,
          None,
          filterTemplate = Some("^Cycle:Cycle"),
          limit = numContracts + 2 + 4, // +2 for deactivations and +4 for creates above
        )
        .collect {
          case (true, contract) if contract.metadata.stakeholders.contains(alice.toLf) => contract
        }
      val excessContracts =
        targetCantonContracts.collect {
          case c if !sourceContractIds.contains(c.contractId.coid) =>
            (
              c.contractId,
              c.templateId,
              c.inst.createArg,
            )
        }
      if (excessContracts.nonEmpty) {
        logger.info(s"Found unexpected excess contracts ${excessContracts.mkString("\n")}")
        logger.info(s"All contracts: \n${targetCantonContracts.mkString("\n")}")
      }
      excessContracts shouldBe Seq.empty
      targetCantonContracts.size shouldBe sourceContractIds.size
  }

  def fromAcsReplicationStatus(
      acsReplicationStatus: AcsReplicationStatus
  ): PartyReplicationStatus = PartyReplicationStatus(
    acsReplicationStatus.params
      .into[ReplicationParams]
      .withFieldConst(
        _.participantPermission,
        ParticipantPermission.Confirmation,
      )
      .withFieldConst(_.serial, PositiveInt.one)
      .transform,
    authorizationO = acsReplicationStatus.partyToParticipantTopologyTransaction.map(
      PartyReplicationAuthorization.fromAcsPartyToParticipantTopologyTransaction
    ),
    replicationO = acsReplicationStatus.replicationO,
    acsReplicationStatusO = Some(acsReplicationStatus),
    indexingO = None,
    hasCompleted = acsReplicationStatus.hasCompleted,
    replicationMode = ReplicationMode.SequencerChannel,
    errorO = acsReplicationStatus.errorO.map(PartyReplicationError.fromAcsReplicationError),
  )(protocolVersionRepresentativeFor(testedProtocolVersion))
}

// final class OnlinePartyReplicationParticipantProtocolTestH2
//   extends OnlinePartyReplicationParticipantProtocolTest {
//   registerPlugin(new UseH2(loggerFactory))
// }

final class OnlinePartyReplicationParticipantProtocolTestPostgres
    extends OnlinePartyReplicationParticipantProtocolTest {
  registerPlugin(new UsePostgres(loggerFactory))
}
