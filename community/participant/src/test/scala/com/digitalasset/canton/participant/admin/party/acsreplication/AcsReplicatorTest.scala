// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.admin.party.acsreplication

import cats.Eval
import com.digitalasset.canton.concurrent.DirectExecutionContext.directExecutionContext
import com.digitalasset.canton.concurrent.FutureSupervisor
import com.digitalasset.canton.config.RequireTypes.{Port, PositiveInt}
import com.digitalasset.canton.config.SynchronizerTimeTrackerConfig
import com.digitalasset.canton.crypto.{Hash, TestHash}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.ledger.participant.state.InternalIndexService
import com.digitalasset.canton.logging.SuppressionRule
import com.digitalasset.canton.networking.Endpoint
import com.digitalasset.canton.participant.admin.party.acsreplication.AcsReplicationStatus.AcsReplicationParameters.AcsReplicationDestination
import com.digitalasset.canton.participant.admin.party.acsreplication.AcsReplicationStatus.AgreementStatus
import com.digitalasset.canton.participant.admin.party.acsreplication.AcsReplicator.AcsReplicationArguments
import com.digitalasset.canton.participant.admin.workflows.java.canton.internal as M
import com.digitalasset.canton.participant.config.AcsReplicationConfig
import com.digitalasset.canton.participant.ledger.api.LedgerApiStore
import com.digitalasset.canton.participant.protocol.party.AcsReplicationContractHandlerFactory
import com.digitalasset.canton.participant.store.{
  ParticipantNodePersistentState,
  StoredSynchronizerConnectionConfig,
  SyncPersistentState,
  SynchronizerConnectionConfigStore,
}
import com.digitalasset.canton.participant.sync.{CantonSyncService, ConnectedSynchronizer}
import com.digitalasset.canton.participant.synchronizer.{
  SynchronizerConnectionConfig,
  SynchronizerHandle,
}
import com.digitalasset.canton.protocol.LfContractId
import com.digitalasset.canton.resource.MemoryStorage
import com.digitalasset.canton.sequencer.api.v30
import com.digitalasset.canton.sequencing.client.channel.SequencerChannelClientTestFactory
import com.digitalasset.canton.sequencing.client.transports.GrpcSequencerClientAuth
import com.digitalasset.canton.sequencing.{GrpcSequencerConnection, SequencerConnections}
import com.digitalasset.canton.time.SimClock
import com.digitalasset.canton.topology.client.SynchronizerTopologyClientWithInit
import com.digitalasset.canton.topology.transaction.HostingParticipant.HostingState
import com.digitalasset.canton.topology.transaction.ParticipantPermission
import com.digitalasset.canton.topology.{
  DefaultTestIdentities,
  KnownPhysicalSynchronizerId,
  ParticipantId,
  PartyId,
  SequencerGroup,
  SequencerId,
  SynchronizerId,
  TestingTopology,
  UniqueIdentifier,
}
import com.digitalasset.canton.util.EitherTUtil
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.canton.{
  BaseTestWordSpec,
  HasActorSystem,
  HasExecutionContext,
  NeedsNewLfContractIds,
  ProtocolVersionChecksAnyWordSpec,
  SequencerAlias,
  SynchronizerAlias,
}
import com.digitalasset.nonempty.{NonEmpty, NonEmptyUtil}
import io.grpc.ManagedChannel
import io.grpc.inprocess.{InProcessChannelBuilder, InProcessServerBuilder}
import org.slf4j.event.Level

import java.io.OutputStream
import java.time.Duration
import scala.concurrent.Future
import scala.jdk.CollectionConverters.*

/** Verifies the behavior of [[AcsReplicator]].
  *
  * Covers timestamp and hosting-state validation at admission and restart, and topology
  * authorization without Ledger API topology events.
  */
class AcsReplicatorTest
    extends BaseTestWordSpec
    with HasExecutionContext
    with HasActorSystem
    with NeedsNewLfContractIds
    with ProtocolVersionChecksAnyWordSpec {

  private val sourceParticipant = DefaultTestIdentities.participant1
  private val targetParticipant = DefaultTestIdentities.participant2
  private val party = DefaultTestIdentities.party1
  private val psid = DefaultTestIdentities.physicalSynchronizerId
  private val synchronizerId = DefaultTestIdentities.synchronizerId
  private val sequencerId = DefaultTestIdentities.sequencerId

  /** Sequencers `sequencer1`, ..., `sequencer<count>`, in this order. */
  private def sequencerIds(count: Int): NonEmpty[Seq[SequencerId]] =
    NonEmptyUtil.fromUnsafe(
      (1 to count)
        .map(i =>
          SequencerId(UniqueIdentifier.tryCreate(s"sequencer$i", DefaultTestIdentities.namespace))
        )
    )

  private val topologyKnownUntil = CantonTimestamp.Epoch.plusSeconds(60)
  private val timestampWithinKnownTopology = topologyKnownUntil
  private val timestampBeyondKnownTopology = topologyKnownUntil.immediateSuccessor

  private val topologyErrorMessage = "topology is known until"

  private val invalidHostingStates = {
    val sourceError = s"not hosted by source participant $sourceParticipant"
    val targetError = s"is still nominated on target participant $targetParticipant"
    Seq(
      (HostingState.Nominated, HostingState.Active, sourceError),
      (HostingState.Freezing, HostingState.Active, sourceError),
      (HostingState.Active, HostingState.Nominated, targetError),
    )
  }

  private lazy val synchronizerConnectionConfig = SynchronizerConnectionConfig(
    SynchronizerAlias.tryCreate("da"),
    SequencerConnections.single(
      GrpcSequencerConnection(
        NonEmpty(Set, Endpoint("host1", Port.tryCreate(500))),
        transportSecurity = false,
        None,
        SequencerAlias.tryCreate("sequencer1"),
        sequencerId = None,
      )
    ),
    manualConnect = false,
    Some(psid),
    42,
    None,
    None,
    SynchronizerTimeTrackerConfig(),
  )

  /** Creates an [[AcsReplicator]] for the `localParticipant` connected to a synchronizer whose
    * topology is known until `topologyKnownUntil`, runs `test` and closes the replicator.
    *
    * The `channelSequencers` are the active sequencers of the synchronizer. With `channelSupport`,
    * each of them answers sequencer channel pings over its own in-process gRPC server.
    */
  private def withAcsReplicator[A](
      localParticipant: ParticipantId,
      sourceHostingState: HostingState = HostingState.Active,
      targetHostingState: HostingState = HostingState.Active,
      channelSupport: Boolean = false,
      channelSequencers: NonEmpty[Seq[SequencerId]] = NonEmpty(Seq, sequencerId),
      clock: SimClock = new SimClock(loggerFactory = loggerFactory),
      ledgerApiStore: LedgerApiStore = mock[LedgerApiStore],
      adminWorkflow: AcsReplicationAdminWorkflow = mock[AcsReplicationAdminWorkflow],
  )(
      test: AcsReplicator => A
  ): A = {
    val identityFactory = TestingTopology()
      .withSequencerGroup(
        SequencerGroup(active = channelSequencers, passive = Seq.empty, threshold = PositiveInt.one)
      )
      .withSimpleParticipants(sourceParticipant, targetParticipant)
      .withReversedTopology(
        Map(
          sourceParticipant -> Map(party.toLf -> ParticipantPermission.Submission),
          targetParticipant -> Map(party.toLf -> ParticipantPermission.Submission),
        )
      )
      .withHostingStates(
        Map(
          party.toLf -> Map(
            sourceParticipant -> sourceHostingState,
            targetParticipant -> targetHostingState,
          )
        )
      )
      .value
      .build(loggerFactory)
    val syncService = mock[CantonSyncService]
    val connectedSynchronizer = mock[ConnectedSynchronizer]
    val synchronizerHandle = mock[SynchronizerHandle]
    val syncPersistentState = mock[SyncPersistentState]
    val topologyClient = mock[SynchronizerTopologyClientWithInit]
    val configStore = mock[SynchronizerConnectionConfigStore]
    val persistentState = mock[ParticipantNodePersistentState]

    when(syncService.isActive).thenReturn(() => true)
    when(syncService.participantNodePersistentState).thenReturn(Eval.now(persistentState))
    when(persistentState.ledgerApiStore).thenReturn(ledgerApiStore)
    when(
      ledgerApiStore.topologyEventOffsetPublishedOnRecordTime(
        eqTo(synchronizerId),
        any[CantonTimestamp],
      )(anyTraceContext)
    ).thenReturn(Future.successful(None))
    when(syncService.readyConnectedSynchronizerById(synchronizerId))
      .thenReturn(Some(connectedSynchronizer))
    when(syncService.synchronizerConnectionConfigStore).thenReturn(configStore)
    when(configStore.getActive(synchronizerId)).thenReturn(
      Right(
        StoredSynchronizerConnectionConfig(
          synchronizerConnectionConfig,
          SynchronizerConnectionConfigStore.Active,
          KnownPhysicalSynchronizerId(psid),
          None,
        )
      )
    )

    when(connectedSynchronizer.psid).thenReturn(psid)
    val synchronizerCrypto = identityFactory.forOwnerAndSynchronizer(
      localParticipant,
      psid,
      availableUpToInclusive = topologyKnownUntil,
    )
    when(connectedSynchronizer.synchronizerCrypto).thenReturn(synchronizerCrypto)
    when(connectedSynchronizer.synchronizerHandle).thenReturn(synchronizerHandle)
    val channelResourcesO = Option.when(channelSupport) {
      val servers = channelSequencers.map { channelSequencerId =>
        val service = mock[v30.SequencerChannelServiceGrpc.SequencerChannelService]
        when(service.ping(any[v30.PingRequest])).thenReturn(Future.successful(v30.PingResponse()))
        val serverName = InProcessServerBuilder.generateName()
        val server = InProcessServerBuilder
          .forName(serverName)
          .directExecutor()
          .addService(v30.SequencerChannelServiceGrpc.bindService(service, directExecutionContext))
          .build()
          .start()
        (channelSequencerId, serverName, server)
      }
      val channels: NonEmpty[Map[SequencerId, ManagedChannel]] = servers.map {
        case (channelSequencerId, serverName, _) =>
          channelSequencerId -> InProcessChannelBuilder.forName(serverName).directExecutor().build()
      }.toMap
      val auth = mock[GrpcSequencerClientAuth]
      when(auth.apply(any[v30.SequencerChannelServiceGrpc.SequencerChannelServiceStub]))
        .thenAnswer((stub: v30.SequencerChannelServiceGrpc.SequencerChannelServiceStub) => stub)
      val client = SequencerChannelClientTestFactory.createForSequencers(
        localParticipant,
        channels,
        auth,
        synchronizerCrypto,
        defaultStaticSynchronizerParameters,
        timeouts,
        loggerFactory,
      )
      (client, servers.map { case (_, _, server) => server }, auth)
    }
    when(connectedSynchronizer.sequencerChannelClientO).thenReturn(channelResourcesO.map(_._1))
    when(synchronizerHandle.sequencerChannelClientO).thenReturn(channelResourcesO.map(_._1))

    when(synchronizerHandle.syncPersistentState).thenReturn(syncPersistentState)
    when(synchronizerHandle.topologyClient).thenReturn(topologyClient)
    when(topologyClient.headSnapshot(anyTraceContext))
      .thenReturn(identityFactory.topologySnapshot(synchronizerId))

    when(syncPersistentState.topologyStore)
      .thenReturn(identityFactory.topologyStore(synchronizerId))
    when(syncPersistentState.psid).thenReturn(psid)

    val storage = new MemoryStorage(loggerFactory, timeouts)
    val replicator = new AcsReplicator(
      localParticipant,
      syncService,
      mock[InternalIndexService],
      clock,
      AcsReplicationConfig(),
      storage,
      mock[AcsReplicationContractHandlerFactory],
      FutureSupervisor.Noop,
      exitOnFatalFailures = false,
      timeouts,
      loggerFactory,
    )
    replicator.initializeDamlAdminWorkflow(adminWorkflow)

    try test(replicator)
    finally {
      replicator.close()
      channelResourcesO.foreach { case (client, servers, auth) =>
        // The authentication mock owns no resources and has no initialized close machinery.
        when(auth.isClosing).thenReturn(true)
        client.close()
        servers.foreach(_.shutdown().awaitTermination())
      }
      storage.close()
      clock.close()
    }
  }

  private def replicateArgs(timestamp: CantonTimestamp) = AcsReplicationArguments(
    TestHash.digest("replicate-acs"),
    party,
    synchronizerId,
    sourceParticipant,
    timestamp,
    AcsReplicationDestination.OutputStream(OutputStream.nullOutputStream())(() => ()),
  )

  private def assertQueueCanProcessAnotherRequest(replicator: AcsReplicator): Unit =
    replicator
      .replicateAcsAsync(replicateArgs(timestampBeyondKnownTopology))
      .value
      .futureValueUS
      .left
      .value should include(topologyErrorMessage)

  "replicateAcsAsync" should {
    "reject an ACS replication with a timestamp higher than latest topology snapshot timestamp" in
      withAcsReplicator(targetParticipant) { replicator =>
        val args = replicateArgs(timestampBeyondKnownTopology)

        val error = replicator.replicateAcsAsync(args).value.futureValueUS.left.value

        error should include(topologyErrorMessage)
        replicator.getAcsReplicationStatus(args.requestId) shouldBe None
      }

    "accept an ACS replication with a timestamp less or equal to latest topology snapshot timestamp" in
      withAcsReplicator(targetParticipant) { replicator =>
        val args = replicateArgs(timestampWithinKnownTopology)

        val status = replicator.replicateAcsAsync(args).value.futureValueUS.value

        status.params.requestId shouldBe args.requestId
        status.agreementStatus shouldBe AgreementStatus.NotProposed
        status.errorO shouldBe None
        replicator.getAcsReplicationStatus(args.requestId) should not be empty
      }

    "reject a nominated target" onlyRunWithOrGreaterThan ProtocolVersion.v37 in {
      withAcsReplicator(
        targetParticipant,
        targetHostingState = HostingState.Nominated,
      ) { replicator =>
        val error = replicator
          .replicateAcsAsync(replicateArgs(timestampWithinKnownTopology))
          .value
          .futureValueUS
          .left
          .value

        error should include(s"is still nominated on target participant $targetParticipant")
        assertQueueCanProcessAnotherRequest(replicator)
      }
    }

    "propose the channel-capable sequencers ranked by the request id" in {
      val sequencers = sequencerIds(4)
      val clock = new SimClock(loggerFactory = loggerFactory)
      val adminWorkflow = mock[AcsReplicationAdminWorkflow]
      when(
        adminWorkflow.proposeAcsReplication(
          any[Hash],
          any[PartyId],
          any[SynchronizerId],
          any[ParticipantId],
          any[NonEmpty[Seq[SequencerId]]],
          any[CantonTimestamp],
        )(anyTraceContext)
      ).thenReturn(EitherTUtil.unitUS[String])
      withAcsReplicator(
        targetParticipant,
        channelSupport = true,
        channelSequencers = sequencers,
        clock = clock,
        adminWorkflow = adminWorkflow,
      ) { replicator =>
        val args = replicateArgs(timestampWithinKnownTopology)
        replicator.replicateAcsAsync(args).value.futureValueUS.value.errorO shouldBe None
        eventually() {
          clock.advance(Duration.ofSeconds(1))
          replicator.getAcsReplicationStatus(args.requestId).value.agreementStatus shouldBe
            AgreementStatus.ProposalSent
        }

        val ranking = AcsReplicator.rankSequencers(args.requestId, sequencers)
        clue("the ranking differs from the topology order")(ranking should not be sequencers)
        verify(adminWorkflow).proposeAcsReplication(
          any[Hash],
          any[PartyId],
          any[SynchronizerId],
          any[ParticipantId],
          eqTo(ranking),
          any[CantonTimestamp],
        )(anyTraceContext)
      }
    }
  }

  "processAcsReplicationProposalAtSourceParticipant" should {
    def proposalParams(
        timestamp: CantonTimestamp,
        requestIdSeed: String = "proposal",
        proposedSequencers: NonEmpty[Seq[SequencerId]] = NonEmpty(Seq, sequencerId),
    ): AcsReplicationProposalParams =
      AcsReplicationProposalParams
        .fromDaml(
          newLfContractId().coid,
          new M.acsreplication.AcsReplicationProposal(
            TestHash.digest(requestIdSeed).toHexString,
            party.toProtoPrimitive,
            sourceParticipant.adminParty.toProtoPrimitive,
            targetParticipant.adminParty.toProtoPrimitive,
            proposedSequencers.map(_.uid.toProtoPrimitive).forgetNE.asJava,
            timestamp.toInstant,
            "test-operation",
          ),
          synchronizerId.toProtoPrimitive,
        )
        .value

    def processProposal(
        replicator: AcsReplicator,
        proposal: AcsReplicationProposalParams,
    ): (Either[String, Unit], Option[Either[String, AcsReplicationAgreementParams]]) = {
      var response: Option[Either[String, AcsReplicationAgreementParams]] = None
      val result = replicator
        .processAcsReplicationProposalAtSourceParticipant(
          Right(proposal),
          agreementOrError => response = Some(agreementOrError),
        )
        .futureValueUS
      (result, response)
    }

    def assertProposalRejectedAndRecorded(
        replicator: AcsReplicator,
        proposal: AcsReplicationProposalParams,
        response: Option[Either[String, AcsReplicationAgreementParams]],
    ) = {
      clue("the proposal is rejected")(response.value.left.value should not be empty)
      val status = replicator.getAcsReplicationStatus(proposal.requestId).value
      status.agreementStatus shouldBe AgreementStatus.Proposed(proposal.proposalContractId)
      status.errorO should not be empty
    }

    "reject a proposal with a timestamp higher than latest topology snapshot timestamp" in
      withAcsReplicator(sourceParticipant) { replicator =>
        val proposal = proposalParams(timestampBeyondKnownTopology)

        val (result, response) = processProposal(replicator, proposal)

        result.left.value should include(topologyErrorMessage)
        assertProposalRejectedAndRecorded(replicator, proposal, response)
      }

    "pass topology verification for a proposal with a timestamp less or equal to latest topology snapshot timestamp" in
      withAcsReplicator(sourceParticipant) { replicator =>
        val proposal = proposalParams(timestampWithinKnownTopology)

        val (result, response) = processProposal(replicator, proposal)

        // The proposal fails later at sequencer selection because no channel client is configured,
        // which proves that the topology verification has passed.
        val error = result.left.value
        error should not include topologyErrorMessage
        error shouldBe "Channel client not configured"
        assertProposalRejectedAndRecorded(replicator, proposal, response)
      }

    "accept active and onboarding source and target participants" in {
      forAll(Seq(HostingState.Active, HostingState.Onboarding)) { sourceState =>
        forAll(Seq(HostingState.Active, HostingState.Onboarding)) { targetState =>
          withAcsReplicator(
            sourceParticipant,
            sourceHostingState = sourceState,
            targetHostingState = targetState,
            channelSupport = true,
          ) { replicator =>
            val proposal = proposalParams(timestampWithinKnownTopology)
            val (result, response) = processProposal(replicator, proposal)

            result.value shouldBe ()
            response.value.value.targetParticipantId shouldBe targetParticipant
            replicator.getAcsReplicationStatus(proposal.requestId).value.errorO shouldBe None
            assertQueueCanProcessAnotherRequest(replicator)
          }
        }
      }
    }

    "reject a proposal with invalid source or target hosting states" onlyRunWithOrGreaterThan ProtocolVersion.v37 in {
      forAll(invalidHostingStates) { case (sourceState, targetState, expectedError) =>
        withAcsReplicator(
          sourceParticipant,
          sourceHostingState = sourceState,
          targetHostingState = targetState,
          channelSupport = true,
        ) { replicator =>
          val proposal = proposalParams(timestampWithinKnownTopology)
          val (result, response) = processProposal(replicator, proposal)

          result.left.value should include(expectedError)
          assertProposalRejectedAndRecorded(replicator, proposal, response)
          assertQueueCanProcessAnotherRequest(replicator)
        }
      }
    }

    "accept a freezing target" onlyRunWithOrGreaterThan ProtocolVersion.v37 in {
      withAcsReplicator(
        sourceParticipant,
        targetHostingState = HostingState.Freezing,
        channelSupport = true,
      ) { replicator =>
        val proposal = proposalParams(timestampWithinKnownTopology)
        val (result, response) = processProposal(replicator, proposal)

        result.value shouldBe ()
        response.value.value.targetParticipantId shouldBe targetParticipant
        replicator.getAcsReplicationStatus(proposal.requestId).value.errorO shouldBe None
      }
    }

    "spread the chosen sequencer across the channel-capable sequencers" in {
      val sequencers = sequencerIds(4)
      val numRequests = 32
      withAcsReplicator(
        sourceParticipant,
        channelSupport = true,
        channelSequencers = sequencers,
      ) { replicator =>
        val chosenSequencers = (1 to numRequests).map { i =>
          val proposal = proposalParams(
            timestampWithinKnownTopology,
            requestIdSeed = s"proposal-$i",
            proposedSequencers = sequencers,
          )
          val (result, response) = processProposal(replicator, proposal)
          result.value shouldBe ()
          response.value.value.sequencerId
        }
        val requestsPerSequencer = chosenSequencers.groupMapReduce(identity)(_ => 1)(_ + _)

        clue(s"Requests per sequencer: $requestsPerSequencer") {
          requestsPerSequencer.keySet.size should be > 1
          requestsPerSequencer.values.max should be <= numRequests / 2
        }
      }
    }

  }

  "processAcsReplicationAgreement" when {
    def agreementParams(timestamp: CantonTimestamp) = AcsReplicationAgreementParams(
      TestHash.digest("agreement"),
      party,
      synchronizerId,
      sourceParticipant,
      targetParticipant,
      sequencerId,
      timestamp,
    )

    def processUntrackedAgreement(
        replicator: AcsReplicator,
        agreementCid: LfContractId,
        agreedAt: CantonTimestamp,
        params: AcsReplicationAgreementParams,
    ): Unit = {
      replicator.getAcsReplicationStatus(params.requestId) shouldBe None
      replicator.processAcsReplicationAgreement(
        agreementCid,
        agreedAt,
        mightNotRememberProposal = true,
      )(params)
    }

    def assertUntrackedAgreementRejected(
        replicator: AcsReplicator,
        params: AcsReplicationAgreementParams,
        expectedError: String,
    ): Unit = {
      loggerFactory.assertLogs(
        {
          processUntrackedAgreement(
            replicator,
            newLfContractId(),
            CantonTimestamp.Epoch,
            params,
          )
          eventually()(loggerFactory.numberOfRecordedEntries should be > 0)
        },
        _.warningMessage should (include("Unable to process party replication") and include(
          expectedError
        )),
      )
      replicator.getAcsReplicationStatus(params.requestId) shouldBe None
      assertQueueCanProcessAnotherRequest(replicator)
    }

    "the agreement is not tracked at the source participant" should {
      "reject an agreement with a timestamp higher than latest topology snapshot timestamp" in
        withAcsReplicator(sourceParticipant) { replicator =>
          val params = agreementParams(timestampBeyondKnownTopology)

          loggerFactory.assertLogsSeq(SuppressionRule.LevelAndAbove(Level.WARN))(
            {
              processUntrackedAgreement(
                replicator,
                newLfContractId(),
                CantonTimestamp.Epoch,
                params,
              )
              eventually()(loggerFactory.numberOfRecordedEntries should be > 0)
            },
            logEntries =>
              forExactly(1, logEntries)(
                _.warningMessage should (include(
                  s"Unable to process party replication ${params.requestId} agreement"
                ) and include(topologyErrorMessage))
              ),
          )
          replicator.getAcsReplicationStatus(params.requestId) shouldBe None
        }

      "accept an agreement with a timestamp less or equal to latest topology snapshot timestamp" in {
        val targetStates = Seq(HostingState.Active, HostingState.Onboarding) ++
          Option.when(testedProtocolVersion >= ProtocolVersion.v37)(HostingState.Freezing)
        forAll(targetStates) { targetState =>
          withAcsReplicator(
            sourceParticipant,
            targetHostingState = targetState,
          ) { replicator =>
            val params = agreementParams(timestampWithinKnownTopology)
            val agreementCid = newLfContractId()
            val agreedAt = CantonTimestamp.Epoch.plusSeconds(1)

            processUntrackedAgreement(replicator, agreementCid, agreedAt, params)

            eventually() {
              val status = replicator.getAcsReplicationStatus(params.requestId).value
              status.agreementStatus shouldBe AgreementStatus.Exists(
                agreementCid,
                agreedAt,
                sequencerId,
              )
              status.errorO shouldBe None
            }
            assertQueueCanProcessAnotherRequest(replicator)
          }
        }
      }

      "reject a replayed agreement with invalid source or target hosting states" onlyRunWithOrGreaterThan ProtocolVersion.v37 in {
        forAll(invalidHostingStates) { case (sourceState, targetState, expectedError) =>
          withAcsReplicator(
            sourceParticipant,
            sourceHostingState = sourceState,
            targetHostingState = targetState,
          ) { replicator =>
            assertUntrackedAgreementRejected(
              replicator,
              agreementParams(timestampWithinKnownTopology),
              expectedError,
            )
          }
        }
      }

    }
  }

  "rankSequencers" should {
    val sequencers = sequencerIds(8)
    val requestIds = (1 to 100).map(i => TestHash.digest(s"request-$i"))

    "ignore the order and duplicates of the candidates" in {
      forAll(requestIds) { requestId =>
        val ranking = AcsReplicator.rankSequencers(requestId, sequencers)
        ranking.toSet shouldBe sequencers.toSet
        AcsReplicator.rankSequencers(requestId, sequencers.reverse ++ sequencers) shouldBe ranking
      }
    }

    "keep the order of the other candidates when one is removed" in {
      forAll(requestIds) { requestId =>
        val ranking = AcsReplicator.rankSequencers(requestId, sequencers)
        forAll(sequencers.forgetNE) { removed =>
          val others = NonEmptyUtil.fromUnsafe(sequencers.filterNot(_ == removed))
          AcsReplicator.rankSequencers(requestId, others) shouldBe ranking.filterNot(_ == removed)
        }
      }
    }
  }

  "topology authorization progress" should {
    "authorize concurrent requests for non-freezing targets without querying the Ledger API" in {
      forAll(Seq(HostingState.Active, HostingState.Onboarding)) { targetState =>
        val clock = new SimClock(loggerFactory = loggerFactory)
        val ledgerApiStore = mock[LedgerApiStore]
        val args = replicateArgs(timestampWithinKnownTopology)
        val requests = Seq(args, args.copy(requestId = TestHash.digest("another-replication")))
        withAcsReplicator(
          targetParticipant,
          targetHostingState = targetState,
          channelSupport = true,
          clock = clock,
          ledgerApiStore = ledgerApiStore,
        ) { replicator =>
          forAll(requests) { request =>
            replicator.replicateAcsAsync(request).value.futureValueUS.value.errorO shouldBe None
          }
          clock.advance(Duration.ofSeconds(1))
          assertQueueCanProcessAnotherRequest(replicator)

          eventually() {
            forAll(requests) { request =>
              val status = replicator.getAcsReplicationStatus(request.requestId).value
              status.partyToParticipantTopologyTransaction.value.isOnboarding shouldBe
                (targetState == HostingState.Onboarding)
              status.errorO shouldBe None
            }
          }
          verify(ledgerApiStore, never).topologyEventOffsetPublishedOnRecordTime(
            eqTo(synchronizerId),
            any[CantonTimestamp],
          )(anyTraceContext)
        }
      }
    }

  }
}
