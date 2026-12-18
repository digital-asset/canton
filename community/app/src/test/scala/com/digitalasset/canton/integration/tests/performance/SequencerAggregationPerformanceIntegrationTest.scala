// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.performance

import cats.syntax.foldable.*
import com.daml.metrics.api.noop.NoOpMetricsFactory
import com.digitalasset.canton.admin.api.client.data.{
  SequencerConnectionPoolDelays,
  SequencerConnections,
  SubmissionRequestAmplification,
  SubscriptionLivenessLimits,
  SynchronizerConnectionConfig,
}
import com.digitalasset.canton.concurrent.Threading
import com.digitalasset.canton.config.NonNegativeDuration
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveInt}
import com.digitalasset.canton.console.{LocalParticipantReference, ParticipantReference}
import com.digitalasset.canton.integration.bootstrap.{
  NetworkBootstrapper,
  NetworkTopologyDescription,
}
import com.digitalasset.canton.integration.plugins.UsePostgres
import com.digitalasset.canton.integration.tests.performance.BasePerformanceIntegrationTest.toConnectivity
import com.digitalasset.canton.integration.{
  ConfigTransforms,
  EnvironmentDefinition,
  TestConsoleEnvironment,
}
import com.digitalasset.canton.performance.PartyRole.{
  DvpIssuer,
  DvpTrader,
  Master,
  MasterDynamicConfig,
}
import com.digitalasset.canton.performance.elements.DriverStatus
import com.digitalasset.canton.performance.elements.dvp.TraderDriver
import com.digitalasset.canton.performance.model.java.orchestration.runtype
import com.digitalasset.canton.performance.{
  PerformanceRunner,
  PerformanceRunnerConfig,
  RateSettings,
}
import com.digitalasset.canton.topology.transaction.ParticipantPermission
import com.digitalasset.canton.util.SingleUseCell
import com.digitalasset.canton.{BaseTest, SequencerAlias, config}
import com.digitalasset.nonempty.NonEmpty
import monocle.macros.syntax.lens.*

import scala.concurrent.Future
import scala.concurrent.duration.*

/** Put sequencer aggregation under stress
  *
  * This test originally started to test sequencer aggregation performance with 5 mediators and
  * threshold 5
  */
class SequencerAggregationPerformanceIntegrationTest extends BasePerformanceIntegrationTest {
  setupPlugins(new UsePostgres(loggerFactory))

  private val masterName = "SAMaster"
  private val issuersPerNode: Int = 1
  private val tradersPerNode: Int = 2
  private val racyTopologyStateCrashRecovery = true

  private def runnerConfigs(
      activeNodes: Seq[LocalParticipantReference]
  ): Seq[(PerformanceRunnerConfig, ParticipantReference)] = {
    val master = Master(
      masterName,
      runConfig = MasterDynamicConfig(
        totalCycles = 100, // Change this to increase the number of test iterations
        reportFrequency = 2,
        runType = new runtype.DvpRun(
          500L, // change this to increase the number of assets per issuer,
          0,
          0,
          TraderDriver.toPartyGrowth(0),
        ),
      ),
    )
    activeNodes.zipWithIndex.map { case (node, index) =>
      val (syncId, other) =
        node.synchronizers.list_connected().map(_.physicalSynchronizerId).toList match {
          case fst :: rest => (fst, rest)
          case _ => throw new IllegalStateException("No synchronizers connected for " + node)
        }
      val issuers = (0 until issuersPerNode).map { ii =>
        DvpIssuer(s"Issuer$index-$ii", selfRegistrar = false, settings = RateSettings.defaults)
      }
      val traders = (0 until tradersPerNode).map { tt =>
        DvpTrader(s"Trader$index-$tt", settings = RateSettings.defaults)
      }
      val config = PerformanceRunnerConfig(
        master = masterName,
        localRoles = (traders ++ issuers ++ (if (index == 0) Seq(master) else Seq.empty)).toSet,
        ledger = toConnectivity(node),
        baseSynchronizerId = syncId,
        otherSynchronizers = other,
      )
      (config, node)
    }
  }

  override lazy val environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition
      .buildBaseEnvironmentDefinition(
        numParticipants = 5,
        // The BFT orderer tolerates f = (n - 1) / 3 faulty nodes: the test stops each sequencer in
        // turn, which needs 4 sequencers so that ordering continues and batches stay fetchable.
        numSequencers = 4,
        numMediators = 5,
      )
      .addConfigTransforms(
        _.focus(_.parameters.timeouts.processing.shutdownProcessing)
          .replace(NonNegativeDuration.tryFromDuration(1.minute))
          .focus(_.parameters.enableAdditionalConsistencyChecks)
          .replace(false),
        ConfigTransforms.toggleCantonAcsConsistencyChecks(false),
      )
      .withSetup { implicit env =>
        import env.*

        // first, we need to bootstrap the synchronizer network
        // we use the first three sequencers as synchronizer owners
        val bootstrapper = new NetworkBootstrapper(
          NetworkTopologyDescription(
            daName,
            sequencers = env.sequencers.local,
            mediators = env.mediators.all,
            synchronizerOwners = Seq(sequencer1, sequencer2, sequencer3),
            synchronizerThreshold = PositiveInt.two,
            mediatorThreshold = env.mediators.all.size,
          )
        )
        bootstrapper.bootstrap()
        env.mediators.all.foreach(
          _.sequencer_connection.modify_connections(
            _.focus(_.submissionRequestAmplification).replace(
              SubmissionRequestAmplification(
                PositiveInt.four,
                config.NonNegativeFiniteDuration.ofSeconds(1),
              )
            )
          )
        )
        // connect the participants to all sequencers
        val connections = sequencers.local.map { reference =>
          reference.sequencerConnection.withAlias(SequencerAlias.tryCreate(reference.name))
        }
        participants.all.synchronizers.connect(
          SynchronizerConnectionConfig(
            daName,
            SequencerConnections.tryMany(
              connections,
              sequencerTrustThreshold = PositiveInt.tryCreate(sequencers.local.size - 1),
              sequencerLivenessMargin = NonNegativeInt.zero,
              SubmissionRequestAmplification.NoAmplification,
              SequencerConnectionPoolDelays.default,
              SubscriptionLivenessLimits.default,
            ),
          )
        )

        // upload the performance test dar to all participants
        participants.all.dars.upload(BaseTest.PerformanceTestPath)
      }

  // local variable so we can split the test into steps
  private val runnerConfig = new SingleUseCell[Seq[PerformanceRunnerConfig]]()

  "Run perf test with aggregation" in { implicit env =>
    import env.*

    val configs = runnerConfigs(Seq(participant1, participant2))
    runnerConfig.putIfAbsent(configs.map(_._1))
    PerformanceRunner.initializeRegistry(
      logger,
      configs,
      NonEmpty.mk(Seq, participant3, participant4, participant5),
    )
  }

  "verify bft settings" in { implicit env =>
    import env.*

    participant1.synchronizers.list_connected().map(_.physicalSynchronizerId).foreach { syncId =>
      val mediators =
        participant1.topology.mediators.list(synchronizerId = Some(syncId)).loneElement
      mediators.item.threshold.value shouldBe mediators.item.active.length
      mediators.item.threshold.value should be > 1

      // this is triggered by p3, so we don't know when it will be visible by p1
      eventually() {
        val registry =
          participant1.topology.party_to_participant_mappings
            .list(synchronizerId = syncId, filterParty = "registry::")
            .loneElement

        registry.item.threshold.value should be > 1
        registry.item.threshold.value shouldBe registry.item.participants.length
        registry.item.participants.map(_.permission).toSet shouldBe Set(
          ParticipantPermission.Confirmation
        )
      }
    }

  }

  private def adjustMediatorThreshold(threshold: PositiveInt, latencyAt3: Long = 2000)(implicit
      env: TestConsoleEnvironment
  ): Unit = {
    import env.*
    Seq(sequencer1, sequencer2, sequencer3).zipWithIndex.foreach { case (node, idx) =>
      logger.debug(s"Setting mediator thresholds on ${node.name} -> $threshold")
      node.topology.mediators.propose_delta(
        sequencer1.synchronizer_id,
        NonNegativeInt.zero,
        updateThreshold = Some(threshold),
        synchronize = None,
      )
      if (idx == 2) {
        Threading.sleep(latencyAt3)
      }
    }
  }

  "start performance runners on p1 and p2" in { implicit env =>
    import env.*

    logger.info("Starting performance runners on p1 and p2")
    val configs = runnerConfig.get.value
    val runners = configs.zipWithIndex.map { case (cfg, idx) =>
      val runner = new PerformanceRunner(
        cfg,
        _ => NoOpMetricsFactory,
        loggerFactory.append("runner", s"runner$idx"),
      )
      env.environment.addUserCloseable(runner)
      runner
    }
    val runnerF = Future.sequence(runners.map(r => r.startup()))

    // wait until the system really started up
    eventually(timeUntilSuccess = 2.minutes) {
      val mode = runners.headOption.value.status().collectFirst {
        case DriverStatus.MasterStatus(_, mode, _, _, _, _, _) => mode
      }
      mode should contain("THROUGHPUT")
    }

    loggerFactory.assertLoggedWarningsAndErrorsSeq(
      {
        if (racyTopologyStateCrashRecovery) {
          Seq(2, 1, 4, 1, 3).foreach { threshold =>
            logger.info("Testing with threshold " + threshold)
            adjustMediatorThreshold(PositiveInt.tryCreate(threshold))
            val p1Runner = runners.headOption.value
            p1Runner.setActive(false)
            participant1.synchronizers.disconnect_all()
            participant1.synchronizers.reconnect_all()
            p1Runner.setActive(true)
            eventually() {
              sequencers.local.foreach { seq =>
                val trs = seq.topology.mediators
                  .list(sequencer1.synchronizer_id, group = Some(NonNegativeInt.zero))
                  .loneElement
                logger.info(
                  s"Checking for ${seq.name} THRESHOLD=${trs.item.threshold} vs $threshold"
                )
                trs.item.threshold.value shouldBe threshold
              }
            }

            Threading.sleep(2000) // let it progress a bit

          }
        }

        // we cycle through all sequencers to increase the chance of triggering crash recovery
        // and bft issues (we use threshold = 2 in the test).
        logger.debug("Starting to cycle sequencers")
        (sequencers.local ++ sequencers.local).foreach { seq =>
          clue(s"cycling ${seq.name}") {
            seq.stop()
            seq.start()
          }
        }

        logger.debug("Completed cycling sequencers")

        val res = waitTimeout
          .await("waiting for per runners to complete")(
            runnerF
          )
          .sequence_
        res shouldBe Right(())

        // dump status
        runners.flatMap(_.status()).foreach { status =>
          logger.info(s"Driver status: $status")
        }

        // close runners
        Future.sequence(runners.map(_.closeF())).map(_ => ()).futureValue
      },
      forEvery(_)(
        acceptableLogMessageExt(
          additional = Seq(
            "SUBMISSION_SYNCHRONIZER_NOT_READY",
            "No connection available",
            "Is the server running",
            "Connection is not started",
            // The performance runner wraps this error in a "Failed to submit" warning.
            "UNKNOWN_CONTRACT_SYNCHRONIZERS",
            // Netty public server shutdown doesn't always complete within 3s on CI
            // The logs look fine though, so assuming too much load from other tests that delays the shutdown.
            // The 3s shutdown is hard coded in CloseableServer / defaultGracefulShutdownTimeout
            "shutdown did not complete gracefully in allotted",
            // May happen if the sequencer is down while the participant tries to submit a periodic acknowledgement to it
            "Failed to acknowledge clean timestamp (usually because sequencer is down)",
            // A stopped sequencer is blacklisted from leading epochs for a while and, meanwhile, its
            // mempool rejects client requests, so that clients use the other sequencers instead.
            "this node is currently blacklisted",
            // A restarted BFT sequencer rejects its own acknowledgements until its P2P connections
            // reach the dissemination quorum.
            "periodic acknowledgement failed",
          ),
          additionalNonRetryable = Seq(),
        )
      ),
    )

  }

}
