// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.nightly.sequencer

import cats.syntax.option.*
import com.daml.metrics.HistogramDefinition
import com.daml.metrics.api.MetricQualification
import com.daml.metrics.api.testing.InMemoryMetricsFactory.InMemoryMeter
import com.daml.metrics.api.testing.MetricValues
import com.digitalasset.canton.admin.api.client.data.TrafficControlParameters
import com.digitalasset.canton.concurrent.Threading
import com.digitalasset.canton.config
import com.digitalasset.canton.config.RequireTypes.{
  NonNegativeInt,
  NonNegativeLong,
  NonNegativeNumeric,
  PositiveInt,
  PositiveLong,
}
import com.digitalasset.canton.console.{
  LocalInstanceReference,
  LocalMediatorReference,
  LocalParticipantReference,
  LocalSequencerReference,
}
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.integration.bootstrap.NetworkTopologyDescription.MediatorSequencersConfiguration
import com.digitalasset.canton.integration.bootstrap.{
  NetworkBootstrapper,
  NetworkTopologyDescription,
}
import com.digitalasset.canton.integration.performance.NightlyPerformanceBase
import com.digitalasset.canton.integration.plugins.toxiproxy.UseToxiproxy.ToxiproxyConfig
import com.digitalasset.canton.integration.plugins.toxiproxy.{SequencerToPostgres, UseToxiproxy}
import com.digitalasset.canton.integration.plugins.{
  UseBftSequencer,
  UseExternalProcess,
  UsePostgres,
}
import com.digitalasset.canton.integration.tests.TrafficBalanceSupport
import com.digitalasset.canton.integration.tests.performance.BasePerformanceIntegrationTest
import com.digitalasset.canton.integration.tests.performance.BasePerformanceIntegrationTest.defaultConfigs
import com.digitalasset.canton.integration.tests.toxiproxy.ToxiproxyHelpers
import com.digitalasset.canton.integration.{
  ConfigTransform,
  ConfigTransforms,
  EnvironmentDefinition,
  SharedEnvironment,
  TestConsoleEnvironment,
}
import com.digitalasset.canton.logging.{LogEntry, NodeLoggingUtil}
import com.digitalasset.canton.metrics.MetricsConfig.JvmMetrics
import com.digitalasset.canton.metrics.{MetricValue, MetricsConfig, MetricsReporterConfig}
import com.digitalasset.canton.performance.{PerformanceRunner, RateSettings}
import com.digitalasset.canton.sequencing.TrafficControlParameters as InternalTrafficControlParameters
import com.digitalasset.canton.synchronizer.sequencer.{
  BlockSequencerStreamInstrumentationConfig,
  SequencerConfig,
}
import eu.rekawek.toxiproxy.model.ToxicDirection
import monocle.macros.syntax.lens.*
import org.scalatest.Assertion

import java.time.Instant
import scala.concurrent.duration.*
import scala.util.chaining.*

/** Usage:
  *
  * Run in the sbt console:
  * {{{
  * community-app/testOnly *.SequencerCatchUpPerformanceIntegrationTest
  * }}}
  *
  * Check the events/s in the `log` folder after the run:
  *
  * {{{
  * cat canton_test.log | grep 'sequencer4 events/s'
  * }}}
  *
  * More options:
  *
  * Try different options in `SequencerCatchUpPerformanceIntegrationTest` to produce different
  * scenarios.
  *
  * Go through the comments in this PR and comment out/uncomment certain parts to check differences.
  *
  * Working with Prometheus & Grafana:
  *
  *   - Set up the postgres locally, so the test doesn't create the test container each time.
  *     Example envs:
  *
  * {{{
  * export CI=1
  * export POSTGRES_USER=postgres
  * export POSTGRES_PASSWORD=''
  * export POSTGRES_DB=postgres
  * }}}
  *
  *   - Open the `community/app/src/test/resources/examples/13-observability` folder.
  *   - Adjust the `docker-compose-observability.yml` file to reflect your postgres setup.
  *   - Uncomment the integration_tests job in `prometheus/prometheus.yml`
  *   - Run `docker compose -f docker-compose-observability.yml up` (or with `-d` option if you
  *     prefer)
  *   - Change the following settings in the test:
  *
  * {{{
  * private val exposeHttpMetrics = true
  * }}}
  *
  * {{{
  * private val useExternalSequencerProcess = true
  * }}}
  *
  * If there's a problem with the external process, run `sbt dumpClassPath` and try again.
  *
  * You may also want to increase `beforeRestartDurationMillis` so you have a more time to gather
  * the metrics.
  *
  *   - Prometheus: http://localhost:9090/
  *   - Grafana: http://localhost:3000/
  *
  * To check events/s, visit the "canton-network > Sequencer Traffic" diagram.
  *
  * Attaching a profiler:
  *
  *   - Run the tests with `useExternalSequencerProcess` enabled.
  *   - Wait for the sequencer to restart (you can see a new java process)
  *   - Attach a profiler to the new java process. Make sure you stop profiling before the process
  *     stops.
  *
  * Note: scripts/canton-testing/test-sequencer-catchup.sh - which is part of the nightly
  * performance test runner - uses the following environment variables:
  * {{{
  * export NIGHTLY_PERF_RUN=1
  * export CI=1
  * }}}
  */
class SequencerCatchUpPerformanceIntegrationTest
    extends BasePerformanceIntegrationTest
    with NightlyPerformanceBase
    with SharedEnvironment
    with MetricValues
    with TrafficBalanceSupport {

  private val SequencerCatchUpSystemPropertyPrefix = "sequencer-catchup-tests"

  // Manipulate the settings to try different options and scenarios

  // Enable to see metrics in Prometheus or Grafana. For some reason, doesn't work with the 'countBlockEvents' flag
  private val exposeHttpMetrics = false

  // Enable to automatically count events/s, grep 'sequencer4 events/s' after the test run
  // Set to true by default, so we can print the sequencer speed on CircleCI
  private val countBlockEvents = true

  // Enable to run the sequencer in a separate JVM process. Useful if you want to profile the sequencer in isolation
  private val useExternalSequencerProcess = false

  // Enable toxi proxy to simulate the database latency
  private val useToxiProxy = true

  // The duration of load producing before the restart. The bigger the number, the more events will accumulate to catch up with
  private val beforeRestartDurationMillis = 5 * 60000L

  // The max time for the sequencer4 to catch up
  private val afterRestartDurationMillis = beforeRestartDurationMillis / 2

  // Useful to isolate the sequencer4 performance
  private val stopOtherNodesDuringCatchUp = true

  // Keep producing load after catch-up. May result in sequencer4 never catching up, depending on the other settings.
  private val produceLoadAfterRestart = false

  // How long the ledger ends must stay unchanged before the participants count as done processing
  private val ledgerEndsStableFor =
    Option(
      System.getProperty(
        s"$SequencerCatchUpSystemPropertyPrefix.ledger-ends-stable-for-seconds"
      )
    )
      .map(_.toInt.seconds)
      .getOrElse(5.seconds)

  // How long we at the most wait for participants to be idle
  private val participantsUntilIdleTimeout =
    Option(
      System.getProperty(
        s"$SequencerCatchUpSystemPropertyPrefix.participants-until-idle-timeout-minutes"
      )
    )
      .map(_.toInt.minutes)
      .getOrElse(5.minutes)

  private val enableTrafficManagement = true

  // use this flag to turn off debug logging during the catch-up
  private val turnOffDebugLogging = false

  private val metricsConfigTransform: ConfigTransform = config =>
    config
      .focus(_.monitoring.metrics)
      .replace(
        MetricsConfig(
          reporters = Seq(
            MetricsReporterConfig.Prometheus(
              address = "0.0.0.0"
            )
          ),
          jvmMetrics = Some(JvmMetrics(enabled = true)),
          qualifiers = MetricQualification.All,
          histograms = Seq(
            HistogramDefinition(
              name = "*",
              aggregation = HistogramDefinition.Exponential(
                maxBuckets = 160,
                maxScale = 20,
              ),
            )
          ),
        )
      )

  private val streamInstrumentationConfigTransform: ConfigTransform = config =>
    config
      .focus(_.sequencers)
      .modify { sequencers =>
        sequencers.map { case (k, sequencer) =>
          val newSequencer = sequencer.copy(
            sequencer = sequencer.sequencer match {
              case cfg: SequencerConfig.BftSequencer =>
                cfg.copy(
                  block = cfg.block.copy(
                    streamInstrumentation =
                      BlockSequencerStreamInstrumentationConfig(isEnabled = true)
                  )
                )
              case _ =>
                ???
            }
          )

          (k, newSequencer)
        }
      }

  lazy val externalProcessOpt: Option[UseExternalProcess] =
    Option.when(useExternalSequencerProcess)(
      new UseExternalProcess(
        loggerFactory,
        externalSequencers = Set("sequencer4"),
        fileNameHint = this.getClass.getSimpleName,
        configTransforms =
          if (exposeHttpMetrics) Seq(metricsConfigTransform, streamInstrumentationConfigTransform)
          else Seq(streamInstrumentationConfigTransform),
      )
    )

  private val sequencer4Proxy = "sequencer4-to-postgres"

  private val toxiproxyPluginOpt: Option[UseToxiproxy] = Option.when(useToxiProxy)(
    new UseToxiproxy(
      ToxiproxyConfig(proxies = Seq(SequencerToPostgres(sequencer4Proxy, "sequencer4")))
    )
  )

  private lazy val isCi: Boolean = sys.env.isDefinedAt("CI")

  registerPlugin(
    new UsePostgres(
      loggerFactory,
      customMaxConnectionsByNode = Some {
        case "sequencer4" => PositiveInt.tryCreate(10).some
        case _ => PositiveInt.tryCreate(5).some
      },
    )
  )
  toxiproxyPluginOpt.foreach(registerPlugin)
  registerPlugin(new UseBftSequencer(loggerFactory))

  externalProcessOpt.foreach(registerPlugin)

  private def allMediators()(implicit env: TestConsoleEnvironment): Seq[LocalMediatorReference] = {
    import env.*
    Seq(mediator1, mediator2, mediator3, mediator4, lm("mediator5"))
  }

  override lazy val environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition
      .buildBaseEnvironmentDefinition(
        numParticipants = 2,
        numSequencers = 4,
        numMediators = 5,
      )
      .pipe(performanceBenchmarkEnrichmentIfNightly)
      .withManualStart
      .withTeardown { _ =>
        toxiproxyPluginOpt.foreach { toxiproxyPlugin =>
          ToxiproxyHelpers.removeAllProxies(
            toxiproxyPlugin.runningToxiproxy.controllingToxiproxyClient
          )
        }
      }
      .withSetup { implicit env =>
        import env.*

        allMediators().foreach(_.start())

        sequencer1.start()
        sequencer2.start()
        sequencer3.start()
        startSequencer()

        participant1.start()
        participant2.start()

        allMediators().foreach(m =>
          clue(s"${m.name} wait for ready for init") {
            m.health.wait_for_ready_for_initialization()
          }
        )

        sequencer1.health.wait_for_ready_for_initialization()
        sequencer2.health.wait_for_ready_for_initialization()
        sequencer3.health.wait_for_ready_for_initialization()

        val seq4 = if (useExternalSequencerProcess) remoteSequencer4 else sequencer4
        seq4.health.wait_for_ready_for_initialization()
      }
      .withNetworkBootstrap { implicit env =>
        import env.*

        val seq4 = if (useExternalSequencerProcess) remoteSequencer4 else sequencer4
        val allMediators_ = allMediators()
        new NetworkBootstrapper(
          NetworkTopologyDescription(
            daName,
            synchronizerOwners = Seq(sequencer1, sequencer2, sequencer3, seq4),
            synchronizerThreshold = PositiveInt.one,
            sequencers = Seq(sequencer1, sequencer2, sequencer3, seq4),
            mediators = allMediators_,
            overrideMediatorToSequencers = Some(
              allMediators_.map { mediator =>
                // Make sure both mediators are connected the first sequencer to avoid the SEQUENCER_SUBSCRIPTION_LOST warning
                // And flaky results (load produced super slowly from time to time)
                mediator -> MediatorSequencersConfiguration(
                  Seq(sequencer1),
                  trustThreshold = PositiveInt.one,
                  livenessMargin = NonNegativeInt.zero,
                )
              }.toMap
            ),
            mediatorThreshold = allMediators_.length - 1,
          )
        )
      }
      .addConfigTransforms { config =>
        config
          .focus(_.parameters.enableAdditionalConsistencyChecks)
          .replace(false)
          .focus(_.participants)
          .each
          .modify(
            _.focus(_.parameters.ledgerApiServer.indexer.ingestionParallelism)
              .replace(NonNegativeNumeric.tryCreate(2))
          )
      }
      .addConfigTransform(
        _.focus(_.monitoring.metrics.cardinality).replace(PositiveInt.tryCreate(20_000))
      )
      .addConfigTransform(
        ConfigTransforms.updateAllParticipantConfigs_(
          _.focus(_.parameters.engine.enableAdditionalConsistencyChecks)
            .replace(false)
        )
      )
      // The nightly job enables expensive checks (CANTON_ENABLE_EXPENSIVE_CHECKS), which would skew the measurements
      .addConfigTransform(ConfigTransforms.toggleCantonAcsConsistencyChecks(enable = false))
      .addConfigTransform(ConfigTransforms.toggleTopologyStateConsistencyChecks(enable = false))
      .addConfigTransform(streamInstrumentationConfigTransform)
      .addConfigTransform(
        if (exposeHttpMetrics && !useExternalSequencerProcess) metricsConfigTransform
        else identity
      )

  private val testLogger = loggerFactory.getLogger(getClass)

  private val BlockEventsMetricName = "daml.sequencer.block.events"

  private val trafficControlParameters = TrafficControlParameters(
    maxBaseTrafficAmount = NonNegativeNumeric.tryCreate(1L),
    readVsWriteScalingFactor = InternalTrafficControlParameters.DefaultReadVsWriteScalingFactor,
    maxBaseTrafficAccumulationDuration = config.PositiveFiniteDuration.ofSeconds(10L),
    setBalanceRequestSubmissionWindowSize = config.PositiveFiniteDuration.ofMinutes(5L),
    enforceRateLimiting = true,
    baseEventCost = NonNegativeLong.tryCreate(1),
    freeConfirmationResponses = true,
  )

  def blockEventCount(sequencer: LocalSequencerReference): Long =
    sequencer.underlying.value.sequencer.metrics.block.blockEvents match {
      case meter: InMemoryMeter =>
        meter.valuesWithContext.values.sum
      // With metrics reporters configured (e.g. the CSV reporter of the nightly runs), the meters are
      // OpenTelemetry ones, so read their current values through the on-demand metrics reader
      case _ =>
        sequencer.metrics
          .list(BlockEventsMetricName)
          .getOrElse(BlockEventsMetricName, Seq.empty)
          .collect { case point: MetricValue.LongPoint => point.value }
          .sum
    }

  "Test the speed of the sequencer catch-up" in { implicit env =>
    import env.*

    val (p1Config, p2Config) =
      defaultConfigs(
        0,
        participant1,
        participant2,
        rateSettings = RateSettings.defaults,
        // Any big number, we control the duration with other settings (private vals of this class)
        totalCycles = 1000000000,
      )

    val runnerP1 =
      new PerformanceRunner(
        p1Config,
        testMetricsFactoryIfNightly(environment),
        loggerFactory.append("participant", "participant1"),
      )
    val runnerP2 =
      new PerformanceRunner(
        p2Config,
        testMetricsFactoryIfNightly(environment),
        loggerFactory.append("participant", "participant2"),
      )

    val runners = Seq(runnerP1, runnerP2)

    clue("participant1 connects to sequencer1") {
      participant1.synchronizers.connect_local(sequencer1, daName)
    }
    clue("participant2 connects to sequencer1") {
      participant2.synchronizers.connect_local(sequencer1, daName)
    }

    if (enableTrafficManagement) {
      initializedSynchronizers.foreach { case (_, synchronizer) =>
        synchronizer.synchronizerOwners.foreach { owner =>
          owner.topology.synchronizer_parameters.propose_update(
            synchronizerId = synchronizer.synchronizerId,
            _.update(
              trafficControl = Some(trafficControlParameters)
            ),
          )
        }
      }

      val balance = PositiveLong.tryCreate(Long.MaxValue)

      updateBalanceForMember(participant1, balance)
      updateBalanceForMember(participant2, balance)
      allMediators().foreach(
        updateBalanceForMember(_, balance)
      )

    }

    // ping both participants
    participant2.health.ping(participant1.id)
    participant1.health.ping(participant2.id)

    testLogger.info("sequencer4 STOPPING")
    stopSequencer()

    runners.foreach(env.environment.addUserCloseable(_))

    // the pre-allocated parties are used
    val measurements =
      startMeasuringPartyUpdatesIfNightly(
        participants,
        metricName = "canton.transactions-emitted",
        preAllocatePartyMap = Map(
          participant1 -> p1Config.localRoles.map(_.name),
          participant2 -> p2Config.localRoles.map(_.name),
        ),
      )

    // Time of the test is controlled in the private vals of the class
    runners.foreach(_.startup().discard)

    Threading.sleep(beforeRestartDurationMillis)

    if (!produceLoadAfterRestart) {
      runners.foreach(_.close())
      measurements.foreach(_.close())
    }

    if (stopOtherNodesDuringCatchUp) {
      // Stopping a participant while it processes a transaction leaves contracts without Ledger API
      // events until crash recovery. The participants are not restarted, so the Ledger API store
      // integrity check at the end of the test would report these contracts as not pruned.
      if (!produceLoadAfterRestart) waitUntilParticipantsAreIdle(Seq(participant1, participant2))
      participant1.stop()
      participant2.stop()
      allMediators().foreach(_.stop())
    }

    loggerFactory.assertLoggedWarningsAndErrorsSeq(
      {
        testLogger.info("sequencer4 RESTARTING")

        // enable db toxiproxy
        toxiproxyPluginOpt.foreach { toxiproxyPlugin =>
          val proxy = toxiproxyPlugin.runningToxiproxy.getProxy(sequencer4Proxy)
          val client = proxy
            .valueOrFail("must be here")
            .underlying
          client.toxics().latency("sequencer-db", ToxicDirection.UPSTREAM, 3)
        }

        if (turnOffDebugLogging)
          NodeLoggingUtil.setLevel(level = "INFO")
        startSequencer()

        val before = Instant.now()
        val seq2EventCountBeforeOpt: Option[Long] =
          // The metrics of an external sequencer process are not available in this JVM
          if (exposeHttpMetrics || !countBlockEvents || useExternalSequencerProcess) None
          else Some(blockEventCount(sequencer4))

        def instantToSeconds(instant: Instant): Double =
          instant.getEpochSecond.toDouble + (instant.getNano.toDouble / 1000_000_000)

        seq2EventCountBeforeOpt match {
          case Some(seq2EventCountBefore) =>
            eventually(
              timeUntilSuccess = afterRestartDurationMillis milliseconds,
              // Not shorter: reading OpenTelemetry metrics collects all metrics of the environment
              maxPollInterval = 500 milliseconds,
            ) {
              val seq1EventCount = blockEventCount(sequencer1)
              val seq4EventCount = blockEventCount(sequencer4)

              testLogger.info(
                s"Checking if sequencer4 has caught up. sequencer1 events: $seq1EventCount, sequencer4 events: $seq4EventCount"
              )

              // seq2 has caught up if it has seen all events.
              // it may see more in case of shutdown during async processing
              val seq2CaughtUp = seq4EventCount >= seq1EventCount

              assert(seq2CaughtUp)

              if (seq2CaughtUp) {
                val now = Instant.now()
                val processedEventCount = seq4EventCount - seq2EventCountBefore
                val eventsPerSec =
                  processedEventCount.toDouble / (instantToSeconds(now) - instantToSeconds(before))

                val logMessage =
                  f"sequencer4 events/s: $eventsPerSec%.2f, processed events: $processedEventCount"
                testLogger.info(logMessage)

                // Ugly solution to print the sequencer speed on CircleCI
                // Grepping the log files won't work since the log files are gzipped after the tests
                if (isCi) println(logMessage)
              }
            }
          case None =>
            Threading.sleep(afterRestartDurationMillis)
        }
        testLogger.info("sequencer4 COMPLETED")
        if (turnOffDebugLogging)
          NodeLoggingUtil.setLevel(level = "DEBUG")
      },
      LogEntry.assertLogSeq(
        mustContainWithClue = Seq.empty,
        // Circuit-breaker-related warn logs are allowed
        mayContain = Seq(
          _.warningMessage should include(
            "Instrument daml.sequencer.block.events has exceeded the maximum allowed cardinality"
          ),
          _.warningMessage should include(
            "Sequencer is unhealthy, so disconnecting all members. Overloaded. Can't receive requests at the moment"
          ),
          _.warningMessage should include(
            "Could not send a time-advancing message: RequestRefused"
          ),
          _.errorMessage should include("periodic acknowledgement failed"),
        ),
      ),
    )

    if (produceLoadAfterRestart) {
      runners.foreach(_.close())
      measurements.foreach(_.close())
    }
  }

  private def updateBalanceForMember(
      instance: LocalInstanceReference,
      newBalance: PositiveLong,
  )(implicit env: TestConsoleEnvironment): Assertion =
    updateBalanceForMember(
      instance,
      newBalance,
      () => (),
    )

  private def startSequencer()(implicit env: FixtureParam): Unit = {
    import env.*

    externalProcessOpt match {
      case Some(externalProcess) =>
        externalProcess.start("sequencer4")
        assert(externalProcess.isRunning("sequencer4"))
      case None =>
        sequencer4.start()
        assert(sequencer4.is_running)
    }
  }

  /** Waits until the participants have no submissions or requests in flight and their ledger ends
    * have not moved for `ledgerEndsStableFor`, i.e. everything submitted before is processed and
    * indexed.
    */
  private def waitUntilParticipantsAreIdle(
      localParticipants: Seq[LocalParticipantReference]
  )(implicit env: FixtureParam): Unit = {
    import env.*
    eventually(timeUntilSuccess = participantsUntilIdleTimeout) {
      localParticipants.filter(_.health.count_in_flight(daName).exists) shouldBe empty
      val ledgerEndsBefore = localParticipants.map(_.ledger_api.state.end())
      Threading.sleep(ledgerEndsStableFor.toMillis)
      localParticipants.map(_.ledger_api.state.end()) shouldBe ledgerEndsBefore
    }
  }

  private def stopSequencer()(implicit env: FixtureParam): Unit = {
    import env.*

    externalProcessOpt match {
      case Some(externalProcess) =>
        externalProcess.kill("sequencer4")
        assert(!externalProcess.isRunning("sequencer4"))
      case None =>
        sequencer4.stop()
        assert(!sequencer4.is_running)
    }
  }
}
