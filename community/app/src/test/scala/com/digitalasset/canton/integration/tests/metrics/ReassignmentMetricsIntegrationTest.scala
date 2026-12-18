// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.metrics

import com.daml.metrics.MetricsFilterConfig
import com.daml.metrics.api.MetricQualification
import com.digitalasset.canton.UniquePortGenerator
import com.digitalasset.canton.config.CantonRequireTypes.InstanceName
import com.digitalasset.canton.config.NonNegativeFiniteDuration
import com.digitalasset.canton.console.LocalParticipantReference
import com.digitalasset.canton.integration.plugins.UseBftSequencer.MultiSynchronizer
import com.digitalasset.canton.integration.plugins.{UseBftSequencer, UsePostgres}
import com.digitalasset.canton.integration.tests.examples.IouSyntax
import com.digitalasset.canton.integration.util.AutomaticAssignment
import com.digitalasset.canton.integration.{
  CommunityIntegrationTest,
  ConfigTransforms,
  EnvironmentDefinition,
  SharedEnvironment,
}
import com.digitalasset.canton.metrics.{MetricValue, MetricsConfig, MetricsReporterConfig}
import com.digitalasset.canton.protocol.LfContractId
import com.digitalasset.canton.version.ProtocolVersion
import monocle.macros.syntax.lens.*

import scala.jdk.CollectionConverters.*

final class ReassignmentMetricsIntegrationTest
    extends CommunityIntegrationTest
    with SharedEnvironment {
  registerPlugin(new UsePostgres(loggerFactory))
  registerPlugin(
    new UseBftSequencer(
      loggerFactory,
      sequencerGroups = MultiSynchronizer(
        Seq(Set("sequencer1"), Set("sequencer2")).map(_.map(InstanceName.tryCreate))
      ),
    )
  )

  private val metricsPrefix = "daml.participant.sync.reassignments"

  override def environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition.P2_S1M1_S1M1
      .addConfigTransform(ConfigTransforms.disableAutomaticAssignment)
      .addConfigTransforms(
        ConfigTransforms.enableMultiSynchronizerTopologyFeatureFlag,
        // Only participant2 submits automatic assignments, immediately after the unassignment
        ConfigTransforms.updateParticipantConfig("participant2")(
          _.focus(_.parameters.reassignmentsConfig.enableAutomaticAssignment)
            .replace(true)
            .focus(_.parameters.reassignmentsConfig.automaticAssignmentDelay)
            .replace(NonNegativeFiniteDuration.Zero)
        ),
        _.focus(_.monitoring.metrics)
          .replace(
            MetricsConfig(
              qualifiers = MetricQualification.All,
              reporters = Seq(
                MetricsReporterConfig.Prometheus(
                  port = UniquePortGenerator.next,
                  filters = Seq(MetricsFilterConfig(metricsPrefix)),
                )
              ),
            )
          ),
      )
      .withSetup { implicit env =>
        import env.*

        participants.all.synchronizers.connect_local(sequencer1, alias = daName)
        participants.all.synchronizers.connect_local(sequencer2, alias = acmeName)
        Seq(daId, acmeId)
          .foreach(psid => participants.all.dars.upload(CantonExamplesPath, synchronizerId = psid))

        // Disable automatic assignment
        AutomaticAssignment.disable(Seq(sequencer2), acmeId)
      }

  /** Returns the number of submissions recorded with the given origin, by type, source and target.
    */
  private def submissionsByOrigin(
      participant: LocalParticipantReference,
      origin: String,
  ): Map[(String, String, String), Long] =
    participant.metrics
      .list(metricsPrefix)
      .getOrElse(s"$metricsPrefix.submitted", Seq.empty)
      .collect {
        case point: MetricValue.LongPoint if point.attributes.get("origin").contains(origin) =>
          val attributes = point.attributes
          (attributes("type"), attributes("source"), attributes("target")) -> point.value
      }
      .toMap

  "Reassignment metrics" should {
    "be recorded with the values and labels each one is meant to carry" in { implicit env =>
      import env.*

      val party = participant1.adminParty
      val ious = Seq(1.0, 2.0).map(amount =>
        IouSyntax.createIou(participant1, Some(daId))(party, party, amount)
      )

      // Two contracts in one request, so that the batch size cannot be confused with a request count
      val cids = ious.map(iou => LfContractId.assertFromString(iou.id.contractId))

      val startNanos = System.nanoTime()
      participant1.ledger_api.commands.submit_reassign(party, cids, daId, acmeId)

      val source = daId.logical.toProtoPrimitive
      val target = acmeId.logical.toProtoPrimitive

      // The counters are incremented after the command returns.
      eventually() {
        val metrics = participant1.metrics.list(metricsPrefix)

        def valuesOf(name: String): Seq[MetricValue] =
          metrics.getOrElse(s"$metricsPrefix.$name", fail(s"No metric $metricsPrefix.$name"))

        // One counter carries both the unassignment and the assignment, told apart by `type`
        def assertCounter(name: String, labels: (String, String)*): Unit =
          withClue(s"$name{${labels.map { case (k, v) => s"$k=$v" }.mkString(",")}}: ") {
            val matching = valuesOf(name).collect {
              case point: MetricValue.LongPoint if labels.forall { case (key, expected) =>
                    point.attributes.get(key).contains(expected)
                  } =>
                point
            }
            inside(matching) { case Seq(point) =>
              point.value shouldBe 1L
              // A label this metric does not carry must be absent, not present and empty
              val labelled = labels.map { case (key, _) => key }
              forAll(Set("source", "target") -- labelled)(key =>
                point.attributes.keySet should not contain key
              )
            }
          }

        forAll(Seq("unassignment", "assignment")) { reassignmentType =>
          val labels = Seq("type" -> reassignmentType, "source" -> source, "target" -> target)
          assertCounter("submitted", (labels :+ ("origin" -> "manual"))*)
          assertCounter("finalized", labels*)
        }
        forAll(Seq("unassignment", "assignment")) { reassignmentType =>
          assertCounter("requests", "type" -> reassignmentType)

          // The unassignment and the assignment of one reassignment carry the same contracts
          val histograms = valuesOf("batch-size").collect {
            case histogram: MetricValue.Histogram
                if histogram.attributes.get("type").contains(reassignmentType) =>
              histogram
          }
          inside(histograms) { case Seq(histogram) =>
            histogram.count shouldBe 1L
            histogram.sum shouldBe 2.0
          }
        }

        forAll(Seq("unassignment.local-target-timestamp-lag", "duration")) { name =>
          inside(valuesOf(name)) { case Seq(histogram: MetricValue.Histogram) =>
            histogram.count shouldBe 1L
            histogram.attributes.get("source").value shouldBe source
            histogram.attributes.get("target").value shouldBe target
          }
        }

        // The duration is in milliseconds, and the reassignment took place since `startNanos`
        inside(valuesOf("duration")) { case Seq(histogram: MetricValue.Histogram) =>
          val elapsedMillis = (System.nanoTime() - startNanos) / 1000000.0
          histogram.sum should (be > 0.0 and be <= elapsedMillis)
        }
      }
    }

    "record the reassignments needed to submit a transaction" in { implicit env =>
      import env.*

      val party = participant1.adminParty
      val iou = IouSyntax.createIou(participant1, Some(daId))(party, party)

      // The contract is on da, so the router reassigns it to acme before submitting the transaction
      participant1.ledger_api.javaapi.commands.submit(
        Seq(party),
        iou.id.exerciseArchive().commands().asScala.toSeq,
        synchronizerId = Some(acmeId),
      )

      val source = daId.logical.toProtoPrimitive
      val target = acmeId.logical.toProtoPrimitive
      eventually() {
        submissionsByOrigin(participant1, "automatic") shouldBe Map(
          ("unassignment", source, target) -> 1L,
          ("assignment", source, target) -> 1L,
        )
      }
    }

    "record the automatic assignments" onlyRunWithOrGreaterThan ProtocolVersion.v37 in {
      implicit env =>
        import env.*

        val payer = participant1.adminParty
        val owner = participant2.parties.enable("owner", synchronizer = daName)
        participant2.parties.enable("owner", synchronizer = acmeName)
        val iou = IouSyntax.createIou(participant1, Some(daId))(payer, owner)

        participant1.ledger_api.commands.submit_unassign(
          payer,
          Seq(LfContractId.assertFromString(iou.id.contractId)),
          daId,
          acmeId,
        )

        val source = daId.logical.toProtoPrimitive
        val target = acmeId.logical.toProtoPrimitive
        eventually() {
          // An automatic assignment that is retried is recorded once per attempt
          inside(submissionsByOrigin(participant2, "automatic-assignment").toSeq) {
            case Seq((labels, count)) =>
              labels shouldBe ("assignment", source, target)
              count should be >= 1L
          }
        }
        submissionsByOrigin(participant1, "automatic-assignment") shouldBe empty

        // Wait for the assignment to complete
        eventually() {
          participant1.ledger_api.state.acs
            .of_party(payer)
            .filter(_.contractId == iou.id.contractId)
            .loneElement
            .synchronizerId shouldBe Some(acmeId.logical)
        }
    }
  }
}
