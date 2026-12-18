// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests

import com.digitalasset.base.error.utils.DecodedCantonError
import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.console.ParticipantReference
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.examples.java.iou.{Amount, Iou}
import com.digitalasset.canton.integration.plugins.{UseBftSequencer, UsePostgres}
import com.digitalasset.canton.integration.{
  CommunityIntegrationTest,
  ConfigTransforms,
  EnvironmentDefinition,
  SharedEnvironment,
  TestConsoleEnvironment,
}
import com.digitalasset.canton.logging.SuppressingLogger.LogEntryOptionality
import com.digitalasset.canton.participant.protocol.TransactionProcessor.SubmissionErrors.MalformedRequest
import com.digitalasset.canton.util.ResourceUtil.withResource
import monocle.macros.syntax.lens.*

import java.util.UUID
import scala.concurrent.Future
import scala.jdk.CollectionConverters.*

sealed abstract class MaxRequestSizeCrashIntegrationTest
    extends CommunityIntegrationTest
    with SharedEnvironment {

  override def environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition.P1_S2M2
      .addConfigTransforms(
        // Disable retries in the ping service so that any submission error is reported reliably
        // This makes the log messages more deterministic.
        ConfigTransforms.updateAllParticipantConfigs_(
          _.focus(_.parameters.adminWorkflow.retries).replace(false)
        )
      )
      .withSetup { implicit env =>
        import env.*
        participants.all.synchronizers.connect_local(sequencer1, alias = daName)
      }

  final private def setOverrideMaxRequestSizeWithNewEnv(
      oldEnv: TestConsoleEnvironment,
      overrideMaxRequestSize: NonNegativeInt,
  )(f: TestConsoleEnvironment => Unit): Unit = {
    stop(oldEnv)
    val newEnv = manualCreateEnvironmentWithPreviousState(
      oldEnv.actualConfig,
      _ =>
        ConfigTransforms.applyMultiple(
          Seq(
            ConfigTransforms
              .updateAllSequencerConfigs_(
                _.focus(_.publicApi.overrideMaxRequestSize)
                  .replace(Some(overrideMaxRequestSize))
              ),
            ConfigTransforms
              .updateAllMediatorConfigs_(
                _.focus(_.sequencerClient.overrideMaxRequestSize)
                  .replace(Some(overrideMaxRequestSize))
              ),
            ConfigTransforms.updateAllParticipantConfigs_(
              _.focus(_.sequencerClient.overrideMaxRequestSize)
                .replace(Some(overrideMaxRequestSize))
            ),
          )
        )(oldEnv.actualConfig),
    )
    withResource(newEnv) { env =>
      handleStartupLogs(restart(newEnv))
      f(env)
    }
  }

  final private def stop(implicit env: TestConsoleEnvironment): Unit = {
    import env.*
    // user-manual-entry-begin: StopCanton
    participants.all.synchronizers.disconnect(daName)
    nodes.local.stop()
    // user-manual-entry-end: StopCanton
  }

  final private def restart(implicit env: TestConsoleEnvironment): Unit = {
    import env.*
    // user-manual-entry-begin: RestartCanton
    nodes.local.start()
    participants.all.synchronizers.reconnect_all()
    // user-manual-entry-end: RestartCanton
  }

  // High request size
  private val overrideMaxRequestSize = NonNegativeInt.tryCreate(30_000)
  // Too low to allow the create command below to succeed. High enough for parameters to be updatable
  // (also with ML-DSA signatures) and for time-advancing messages.
  private val lowMaxRequestSize = NonNegativeInt.tryCreate(10_000)

  "Canton" should {
    "recover from failure due to too small request size " in { implicit env =>
      import env.*

      def submitCommand(p: ParticipantReference) = {
        val commandId = s"submit-async-iou-${UUID.randomUUID().toString}"
        val party = p.adminParty.toProtoPrimitive

        val commandF = Future {
          p.ledger_api.javaapi.commands.submit(
            Seq(p.adminParty),
            new Iou(
              party,
              party,
              new Amount(BigDecimal(1).bigDecimal, "x" * 2 * lowMaxRequestSize.unwrap),
              List.empty.asJava,
            ).create.commands.asScala.toSeq,
            commandId = commandId,
          )
        }

        (commandId, commandF)
      }

      participant1.dars.upload(CantonTestsPath)

      // verify the ping is successful
      participant1.health.ping(participant1)

      loggerFactory.assertLogsUnorderedOptional(
        {
          // change maxRequestSize
          synchronizerOwners1.foreach(
            _.topology.synchronizer_parameters
              .propose_update(
                synchronizerId = daId,
                _.update(maxRequestSize = lowMaxRequestSize.unwrap),
              )
          )

          eventually() {
            forAll(nodes.all) {
              _.topology.synchronizer_parameters
                .latest(daId)
                .maxRequestSize
                .value shouldBe lowMaxRequestSize.unwrap
            }
          }

          val matchError =
            s"MaxViewSizeExceeded\\(view size .bytes. = .*, max request size configured .bytes. = .*\\)."

          val (commandId, _) = submitCommand(env.participant1)

          eventually() {
            val completion = participant1.ledger_api.completions
              .list(
                partyId = participant1.adminParty,
                atLeastNumCompletions = 1,
                beginOffsetExclusive = 0L,
                filter = _.commandId == commandId,
              )
              .headOption
              .value
            val status = completion.status.value
            val deserializedError = DecodedCantonError.fromGrpcStatus(status).value
            val reason = deserializedError.context.get("reason").value
            deserializedError.code.id shouldBe MalformedRequest.id
            reason should include regex matchError
          }

          // restart Canton with overrideMaxRequestSize, so that max request size can be increased
          setOverrideMaxRequestSizeWithNewEnv(env, overrideMaxRequestSize) { implicit newEnv =>
            import newEnv.*
            // we verify that the dynamic parameter is still set to the low value.
            // The environment teardown kills the node processes but leaves
            // the topology store intact, so the newly booted node finds the latest
            // transaction and returns the value from there.
            forAll(nodes.all)(
              _.topology.synchronizer_parameters.latest(daId).maxRequestSize == lowMaxRequestSize
            )

            val newMaxRequestSize = NonNegativeInt.tryCreate(60_000)
            newMaxRequestSize should not be lowMaxRequestSize

            synchronizerOwners1.foreach(
              _.topology.synchronizer_parameters
                .propose_update(synchronizerId = daId, _.update(maxRequestSize = newMaxRequestSize))
            )

            eventually() {
              forAll(nodes.all) { member =>
                member.topology.synchronizer_parameters
                  .latest(daId)
                  .maxRequestSize shouldBe newMaxRequestSize
              }
            }

            stop(newEnv)
          }
        },
        LogEntryOptionality.Required -> (_.errorMessage should include(
          "INVALID_ARGUMENT/MALFORMED_REQUEST"
        )),
        LogEntryOptionality.OptionalMany -> (_.warningMessage should include(
          "Could not send a time-advancing message"
        )),
        LogEntryOptionality.OptionalMany -> (_.warningMessage should include(
          "is larger than max allowed"
        )),
      )

      // Use the old env (without the override), submission should work
      // The suppression wraps the whole `eventually`: CantonBFT keeps warning about oversized messages
      // in the background until the new max request size is active, including between retries.
      loggerFactory.assertLogsUnorderedOptional(
        eventually(retryOnTestFailuresOnly = false) {
          // CantonBFT might still be in the epoch before the new topology is active, so we might have to retry until it goes to next epoch
          restart

          val (_, submissionF) = submitCommand(participant1)
          submissionF.futureValue.discard
        },
        LogEntryOptionality.OptionalMany -> (_.warningMessage should include(
          s"but it exceeds the maximum (${lowMaxRequestSize.value}), rejecting"
        )),
        LogEntryOptionality.OptionalMany -> (_.warningMessage should include(
          "is larger than max allowed"
        )),
        LogEntryOptionality.OptionalMany -> (_.warningMessage should include(
          "Could not send a time-advancing message"
        )),
        // Failed attempts are reported to the console as backpressure
        LogEntryOptionality.OptionalMany -> (_.errorMessage should include(
          "SEQUENCER_BACKPRESSURE"
        )),
      )
    }
  }
}

class MaxRequestSizeCrashBftOrderingIntegrationIntegrationTestPostgres
    extends MaxRequestSizeCrashIntegrationTest {
  registerPlugin(new UsePostgres(loggerFactory))
  registerPlugin(new UseBftSequencer(loggerFactory))
}
