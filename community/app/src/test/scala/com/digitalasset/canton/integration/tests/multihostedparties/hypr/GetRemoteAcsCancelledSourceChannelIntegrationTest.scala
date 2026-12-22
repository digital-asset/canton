// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.multihostedparties.hypr

import com.digitalasset.canton.console.CommandFailure
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.integration.plugins.{UseBftSequencer, UsePostgres}
import com.digitalasset.canton.integration.tests.multihostedparties.hypr.PartyHostingStateTestHelpers.freezeParty
import com.digitalasset.canton.integration.{
  CommunityIntegrationTest,
  ConfigTransforms,
  EnvironmentDefinition,
  SharedEnvironment,
}
import com.digitalasset.canton.logging.SuppressionRule
import com.digitalasset.canton.participant.party.AcsReplicationTestInterceptorImpl
import com.digitalasset.canton.synchronizer.sequencer.config.SequencerChannelConfig
import com.digitalasset.canton.topology.Party
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.canton.{HasTempDirectory, config}
import com.digitalasset.nonempty.NonEmpty
import monocle.macros.syntax.lens.*
import org.slf4j.event.Level

import scala.concurrent.duration.DurationInt

/** Documents that after get_remote_acs is cancelled, the source participant keeps occupying a
  * sequencer channel: whenever the channel TTL closes its channel, it reconnects and waits for the
  * target participant on a new one.
  *
  * The target participant never requests contracts (test interceptor), so that the call is
  * cancelled before the end of the ACS. The channel TTL is 5 seconds, to observe several expiries.
  */
final class GetRemoteAcsCancelledSourceChannelIntegrationTestPostgres
    extends CommunityIntegrationTest
    with HasTempDirectory
    with SharedEnvironment {

  registerPlugin(new UseBftSequencer(loggerFactory))
  registerPlugin(new UsePostgres(loggerFactory))

  private val channelTtl = config.PositiveFiniteDuration(5.seconds)

  private var alice: Party = _

  override lazy val environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition.P2_S1M1
      .addConfigTransforms(
        ConfigTransforms.setAcsReplicationTestInterceptors(
          NonEmpty(
            Map,
            "participant2" -> (() =>
              AcsReplicationTestInterceptorImpl.targetParticipantProceedsIf(_ => false)
            ),
          )
        )*
      )
      .addConfigTransforms(
        ConfigTransforms.updateAllSequencerConfigs_(
          _.focus(_.parameters.sequencerChannelSupport)
            .replace(Some(SequencerChannelConfig(sequencerChannelTtl = channelTtl)))
        )
      )
      .withSetup { implicit env =>
        import env.*

        participants.all.synchronizers.connect_local(sequencer1, daName)
        alice =
          participant1.parties.testing.enable("alice", synchronizeParticipants = Seq(participant2))
      }

  "Freeze Alice on P2" onlyRunWithOrGreaterThan ProtocolVersion.v38 in { implicit env =>
    import env.*

    freezeParty(
      alice,
      partyParticipant = participant1,
      targetParticipant = participant2,
      synchronizerId = daId,
      observers = Seq(participant1, participant2),
    ).discard
  }

  "After get_remote_acs is cancelled, the source participant reconnects whenever the channel TTL closes its channel" onlyRunWithOrGreaterThan ProtocolVersion.v38 in {
    implicit env =>
      import env.*

      val cancelled = "is cancelled by the get_remote_acs caller"

      loggerFactory.assertLogsSeq(SuppressionRule.LevelAndAbove(Level.INFO))(
        {
          a[CommandFailure] should be thrownBy participant2.parties.get_remote_acs(
            Seq(alice.partyId),
            daId,
            participant1,
            participant2.parties.get_party_freezing_time(alice.partyId, daId),
            getRemoteAcsFilePath = tempDirectory.toTempFile("canton-remote-acs.gz").file.toString,
            timeout = config.NonNegativeDuration.ofSeconds(15),
          )
          eventually(timeUntilSuccess = channelTtl.underlying * 6) {
            val afterCancellation =
              loggerFactory.fetchRecordedLogEntries.dropWhile(!_.message.contains(cancelled))
            val ttlExpiries =
              afterCancellation.count(_.message.contains("because the channel TTL expired"))
            val sourceReconnects = afterCancellation.count(entry =>
              entry.loggerName.contains("AcsReplicator") && entry.loggerName.contains(
                "participant1"
              ) &&
                entry.message.contains("reconnected to sequencer")
            )
            ttlExpiries should be >= 2
            sourceReconnects should be >= 2
          }
          // Stopping the source participant closes its last channel.
          participant1.stop()
        },
        entries => {
          val warningsAndErrors = entries.filterNot(_.level == Level.INFO)
          forExactly(1, warningsAndErrors)(_.message should include("CONSOLE_COMMAND_TIMED_OUT"))
          forEvery(warningsAndErrors)(
            _.message should (include("CANCELLED: client cancelled") or include(cancelled) or
              include("CONSOLE_COMMAND_TIMED_OUT"))
          )
        },
      )
  }
}
