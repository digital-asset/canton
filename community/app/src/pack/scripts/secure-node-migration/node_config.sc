// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Shared library for scripts in the same directory. Do not run this on its own.
// Provides helpers for:
// - Managing participant node connections
// - Disabling and restoring settings during a run (automatic pruning and auto-reconnect)

import com.digitalasset.canton.SynchronizerAlias
import com.digitalasset.canton.console.ParticipantReference
import com.digitalasset.canton.topology.PhysicalSynchronizerId

/** The synchronizer that the node is connected to through the alias */
def connectedPsid(node: ParticipantReference, alias: SynchronizerAlias): PhysicalSynchronizerId =
  node.synchronizers
    .list_connected()
    .find(_.synchronizerAlias == alias)
    .getOrElse(sys.error(s"${node.name} is not connected to $alias"))
    .physicalSynchronizerId

/** Fails unless the node is connected through the alias and to nothing else, nor would reconnect to anything else */
def requireConnectedOnlyTo(node: ParticipantReference, alias: SynchronizerAlias): PhysicalSynchronizerId = {
  val others = node.synchronizers.list_connected().map(_.synchronizerAlias).filter(_ != alias)
  if (others.nonEmpty)
    sys.error(
      s"${node.name} is also connected to ${others.map(_.unwrap).mkString(", ")}: " +
        "disconnect it from them, turn their auto-reconnect off, then run this again"
    )
  val autoReconnecting = node.synchronizers
    .list_registered()
    .map { case (config, _, _) => config }
    .filter(config => config.synchronizerAlias != alias && !config.manualConnect)
  if (autoReconnecting.nonEmpty)
    sys.error(
      s"${node.name} reconnects by itself to ${autoReconnecting.map(_.synchronizerAlias.unwrap).mkString(", ")}: " +
        "turn their auto-reconnect off, then run this again"
    )
  connectedPsid(node, alias)
}

/** Fails unless this console can use the ledger API of the nodes, for example for lack of a token */
def requireLedgerApi(nodes: ParticipantReference*): Unit =
  nodes.foreach(_.ledger_api.state.end())

/** Runs `body` with the automatic pruning of the node off. Restores it if `body` succeeds, else logs how to */
def withAutoPruningOff[A](node: ParticipantReference)(body: => A): A = {
  val schedule = node.pruning.get_participant_schedule()
  def restore(): Unit = schedule.foreach(p =>
    node.pruning.set_participant_schedule(
      p.schedule.cron,
      p.schedule.maxDuration,
      p.schedule.retention,
      p.pruneInternallyOnly,
    )
  )
  try {
    schedule.foreach { p =>
      logger.info(s"Turning off the automatic pruning of ${node.name} (the schedule was $p)")
      node.pruning.clear_schedule()
    }
    val result = body
    restore()
    result
  } catch {
    case e: Throwable =>
      schedule.foreach(p =>
        logger.error(
          s"Restore the automatic pruning of ${node.name}: ${node.name}.pruning.set_participant_schedule(" +
            s""""${p.schedule.cron}", PositiveDurationSeconds.ofSeconds(${p.schedule.maxDuration.duration.toSeconds}), """ +
            s"PositiveDurationSeconds.ofSeconds(${p.schedule.retention.duration.toSeconds}), ${p.pruneInternallyOnly})"
        )
      )
      throw e
  }
}

/** The configuration of the synchronizer with the alias on the node */
def synchronizerConfig(node: ParticipantReference, alias: SynchronizerAlias) =
  node.synchronizers
    .config(alias)
    .getOrElse(sys.error(s"${node.name} has no configuration for $alias"))

/** Fails unless the node has a configuration for the alias, which `withAutoReconnectOff` needs. Call it before turning
  * anything else off, so that a failure here leaves nothing changed
  */
def requireSynchronizerConfig(node: ParticipantReference, alias: SynchronizerAlias): Unit = {
  val _ = synchronizerConfig(node, alias)
}

/** Runs `body` with the auto-reconnect of the node off. Restores it if `body` succeeds, else logs how to */
def withAutoReconnectOff[A](node: ParticipantReference, alias: SynchronizerAlias)(body: => A): A = {
  val manualConnect = synchronizerConfig(node, alias).manualConnect
  try {
    logger.info(s"Turning off the auto-reconnect of ${node.name} (manualConnect was $manualConnect)")
    node.synchronizers.modify(alias, _.copy(manualConnect = true))
    val result = body
    node.synchronizers.modify(alias, _.copy(manualConnect = manualConnect))
    result
  } catch {
    case e: Throwable =>
      logger.error(
        s"Restore the auto-reconnect of ${node.name}: " +
          s"""${node.name}.synchronizers.modify("${alias.unwrap}", _.copy(manualConnect = $manualConnect))"""
      )
      throw e
  }
}
