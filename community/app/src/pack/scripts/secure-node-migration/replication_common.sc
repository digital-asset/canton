// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Shared library for scripts in the same directory. Do not run this on its own.
// Provides helpers for:
// - The parameters of a run
// - The checks before a party is replicated
// - Moving a party's active contracts and clearing its onboarding flag
// - The settings that a run turns off and restores

import better.files.File
import com.digitalasset.canton.SynchronizerAlias
import com.digitalasset.canton.admin.api.client.data.{FlagNotSet, FlagSet}
import com.digitalasset.canton.console.ParticipantReference
import com.digitalasset.canton.topology.PartyId
import com.digitalasset.canton.topology.transaction.{HostingParticipant, ParticipantPermission}
import com.digitalasset.canton.topology.transaction.HostingParticipant.HostingState

import $file.node_config, node_config._
import $file.script_support, script_support._

// To finish the replication of a party by hand: the numbered subsections of the walkthrough of "Offline party
// replication steps" in the documentation (not the shorter list that opens that section)
val docSteps = "of the walkthrough of the offline party replication steps in the documentation"

/** What `authorize` throws when the old participant rejected the hosting: it is not authorized */
class AuthorizationRejected(message: String, cause: Throwable)
    extends RuntimeException(message, cause)

/** Reads its parameters from the environment (OLD_NODE, NEW_NODE, SYNCHRONIZER_ALIAS, WORK_DIR,
  * CLEARANCE_TIMEOUT_SECONDS) and fails if they are invalid or the old node isn't connected to the
  * synchronizer.
  */
class Replication() {
  val oldNode: ParticipantReference = participant(env("OLD_NODE"))
  val newNode: ParticipantReference = participant(env("NEW_NODE"))
  if (oldNode.id == newNode.id)
    sys.error(s"OLD_NODE and NEW_NODE must be different participants, both are ${oldNode.name}")
  val alias: SynchronizerAlias = SynchronizerAlias.tryCreate(env("SYNCHRONIZER_ALIAS"))
  val workDir: File = File(env("WORK_DIR"))
  val clearanceMs: Long =
    sys.env.get("CLEARANCE_TIMEOUT_SECONDS").filter(_.nonEmpty) match {
      case None => 600000L
      case Some(seconds) =>
        seconds.trim.toLongOption.filter(n => n >= 1 && n <= 86400) match {
          case Some(n) => n * 1000
          case None =>
            sys.error(
              s"CLEARANCE_TIMEOUT_SECONDS must be a number of seconds from 1 to 86400, not '$seconds'"
            )
        }
    }

  /** The permission of the new participant in the hosting that the scripts propose */
  val newNodePermission: ParticipantPermission = ParticipantPermission.Confirmation

  val psid = connectedPsid(oldNode, alias)

  /** The run changes the new participant, which must have been backed up first */
  def requireNewNodeBackedUp(): Unit =
    if (env("NEW_NODE_BACKED_UP") != "yes")
      sys.error(
        s"Back up ${newNode.name} first, then set NEW_NODE_BACKED_UP=yes: the backup is how to reset it if the replication can't be completed, before the first ACS is imported"
      )

  // A name that is too long for the file system would fail to be written after the run changed the hosting
  private def requireFileNameFits(file: File, party: PartyId): Unit =
    if (file.name.getBytes("UTF-8").length > 255)
      sys.error(s"The party id of $party is too long for the name of $file")

  /** The parties of the external scripts: not in the namespace of either participant */
  def requireExternal(parties: Seq[PartyId]): Unit =
    parties.foreach { party =>
      if (party.uid.namespace == oldNode.namespace)
        sys.error(s"$party is a local party of ${oldNode.name}: use replicate-local-parties.canton")
      if (party.uid.namespace == newNode.namespace)
        sys.error(
          s"$party is in the namespace of ${newNode.name}, the new participant: it is not an external party of ${oldNode.name}"
        )
      requireFileNameFits(signedFileOf(party), party)
    }

  /** The new participant is connected to the synchronizer, and to nothing else that it could import
    * the ACS while connected to
    */
  def requireNewNodeConnected(): Unit = {
    val connected = requireConnectedOnlyTo(newNode, alias)
    if (connected != psid)
      sys.error(s"$alias is $connected on ${newNode.name} but $psid on ${oldNode.name}")
  }

  def hostsOf(party: PartyId): Seq[HostingParticipant] =
    oldNode.topology.party_to_participant_mappings
      .list(psid, filterParty = party.filterString)
      .flatMap(_.item.participants)

  def fileOf(party: PartyId, suffix: String): File =
    workDir / s"${party.toProtoPrimitive.replace("::", "__")}.$suffix"

  def snapshotOf(party: PartyId): File = fileOf(party, "acs.gz")

  // The files of an external party: the proposed transaction and its hash, and the transaction once signed
  def txFileOf(party: PartyId): File = fileOf(party, "replication.tx")
  def hashFileOf(party: PartyId): File = fileOf(party, "replication.hash")
  def signedFileOf(party: PartyId): File = fileOf(party, "replication.signed")

  // How far the replication in progress is, to tell what to do by hand if it fails
  private var oldLedgerEnd: Option[Long] = None
  private var authorizing: Option[PartyId] = None
  private var authorizedParties = Set.empty[PartyId]
  private var importedParties = Set.empty[PartyId]
  private var targetLedgerEnd: Option[Long] = None

  private def ids(parties: Seq[PartyId]): String = parties.map(_.toProtoPrimitive).mkString(", ")

  private def finishByHand(
      parties: Seq[PartyId],
      exportFrom: String,
      clearFlagsOf: Seq[PartyId],
  ): String =
    s"If the ACS of ${ids(parties)} is not imported on ${newNode.name}: export it from ${oldNode.name} $exportFrom (step 7 $docSteps) " +
      s"and import it while ${newNode.name} is disconnected (step 10). Then reconnect ${newNode.name} (step 11) and clear " +
      s"the onboarding flag of ${ids(clearFlagsOf)} (step 13). Never clear the flag before the ACS is imported: the party would have no contracts."

  private def interrupted(parties: Seq[PartyId]): String = {
    val state = oldLedgerEnd match {
      case None =>
        s"Nothing was authorized yet: reconnect ${newNode.name} to $alias (step 11 $docSteps) and run this script again."
      case Some(ledgerEnd) =>
        val (imported, others) = parties.partition(importedParties)
        // The one whose authorization failed may be authorized, the ones after it were not tried
        val (authorized, notAuthorized) =
          others.partition(party => authorizedParties(party) || authorizing.contains(party))
        val (known, maybe) = authorized.partition(authorizedParties)
        val importedState =
          if (imported.isEmpty) ""
          else s"The ACS of ${ids(imported)} is imported on ${newNode.name}. "
        val authorizedState =
          if (authorized.isEmpty)
            s"Make sure that ${newNode.name} is reconnected (step 11 $docSteps), and clear the onboarding flag of ${ids(imported)} (step 13) with the target ledger end ${targetLedgerEnd
                .getOrElse("(not recorded: the ledger end of the new participant after the import)")}."
          else {
            val authorizedBy =
              Seq(
                Some(known).filter(_.nonEmpty).map(k => s"authorized the hosting of ${ids(k)}"),
                Some(maybe)
                  .filter(_.nonEmpty)
                  .map(m => s"may have authorized the hosting of ${ids(m)}"),
              ).flatten.mkString(", and ")
            val check =
              if (maybe.isEmpty) ""
              else
                s" Check on ${oldNode.name} whether ${newNode.name} hosts ${ids(maybe)}: if not, it was not authorized, and this script can be run again for it."
            val snapshots = authorized.map(snapshotOf).filter(_.exists)
            val delete =
              if (snapshots.isEmpty) ""
              else s" Delete ${snapshots.mkString(", ")} when you are done: they hold contract data."
            s"${oldNode.name} $authorizedBy.$check " +
              finishByHand(
                authorized,
                s"with beginOffsetExclusive=$ledgerEnd",
                imported ++ authorized,
              ) +
              s" If the import of the ACS timed out, check for the contracts of the parties on ${newNode.name} before importing again.$delete"
          }
        val notAuthorizedState =
          if (notAuthorized.isEmpty) ""
          else {
            val pronoun = if (notAuthorized.sizeIs == 1) "it" else "them"
            s" The hosting of ${ids(notAuthorized)} was not authorized: run this script again for $pronoun, once the replication above is finished and the settings are restored."
          }
        importedState + authorizedState + notAuthorizedState
    }
    s"The replication of ${ids(parties)} was interrupted. $state"
  }

  /** `replicatedHint` tells what to do instead, for a party that is replicated already */
  def requireReplicable(party: PartyId, replicatedHint: String = ""): Unit = {
    requireFileNameFits(snapshotOf(party), party)
    val hosts = hostsOf(party)
    if (!hosts.exists(h => h.participantId == oldNode.id && h.state == HostingState.Active))
      sys.error(s"$party is not hosted on ${oldNode.name} as an active host")
    // Proposing a change of the hosting makes the hosts that it doesn't mention active on protocol version 36, which
    // is still supported: another participant that is onboarding would have its flag cleared, maybe before it has its
    // ACS. Remove this check when protocol version 36 is no longer supported
    hosts
      .find(h =>
        h.participantId != oldNode.id && h.participantId != newNode.id && h.state != HostingState.Active
      )
      .foreach(h =>
        sys.error(
          s"$party is hosted on ${h.participantId} in the state ${h.state}: let that replication finish first"
        )
      )
    hosts.find(_.participantId == newNode.id).foreach { onNew =>
      onNew.state match {
        case HostingState.Active =>
          sys.error(
            s"$party is already replicated to ${newNode.name}: take it out of PARTIES$replicatedHint"
          )
        case HostingState.Onboarding =>
          sys.error(
            s"$party is already hosted on ${newNode.name}, still onboarding: a run was interrupted, do not run this script for it again. " +
              "The log of that run says what to do (look for the ledger end lines, which a killed run still has). A missing snapshot file does not tell that the ACS is imported. " +
              finishByHand(
                Seq(party),
                "from the ledger end of the old participant before it authorized the hosting",
                Seq(party),
              ) +
              s" If ${newNode.name} was connected when the hosting became effective, its import of the ACS is refused, and this script can't finish the replication."
          )
        case state =>
          sys.error(
            s"$party has an entry on ${newNode.name} in the state $state: this script doesn't replicate it"
          )
      }
    }
  }

  /** The checks of the parties that are repeated just before they are replicated, with the settings
    * of the run in place: another participant may have started onboarding for a party, or the
    * auto-reconnect of the new participant may have been turned on again.
    */
  def requireStillReplicable(parties: Seq[PartyId], replicatedHint: String = ""): Unit = {
    requireNewNodeConnected()
    // Somebody may have turned the auto-reconnect back on during the run, for example with the restore command of an earlier one
    if (!newNode.synchronizers.config(alias).exists(_.manualConnect)) {
      logger.warn(
        s"The auto-reconnect of ${newNode.name} to $alias was turned on during the run: turning it off again"
      )
      newNode.synchronizers.modify(alias, _.copy(manualConnect = true))
    }
    parties.foreach(requireReplicable(_, replicatedHint))
  }

  /** Replicates `parties` to the new participant, which hosts them as well as the old one:
    *   - disconnects the new participant from the synchronizer
    *   - runs `authorize` for each party, which makes the hosting on the new participant effective
    *   - copies the active contracts of each party from the old participant to the new one
    *   - reconnects the new participant and clears the onboarding flag of each party
    *
    * On failure, logs how to finish by hand.
    */
  def replicate(parties: Seq[PartyId])(authorize: PartyId => Unit): Unit = {
    oldLedgerEnd = None
    authorizing = None
    authorizedParties = Set.empty
    importedParties = Set.empty
    targetLedgerEnd = None
    try {
      newNode.synchronizers.disconnect(alias)
      val ledgerEnd = oldNode.ledger_api.state.end()
      // From here on, the old participant may have authorized a hosting
      oldLedgerEnd = Some(ledgerEnd)
      logger.info(
        s"Ledger end of ${oldNode.name} before it authorizes the hosting of ${parties.mkString(", ")}: $ledgerEnd"
      )
      parties.foreach { party =>
        progress(s"${oldNode.name} authorizes the hosting of $party on ${newNode.name}")
        authorizing = Some(party)
        try authorize(party)
        catch {
          // Rejected: not authorized, unlike one whose wait timed out
          case e: AuthorizationRejected =>
            authorizing = None
            throw e
        }
        authorizing = None
        authorizedParties += party
      }
      parties.foreach(copyAcs(_, ledgerEnd))
      val ledgerEndOfNew = newNode.ledger_api.state.end()
      logger.info(s"Target ledger end of ${newNode.name}: $ledgerEndOfNew")
      targetLedgerEnd = Some(ledgerEndOfNew)
      if (!newNode.synchronizers.reconnect(alias))
        sys.error(s"${newNode.name} could not reconnect to $alias")
      clearOnboardingFlags(parties, ledgerEndOfNew)
    } catch {
      // CommandFailure, which a failed console command throws, is not an Exception
      case e: Throwable =>
        logger.error(interrupted(parties))
        throw e
    }
  }

  // `ledgerEnd` is the ledger end of the old participant before it authorized the first hosting
  private def copyAcs(party: PartyId, ledgerEnd: Long): Unit = {
    val snapshot = snapshotOf(party)
    oldNode.parties.export_party_acs(
      party = party,
      synchronizerId = psid.logical,
      targetParticipantId = newNode.id,
      beginOffsetExclusive = ledgerEnd,
      exportFilePath = snapshot.pathAsString,
    )
    newNode.parties.import_party_acs(
      psid.logical,
      party = Some(party),
      importFilePath = snapshot.pathAsString,
    )
    importedParties += party
    logger.info(s"ACS of $party imported on ${newNode.name}")
    // It holds contract data
    snapshot.delete()
  }

  // The flag of a party can be cleared once the new participant has seen enough time pass after its onboarding. The call
  // that asks for it also makes the new participant clear it by itself: it is made for all the parties first. They all
  // wait for one deadline
  private def clearOnboardingFlags(parties: Seq[PartyId], ledgerEndOfNew: Long): Unit = {
    val deadline = System.currentTimeMillis() + clearanceMs
    def clear(party: PartyId) =
      newNode.parties.clear_party_onboarding_flag(party, psid.logical, ledgerEndOfNew)
    parties.foreach(clear)
    parties.foreach { party =>
      val cleared = waitUntil(deadline - System.currentTimeMillis(), pollMs = 2000L) {
        clear(party) match {
          case FlagSet(safeToClear) =>
            logger.info(s"Onboarding flag of $party still set, safe to clear after $safeToClear")
            false
          case FlagNotSet => true
        }
      }
      if (!cleared)
        sys.error(
          s"The onboarding flag of $party is not cleared within ${clearanceMs / 1000} s: check it later (step 13 $docSteps)"
        )
      // Clearing is done when the clearance has taken effect in the topology, which takes a moment of its own
      val shown = waitUntil(30000L)(
        !hostsOf(party).exists(h => h.participantId == newNode.id && h.onboarding)
      )
      if (!shown)
        sys.error(
          s"${newNode.name} reports no onboarding flag for $party, but the topology of ${oldNode.name} still shows it: check it later (step 13 $docSteps)"
        )
      progress(s"$party is replicated to ${newNode.name} and its onboarding flag is cleared")
    }
  }

  /** Runs `body` with two settings turned off, and restores them when it succeeds:
    *   - automatic pruning of the old participant (doc step 2): it must keep its data until the ACS
    *     is exported
    *   - auto-reconnect of the new participant (doc step 5): if it restarts while disconnected, it
    *     must not reconnect before its ACS is imported
    *
    * If `body` fails, they stay off, and the log says how to restore them.
    */
  def withPruningAndAutoReconnectOff[A](body: => A): A = {
    // Fail before anything is changed if this console can't use the ledger API of both participants
    requireLedgerApi(oldNode, newNode)
    requireSynchronizerConfig(newNode, alias)
    workDir.createDirectories()
    withAutoPruningOff(oldNode)(withAutoReconnectOff(newNode, alias)(body))
  }
}
