// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Shared library for scripts in the same directory. Do not run this on its own.
// Provides helpers for:
// - Updating party hosting (assigned participants and permissions)
// - Managing offline signing artifacts (unsigned transaction, hash, and signed transaction)

import better.files.File
import com.digitalasset.canton.admin.api.client.commands.TopologyAdminCommands.Write.GenerateTransactions
import com.digitalasset.canton.console.ParticipantReference
import com.digitalasset.canton.protocol.TopologyLimitsView
import com.digitalasset.canton.topology.{ParticipantId, PartyId, PhysicalSynchronizerId}
import com.digitalasset.canton.topology.transaction.HostingParticipant.HostingState
import com.digitalasset.canton.topology.transaction.{
  HostingParticipant,
  ParticipantPermission,
  PartyToParticipant,
  SignedTopologyTransaction,
  TopologyChangeOp,
  TopologyMapping,
  TopologyTransaction,
  TopologyTransactionDeserializationContext,
}
import com.google.protobuf.ByteString

import $file.script_support, script_support._

/** The PartyToParticipant mappings of the party, as `node` sees them */
def mappingsOf(node: ParticipantReference, psid: PhysicalSynchronizerId, party: PartyId) =
  node.topology.party_to_participant_mappings
    .list(psid, filterParty = party.filterString)
    .filter(_.item.partyId == party)

// ---- Hosting changes: how a change rewrites the mapping of a party ----

/** What a change does to the mapping of a party */
type HostingEdit = PartyToParticipant => PartyToParticipant

/** The mapping with other hosts, and the same threshold and signing keys */
def withHosts(mapping: PartyToParticipant, hosts: Seq[HostingParticipant]): PartyToParticipant =
  PartyToParticipant.tryCreate(
    mapping.partyId,
    mapping.threshold,
    hosts,
    partySigningKeysWithThreshold = mapping.partySigningKeysWithThreshold,
  )

/** Sets the permission of a host */
def setPermission(id: ParticipantId, permission: ParticipantPermission): HostingEdit = mapping =>
  withHosts(
    mapping,
    mapping.participants.map(h => if (h.participantId == id) h.copy(permission = permission) else h),
  )

/** Removes a host, with a warning if it is not one */
def remove(id: ParticipantId): HostingEdit = mapping => {
  if (!mapping.participants.exists(_.participantId == id))
    logger.warn(
      s"${mapping.partyId} is not hosted on $id: nothing to remove (done already, or is it the wrong participant?)"
    )
  withHosts(mapping, mapping.participants.filterNot(_.participantId == id))
}

// ---- Preconditions: what the current mapping must satisfy before a change ----

/** Warns if an external party (with signing keys) is granted Submission permission, which it should not have. */
def warnIfExternalWithSubmission(mapping: PartyToParticipant, permission: ParticipantPermission): Unit =
  if (permission == ParticipantPermission.Submission && mapping.partySigningKeysWithThreshold.nonEmpty)
    logger.warn(s"${mapping.partyId} is an external party: it is not meant to have Submission permission")

/** Fails unless the node hosts the party as an active host. */
def requireActiveHost(mapping: PartyToParticipant, node: ParticipantReference): Unit = {
  val party = mapping.partyId
  val host = mapping.participants
    .find(_.participantId == node.id)
    .getOrElse(sys.error(s"$party is not hosted on ${node.name}: replicate it first"))
  if (host.state != HostingState.Active)
    sys.error(
      s"The hosting of $party on ${node.name} is ${host.state}, not Active: finish its replication first"
    )
}

// ---- Transactions that the key of the party signs offline ----
// <party>.<change>.tx is the transaction to sign, <party>.<change>.hash its hash, and <party>.<change>.signed the
// transaction once signed and assembled.

/** The files for a party hosting change: the transaction to sign, its hash, and the transaction once signed */
case class HostingFiles(tx: File, hash: File, signed: File)

object HostingFiles {
  /** The files of the change named `change` of the party in `workDir` */
  def apply(workDir: File, party: PartyId, change: String): HostingFiles = {
    def file(suffix: String) = workDir / s"${fileNameOf(party)}.$change.$suffix"
    HostingFiles(file("tx"), file("hash"), file("signed"))
  }
}

/** The transaction hash as formatted by the signing tools. */
def hashOf(transaction: TopologyTransaction[TopologyChangeOp, TopologyMapping]): String =
  hex(transaction.hash.hash.getCryptographicEvidence.toByteArray)

/** Writes the transaction to sign and its hash */
def writeToSign(
    files: HostingFiles,
    transaction: TopologyTransaction[TopologyChangeOp, TopologyMapping],
): Unit = {
  files.tx.writeByteArray(transaction.getCryptographicEvidence.toByteArray)
  files.hash.write(hashOf(transaction) + "\n")
}

/** Logs where the transaction to sign and its hash are */
def logToSign(files: HostingFiles): Unit = {
  logger.info(s"    transaction to sign with the key of the party: ${files.tx}")
  logger.info(s"    its hash: ${files.hash.contentAsString.trim}")
}

/** Reads the signed transaction and verifies it matches the hash file; handles mismatches via `startOver`. */
def readSigned(
    files: HostingFiles,
    startOver: String,
): SignedTopologyTransaction[TopologyChangeOp, TopologyMapping] = {
  if (!files.signed.exists)
    sys.error(
      s"${files.signed} is missing: sign the transaction first, ${files.tx}, and assemble it into ${files.signed}"
    )
  if (!files.hash.exists) sys.error(s"${files.hash} is missing. $startOver")
  val signed = SignedTopologyTransaction
    .fromTrustedByteString(TopologyTransactionDeserializationContext(TopologyLimitsView.default))(
      ByteString.copyFrom(files.signed.byteArray)
    )
    .fold(
      error => sys.error(s"${files.signed} is not a signed transaction: $error. $startOver"),
      identity,
    )
  if (hashOf(signed.transaction) != files.hash.contentAsString.trim)
    sys.error(s"${files.signed} does not sign the transaction of ${files.tx}. $startOver")
  signed
}

// How long to wait for a party hosting change to propagate to a node's topology after loading the transaction (not meant to be tuned by operators).
val hostingWaitMs = 60000L

/**
 * Changes the hosting of `parties` on `node` using `edit`.
 * - When `submit` is false, writes the unsigned transaction (`<party>.<change>.tx`) and its hash (`.hash`)
 *   to `workDir` for external signing (see `HostingFiles`), leaving the node unchanged.
 * - When `submit` is true, submits the corresponding `.signed` transactions, adding `node`'s authorization
 *   if `nodeAuthorizes` is true (required when elevating `node`'s permission).
 *
 * All signed files are validated before any are submitted. Because the topology manager validates and applies
 * changes sequentially per party, a rejection halts execution while leaving earlier parties' changes applied.
 */
def changeHosting(
    node: ParticipantReference,
    psid: PhysicalSynchronizerId,
    workDir: File,
    change: String,
    parties: Seq[PartyId],
    submit: Boolean,
    nodeAuthorizes: Boolean,
)(edit: HostingEdit): Unit = {
  def currentMapping(party: PartyId): PartyToParticipant =
    mappingsOf(node, psid, party).headOption
      .map(_.item)
      .getOrElse(sys.error(s"No PartyToParticipant mapping for $party"))
  // The hosts in any order, the threshold and the signing keys: all that a hosting change can change
  def sameHosting(a: PartyToParticipant, b: PartyToParticipant): Boolean =
    a.threshold == b.threshold && a.participants.toSet == b.participants.toSet &&
      a.partySigningKeysWithThreshold == b.partySigningKeysWithThreshold
  def describeHosts(mapping: PartyToParticipant) =
    mapping.participants.map(h => s"${h.participantId} ${h.permission}").mkString(", ")

  /** A party's hosting change, capturing its current mapping (`before`) and its target mapping (`after`). */
  case class PartyChange(party: PartyId, before: PartyToParticipant, after: PartyToParticipant) {
    val files: HostingFiles = HostingFiles(workDir, party, change)
    val startOver: String =
      s"To start over for $party, delete ${files.tx}, ${files.hash} and ${files.signed}, and run this again"

    /** Whether the party's hosting already matches the target state (`after`), indicating the change was already submitted. */
    def isApplied: Boolean = sameHosting(currentMapping(party), after)

    /** Builds the unsigned transaction for this change on the node without applying any modifications. */
    def buildTransaction: TopologyTransaction[TopologyChangeOp, TopologyMapping] = {
      val built = node.topology.transactions.generate(Seq(GenerateTransactions.Proposal(after, psid)))
      if (built.size != 1) sys.error(s"Expected one generated transaction, got ${built.size}")
      built.head
    }

    /** Fails unless the hash in the file matches the current transaction. */
    def requireHashFileUpToDate(): Unit =
      if (files.hash.contentAsString.trim != hashOf(buildTransaction))
        sys.error(s"${files.hash} does not match the transaction to be submitted now. $startOver")
  }

  val changes = parties.map { party =>
    val before = currentMapping(party)
    PartyChange(party, before, edit(before))
  }
  // Already applied: the change does not change the hosting of the party
  val (applied, toApply) = changes.partition(c => sameHosting(c.before, c.after))
  applied.foreach(c => progress(s"${c.party} is already hosted as prepared: nothing to do"))

  if (submit) {
    // Read and check all the signed transactions first, so that a bad one stops the run before any is submitted
    val signed = toApply.map(c => c -> readSigned(c.files, c.startOver))
    toApply.foreach(_.requireHashFileUpToDate())
    signed.foreach { case (c, transaction) =>
      // Submit it, with the signature of the node if the change needs the authorization of the node
      val toLoad =
        if (nodeAuthorizes) node.topology.transactions.sign(Seq(transaction), psid) else Seq(transaction)
      try node.topology.transactions.load(toLoad, psid)
      catch {
        // CommandFailure, which a failed console command throws, is not an Exception
        case e: Throwable =>
          logger.error(
            s"The change of ${c.party} failed on ${node.name}, though it may still be applied. Applied already: ${toApply.takeWhile(_ != c).map(_.party).mkString(", ")}"
          )
          throw e
      }
      // Wait until the hosting shows on the node.
      if (!waitUntil(hostingWaitMs)(c.isApplied))
        sys.error(
          s"The hosting of ${c.party} is not the prepared one after submitting ${c.files.signed}: " +
            s"${describeHosts(currentMapping(c.party))}. Is it signed by the key of the namespace of the party, and did the hosting stay as checked? " +
            s"The transaction may stay pending on ${node.name}. Applied already: ${toApply.takeWhile(_ != c).map(_.party).mkString(", ")}"
        )
      progress(s"${c.party}: done, hosted on ${describeHosts(c.after)}")
    }
  } else {
    // Ensure any existing hash files from a prior run still match the current transaction hash
    toApply.filter(_.files.hash.exists).foreach(_.requireHashFileUpToDate())
    // Write each party's unsigned transaction so it can be signed with that party's key.
    // Build all transactions before writing any files.
    val built = toApply.map(c => c -> c.buildTransaction)
    workDir.createDirectories()
    built.foreach { case (c, transaction) =>
      writeToSign(c.files, transaction)
      progress(s"${c.party}: ${describeHosts(c.before)} -> ${describeHosts(c.after)}")
      logToSign(c.files)
    }
  }
}
