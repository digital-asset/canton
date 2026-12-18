// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Shared library for scripts in the same directory. Do not run this on its own.
// Provides helpers for:
// - Reading parameters from the environment
// - Finding the participants of the console
// - Logging progress and waiting

import better.files.File
import com.digitalasset.canton.SynchronizerAlias
import com.digitalasset.canton.concurrent.Threading
import com.digitalasset.canton.console.ParticipantReference
import com.digitalasset.canton.topology.{ParticipantId, PartyId}

/** The value of a variable that must be set */
def env(name: String): String =
  sys.env
    .get(name)
    .filter(_.nonEmpty)
    .getOrElse(sys.error(s"Environment variable $name is not set"))

/** The distinct, non-empty items of a comma separated variable. Empty if the variable is not set */
def envList(name: String): Seq[String] =
  sys.env.get(name).toSeq.flatMap(_.split(",")).map(_.trim).filter(_.nonEmpty).distinct

/** Comma separated party ids of a variable. None if the variable is not set */
def partyList(name: String): Option[Seq[PartyId]] =
  Option.when(sys.env.get(name).exists(_.nonEmpty)) {
    val ids = envList(name).map(PartyId.tryFromProtoPrimitive(_))
    if (ids.isEmpty) sys.error(s"$name lists no party")
    ids
  }

/** The comma separated party ids of a variable that must be set */
def requiredPartyList(name: String): Seq[PartyId] =
  partyList(name).getOrElse(sys.error(s"Environment variable $name is not set"))

def envSynchronizerAlias: SynchronizerAlias = SynchronizerAlias.tryCreate(env("SYNCHRONIZER_ALIAS"))

def envWorkDir: File = File(env("WORK_DIR"))

/** Whether SUBMIT=yes: submit the signed transactions instead of writing the ones to sign */
def envSubmit: Boolean = sys.env.get("SUBMIT").contains("yes")

/** The participant of the console with the name */
def participant(name: String): ParticipantReference =
  participants.all
    .find(_.name == name)
    .getOrElse(
      sys.error(
        s"No participant named $name in the console config. Known: ${participants.all.map(_.name).mkString(", ")}"
      )
    )

/** A console name of a known participant, or a participant id (PAR::...) */
def participantIdOf(nameOrId: String): ParticipantId =
  participants.all
    .find(_.name == nameOrId)
    .map(_.id)
    .getOrElse(ParticipantId.tryFromProtoPrimitive(nameOrId))

/** Logs a step of the run */
def progress(msg: String): Unit = logger.info(s"==> $msg")

/** Checks `done` every `pollMs` until it is true or `timeoutMs` has passed, and returns whether it was true */
def waitUntil(timeoutMs: Long, pollMs: Long = 500L)(done: => Boolean): Boolean = {
  val deadline = System.currentTimeMillis() + timeoutMs
  while (!done) {
    if (System.currentTimeMillis() + pollMs > deadline) return false
    Threading.sleep(pollMs)
  }
  true
}

/** The bytes as hexadecimal */
def hex(bytes: Array[Byte]): String = bytes.map("%02x".format(_)).mkString

/** The party id as it is in the names of the files of the scripts */
def fileNameOf(party: PartyId): String = party.toProtoPrimitive.replace("::", "__")
