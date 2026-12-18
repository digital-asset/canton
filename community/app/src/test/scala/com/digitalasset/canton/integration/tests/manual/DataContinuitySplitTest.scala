// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.manual

import cats.data.NonEmptyList
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.integration.util.S3Synchronization.ContinuityDumpRef
import com.digitalasset.canton.util.ReleaseUtils
import com.digitalasset.canton.version.ProtocolVersion

import scala.annotation.nowarn

final class BasicDataContinuityTestPostgresShard1
    extends BasicDataContinuityTest
    with DataContinuityTestFixturePostgres {
  registerPlugin(pgPlugin)
  override def dumpDirectories(): List[(ContinuityDumpRef, ProtocolVersion)] =
    SplitReleaseVersion.currentRun(S3Dump.getDumpDirectories(applyVersionCap = false)).first
}

final class BasicDataContinuityTestPostgresShard2
    extends BasicDataContinuityTest
    with DataContinuityTestFixturePostgres {
  registerPlugin(pgPlugin)

  override def dumpDirectories(): List[(ContinuityDumpRef, ProtocolVersion)] =
    SplitReleaseVersion.currentRun(S3Dump.getDumpDirectories(applyVersionCap = false)).second
}

final class BasicDataContinuityTestPostgresShard3
    extends BasicDataContinuityTest
    with DataContinuityTestFixturePostgres {
  registerPlugin(pgPlugin)

  override def dumpDirectories(): List[(ContinuityDumpRef, ProtocolVersion)] =
    SplitReleaseVersion.currentRun(S3Dump.getDumpDirectories(applyVersionCap = false)).third
}

final class BasicDataContinuityTestPostgresShard4
    extends BasicDataContinuityTest
    with DataContinuityTestFixturePostgres {
  registerPlugin(pgPlugin)

  override def dumpDirectories(): List[(ContinuityDumpRef, ProtocolVersion)] =
    SplitReleaseVersion.currentRun(S3Dump.getDumpDirectories(applyVersionCap = false)).fourth
}

final class SynchronizerChangeDataContinuityTestPostgresShard1
    extends SynchronizerChangeDataContinuityTest
    with DataContinuityTestFixturePostgres {
  registerPlugin(pgPlugin)
  override def dumpDirectories(): List[(ContinuityDumpRef, ProtocolVersion)] =
    SplitReleaseVersion.currentRun(S3Dump.getDumpDirectories(applyVersionCap = false)).first
}

final class SynchronizerChangeDataContinuityTestPostgresShard2
    extends SynchronizerChangeDataContinuityTest
    with DataContinuityTestFixturePostgres {
  registerPlugin(pgPlugin)
  override def dumpDirectories(): List[(ContinuityDumpRef, ProtocolVersion)] =
    SplitReleaseVersion.currentRun(S3Dump.getDumpDirectories(applyVersionCap = false)).second
}

final class SynchronizerChangeDataContinuityTestPostgresShard3
    extends SynchronizerChangeDataContinuityTest
    with DataContinuityTestFixturePostgres {
  registerPlugin(pgPlugin)

  override def dumpDirectories(): List[(ContinuityDumpRef, ProtocolVersion)] =
    SplitReleaseVersion.currentRun(S3Dump.getDumpDirectories(applyVersionCap = false)).third
}

final class SynchronizerChangeDataContinuityTestPostgresShard4
    extends SynchronizerChangeDataContinuityTest
    with DataContinuityTestFixturePostgres {
  registerPlugin(pgPlugin)
  override def dumpDirectories(): List[(ContinuityDumpRef, ProtocolVersion)] =
    SplitReleaseVersion.currentRun(S3Dump.getDumpDirectories(applyVersionCap = false)).fourth
}

/*
If you want to run the test locally on all the folders, uncomment this class
Because of hardcoded ports, this should be ran locally only.

class BasicDataContinuityTestPostgres_all
    extends BasicDataContinuityTest
    with DataContinuityTestFixturePostgres {
  registerPlugin(plugin)
  override def dumpDirectories(): List[(ContinuityDumpRef, ProtocolVersion)] =
    // In order to load dumps produced locally by a previous local run of
    // CreateBasicDataContinuityDumpsPostgres_all, replace S3Dump with LocalDump.
    S3Dump.getDumpDirectories()
}

class SynchronizerChangeDataContinuityTestPostgres_all
    extends SynchronizerChangeDataContinuityTest
    with DataContinuityTestFixturePostgres {
  registerPlugin(plugin)
  override def dumpDirectories(): List[(ContinuityDumpRef, ProtocolVersion)] =
    // In order to load dumps produced locally by a previous local run of
    // CreateSynchronizerChangeDataContinuityDumpsPostgres_all, replace S3Dump with LocalDump.
    S3Dump.getDumpDirectories()
}
 */

object SplitReleaseVersion {

  private val numberOfClasses = PositiveInt.tryCreate(4)

  final case class Split(
      first: List[(ContinuityDumpRef, ProtocolVersion)],
      second: List[(ContinuityDumpRef, ProtocolVersion)],
      third: List[(ContinuityDumpRef, ProtocolVersion)],
      fourth: List[(ContinuityDumpRef, ProtocolVersion)],
  )

  /** Splits the dumps for this CI run into the four shard classes: the full history by default, or
    * just the latest release of the current line when the run is scoped down (regular PRs).
    *
    * `fetchDumps` is supplied by the caller because the dump source (`S3Dump`) is a member of the
    * `S3Synchronization` test trait and is only in scope inside the test classes, not in this
    * object. It is called with the `(major, minor)` line to scope to, or `None` for full history.
    *
    * A scoped run finds no dumps when the current line has not been released yet, in which case
    * there is no prior release to check continuity against and the run legitimately no-ops. Full
    * runs are left to fail loudly via `split` if the S3 listing ever comes back empty, since that
    * would signal a misconfiguration rather than a not-yet-released line.
    */
  def currentRun(
      fetchDumps: => List[(ContinuityDumpRef, ProtocolVersion)]
  ): Split = split(fetchDumps)

  @nowarn("msg=match may not be exhaustive")
  def split(allDumpDirectories: List[(ContinuityDumpRef, ProtocolVersion)]): Split = {
    val List(first, second, third, fourth) =
      ReleaseUtils.shard(NonEmptyList.fromListUnsafe(allDumpDirectories), numberOfClasses)
    Split(first, second, third, fourth)
  }
}
