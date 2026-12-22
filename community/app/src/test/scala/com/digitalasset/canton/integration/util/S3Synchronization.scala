// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.util

import better.files.File
import cats.syntax.either.*
import cats.syntax.foldable.*
import com.digitalasset.canton.console.SplitBufferedProcessLogger
import com.digitalasset.canton.integration.tests.manual.DataContinuityTest
import com.digitalasset.canton.integration.tests.manual.DataContinuityTest.baseDbDumpPath
import com.digitalasset.canton.integration.util.S3Synchronization.{
  ContinuityDumpLocalRef,
  ContinuityDumpRef,
  ContinuityDumpS3Ref,
  DumpData,
  checkVersionsList,
}
import com.digitalasset.canton.util.Mutex
import com.digitalasset.canton.version.{ProtocolVersion, ReleaseVersion}
import com.digitalasset.canton.{BaseTest, ContinuityTestsVersionCap, FutureHelpers, TestEssentials}
import com.typesafe.scalalogging.Logger
import org.scalatest.Assertions.fail

import java.nio.file.Files
import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters.*
import scala.math.Ordered.orderingToOrdered
import scala.sys.process.*
import scala.util.chaining.*

trait S3Synchronization extends FutureHelpers with TestEssentials {

  /** A source of data continuity dumps: S3 or local.
    *
    * The local dump source is only useful for end-to-end local debugging of the creation of dumps
    * followed by their consumption on the same machine. S3 is the default source used by the tests
    * run by the CI.
    */
  sealed trait DumpSource {

    /** List all the dumps: one entry per (release, pv)
      */
    def listPvDirectories(): List[String]

    /** List all the dumps: one entry per release
      */
    def listVersionDirectories(): List[String] =
      listPvDirectories().map(_.takeWhile(_ != '/')).distinct

    def mkContinuityDumpRef(path: String, logger: Logger): ContinuityDumpRef

    /** List the dumps on S3.
      *
      * @param latestFromMajorMinor
      *   If defined, restricts the returned dumps to only the single most recent stable release
      *   from the specified (major, minor) version line.
      * @param perProtocolVersion
      *   - If true, returns the reference to the sub-directory corresponding to the pv
      *   - If false, returns the reference to the top-level directory corresponding to the release
      *     version
      * @param applyVersionCap
      *   Whether the version cap is taken into account. Should be false only for data continuity
      *   tests (because they should always pass)
      */
    private def releaseDumpDirectories(
        latestFromMajorMinor: Option[(Int, Int)],
        perProtocolVersion: Boolean,
        applyVersionCap: Boolean,
    ): List[(ContinuityDumpRef, ReleaseVersion)] = {
      // val onlyLatestDump = latestFromMajorMinor.isDefined

      def getReleaseVersion(directory: String): DumpData =
        DumpData(directory, ReleaseVersion.tryCreate(directory.split("/").head))

      // (major, minor) -> relevant data continuity dumps
      val allVersions: Map[(Int, Int), List[DumpData]] =
        (if (perProtocolVersion) listPvDirectories() else listVersionDirectories())
          .map(getReleaseVersion)
          // Only stable versions are considered for data continuity tests
          .filter(_.isStable)
          // Don't consider dumps of more recent versions
          .filter(_.version.majorMinor <= ReleaseVersion.current.majorMinor)
          .pipe { versions =>
            // If `latestFromMajorMinor` is defined, filter out other versions
            latestFromMajorMinor match {
              case Some(majorMinor) if applyVersionCap =>
                versions.filter(_.majorMinor == majorMinor)
              case _ => versions
            }
          }
          .groupBy(_.majorMinor)

      checkVersionsList(allVersions).valueOrFail("Checks on the version list")

      allVersions
        // Cap versions using ContinuityTestsVersionCap
        .map { case (majorMinor, versions) =>
          ContinuityTestsVersionCap.majorMinorCap.get(majorMinor) match {
            case None => majorMinor -> versions
            case Some(cap) => majorMinor -> versions.filter(_.version <= cap)
          }
        }
        // Restrict to latestFromMajorMinor if defined
        .pipe { versions =>
          latestFromMajorMinor match {
            case Some(majorMinor) =>
              // Keep only latest dump
              versions.updatedWith(majorMinor)(_.map(_.maxByOption(_.version).toList))

            case None => versions
          }
        }
        // Final transformation
        .values
        .flatMap(
          _.map(data => (mkContinuityDumpRef(data.directory, noTracingLogger), data.version))
        )
        .toList
    }

    /** Returns the list of dumps, one for each release version (discarding protocol versions).
      *
      * @param latestFromMajorMinor
      *   If defined, restricts the returned dumps to only the single most recent release (patch or
      *   snapshot) from the specified (major, minor) version line.
      */
    def getDumpBaseDirectoriesForVersion(
        latestFromMajorMinor: Option[(Int, Int)],
        applyVersionCap: Boolean,
    ): List[(ContinuityDumpRef, ReleaseVersion)] =
      releaseDumpDirectories(
        latestFromMajorMinor,
        perProtocolVersion = false,
        applyVersionCap = applyVersionCap,
      )

    /** Returns the list of dumps and protocol versions to be tested.
      *
      * @param latestFromMajorMinor
      *   If defined, restricts the returned dumps to only the single most recent release (patch or
      *   snapshot) from the specified (major, minor) version line.
      */
    def getDumpDirectories(
        latestFromMajorMinor: Option[(Int, Int)],
        applyVersionCap: Boolean,
    ): List[(ContinuityDumpRef, ProtocolVersion)] = {
      val testedReleaseDirectories =
        releaseDumpDirectories(
          latestFromMajorMinor,
          perProtocolVersion = true,
          applyVersionCap = applyVersionCap,
        )

      val dumps: List[(ContinuityDumpRef, ProtocolVersion)] = testedReleaseDirectories.flatMap {
        case (pvDirectory, _) =>
          val prefix = pvDirectory.path
          prefix.split("/").last match {
            case file if file.startsWith(DataContinuityTest.protocolVersionPrefix) =>
              val rawPv = file
                .substring(DataContinuityTest.protocolVersionPrefix.length)
                .toInt

              val pv = ProtocolVersion
                .fromProtoPrimitive(rawPv, allowDeleted = true)
                .valueOrFail(s"Unsupported protocol version $rawPv")

              if (pv.isDeleted)
                Nil
              else
                List((pvDirectory, pv))
            case file =>
              logger.warn(s"""
                             |This directory's name $file doesn't start with ${DataContinuityTest.protocolVersionPrefix}
                             |This directory is ignored for data continuity tests""".stripMargin)
              Nil
          }
      }

      dumps
    }
  }

  case object S3Dump extends DumpSource {
    override def listPvDirectories(): List[String] =
      ("""
         |aws s3api list-objects --bucket canton-public-releases --prefix data-continuity-dumps/ --query 'CommonPrefixes[].{Prefix: Prefix}' --output text --no-sign-request --delimiter "/0"
         |""".stripMargin.!!).split("\n").toList
        .filter(_.contains("data-continuity-dumps"))
        .map(_.replace("data-continuity-dumps/", "").replace("/0", ""))

    override def mkContinuityDumpRef(path: String, logger: Logger): ContinuityDumpRef =
      ContinuityDumpS3Ref(path, logger)
  }

  case object LocalDump extends DumpSource {
    override def listPvDirectories(): List[String] = Files
      .walk(baseDbDumpPath.path)
      .iterator()
      .asScala
      .filter(Files.isDirectory(_))
      .map(baseDbDumpPath.path.relativize(_).toString)
      .filter(path => path.matches(".*/pv=\\d+$"))
      .toList

    override def mkContinuityDumpRef(path: String, logger: Logger): ContinuityDumpRef =
      ContinuityDumpLocalRef(path)
  }
}

object S3Synchronization {
  sealed trait ContinuityDumpRef {
    val path: String
    def localDownloadPath: File

    /** The release version that created this dump, inferred from the first path segment. */
    def dumpReleaseVersion: ReleaseVersion =
      ReleaseVersion.tryCreate(path.split("/").head)
  }

  // aws S3 sync commands don't have any locks so concurrent runs will interfere with each other
  private val lock = new Mutex()

  /** This class encapsulates the path to a data continuity dump in S3 bucket under
    * s3://canton-public-releases/data-continuity-dumps/ and provides a utility to download the dump
    * to a local path under `baseDbDumpPath`.
    * @param path
    *   The path to the dump under the shared prefix in the S3 bucket
    */
  final case class ContinuityDumpS3Ref(override val path: String, logger: Logger)
      extends ContinuityDumpRef {
    lazy val localDownloadPath: File = {
      val syncCommand =
        s"aws s3 sync s3://canton-public-releases/data-continuity-dumps/$path ${baseDbDumpPath.path}/$path --no-sign-request"

      // Crude client side retry, because sync can fail with "connection reset by peer" errors,
      // and the aws command would not automatically retry on that.
      BaseTest.eventually(timeUntilSuccess = 2.minute, maxPollInterval = 30.seconds) {
        logger.info(s"Syncing $path to $baseDbDumpPath: command '$syncCommand'")

        val pb = Process(syncCommand)
        val processLogger = new SplitBufferedProcessLogger(Some(logger))
        val exitCode = lock.exclusive(pb.!(processLogger))

        if (exitCode == 0) (baseDbDumpPath / path).directory
        else {
          val hint =
            s"""Failed to sync $path to $baseDbDumpPath: command '$syncCommand' exited with code $exitCode
               |${processLogger.error()}
               |""".stripMargin
          logger.info(hint)
          fail(hint)
        }
      }
    }
  }

  /** This class is a pass-through for files in local data continuity dumps. It assumes that the
    * referenced file is already present on the disk and returns its path.
    */
  final case class ContinuityDumpLocalRef(override val path: String) extends ContinuityDumpRef {
    lazy val localDownloadPath: File =
      (baseDbDumpPath / path).directory
  }

  private[util] final case class DumpData(directory: String, version: ReleaseVersion) {
    def isStable: Boolean = version.isStable
    def majorMinor: (Int, Int) = version.majorMinor
  }

  private[util] def checkVersionsList(
      versions: Map[(Int, Int), List[DumpData]]
  ): Either[String, Unit] =
    versions.toList.traverse_ { case ((major, minor), versions) =>
      val latestVersionForMajorMinor = versions.maxBy(_.version).version
      val latestPatchForMajorMinor = latestVersionForMajorMinor.patch

      // Check that ContinuityTestsVersionCap is up to date
      ContinuityTestsVersionCap.majorMinorCap.get((major, minor)) match {
        case Some(cap) =>
          /*
          If the patch version of the cap is lagging behind by at least 2, it means that we have an issue in the release process somewhere -> fail.
           */
          if (latestPatchForMajorMinor - cap.patch >= 2)
            Left(
              s"""Entry for $major.$minor in ContinuityTestsVersionCap table is $cap.
                 |It is lagging behind the latest release ($latestVersionForMajorMinor) by at least 2 patch releases which can indicate a problem.
                 |Check release process and propose.sh script and fix the table.
                 |""".stripMargin
            )
          else ().asRight

        case None =>
          /*
          If there is no entry for the (major, minor) in the ContinuityTestsVersionCap table and if the latest
          patch is at least 2, it means that we have an issue in the release process somewhere -> fail.
           */
          if (latestPatchForMajorMinor >= 2)
            Left(
              s"""No entry found for $major.$minor in ContinuityTestsVersionCap table despite latest version being $latestVersionForMajorMinor.
                 |Check release process and propose.sh script and fix the table.
                 |""".stripMargin
            )
          else ().asRight
      }
    }
}
