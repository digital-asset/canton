// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.nightly.topology

import cats.syntax.either.*
import com.digitalasset.canton.admin.api.client.data.StaticSynchronizerParameters
import com.digitalasset.canton.config.StartupMemoryCheckConfig.ReportingLevel
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.integration.plugins.UsePostgres
import com.digitalasset.canton.integration.tests.upgrade.CantonNetworkTopologyIntegrationTestBase
import com.digitalasset.canton.integration.{
  EnvironmentDefinition,
  SharedEnvironment,
  TestConsoleEnvironment,
}
import com.digitalasset.canton.logging.NodeLoggingUtil
import com.digitalasset.canton.synchronizer.sequencer.OnboardingStateForSequencerV2
import com.digitalasset.canton.topology.PhysicalSynchronizerId
import com.digitalasset.canton.topology.processing.SequencedTime
import com.digitalasset.canton.topology.store.StoredTopologyTransaction
import com.digitalasset.canton.topology.store.StoredTopologyTransaction.GenericStoredTopologyTransaction
import com.digitalasset.canton.topology.transaction.{
  MultiTransactionSignature,
  SignedTopologyTransaction,
  SingleTransactionSignature,
  TopologyTransaction,
  TopologyTransactionDeserializationContext,
}
import com.digitalasset.canton.util.FutureUtil
import com.digitalasset.nonempty.NonEmpty
import com.google.cloud.storage.Storage.BlobListOption
import com.google.cloud.storage.{Blob, StorageOptions}
import io.circe.parser as circeParser
import monocle.macros.syntax.lens.*
import org.apache.commons.compress.compressors.zstandard.ZstdCompressorInputStream
import org.apache.commons.io.FilenameUtils
import org.apache.pekko.NotUsed
import org.apache.pekko.stream.Materializer
import org.apache.pekko.stream.scaladsl.{Sink, Source}
import org.scalatest.concurrent.PatienceConfiguration.Timeout
import org.scalatest.time.{Minutes, Span}

import java.io.{InputStream, OutputStream, PipedInputStream, PipedOutputStream}
import java.nio.ByteBuffer
import java.nio.channels.Channels
import java.util.zip.GZIPInputStream
import scala.annotation.tailrec
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters.*
import scala.util.{Try, Using}

object CantonNetworkRecentTopologyIntegrationTest {

  /** Fails the stream if the source has no elements. The fallback must be lazy, because a plain
    * `Source.failed` fails the whole stream at start-up, even if the source is not empty.
    */
  def failIfEmpty[A](source: Source[A, NotUsed]): Source[A, NotUsed] =
    source.orElse(
      Source.lazyFuture(() =>
        Future.failed[A](new IllegalStateException("Topology snapshot contained no transactions"))
      )
    )
}

/** Try to deserialize and validate the topology state from CN as periodically exported on GCP.
  * Note: run `gcloud auth application-default login` before running this test locally for it to
  * work.
  */
trait CantonNetworkRecentTopologyIntegrationTest
    extends CantonNetworkTopologyIntegrationTestBase
    with SharedEnvironment {

  // We need very high timeouts here as the mainnet snapshot especially is huge
  // and takes very long to validate
  private val timeout = 4.hours

  /** Name of the GCP bucket that contains the CN topology snapshots */
  private val bucketName = "cn-topology-snapshots"
  private val storage = StorageOptions.getDefaultInstance.getService

  registerPlugin(new UsePostgres(loggerFactory))

  /** The environment folder name in the GCP bucket (e.g. "cilr", "mainzrh"). */
  protected def environmentName: String

  override def environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition.P1S1M1_Manual
      .withSetup { env =>
        import env.*
        participant1.start()
      }
      .addConfigTransforms(
        // We need to run this suite with a lot of extra memory to allow the snapshot to load
        _.focus(_.parameters.startupMemoryCheckConfig.reportingLevel)
          .replace(ReportingLevel.Ignore)
      )

  // We fetch data in chunks and drop the GCS connection after chunk, since processing topology is much slower,
  // than downloading the blob. Otherwise, GCS will reset long living http connections after 15-30 minutes, crashing the
  // test with the `Connection reset` error.
  def downloadAndProcessInChunks(
      blob: Blob,
      outputStream: OutputStream,
      chunkSize: Int = 10 * 1024 * 1024,
  ): Unit = {
    val totalSize = blob.getSize
    val writer = Channels.newChannel(outputStream)

    @tailrec
    def processNextChunk(currentPos: Long): Unit = {
      logger.info(
        s"Downloading chunk at position $currentPos of $totalSize bytes from blob ${blob.getName}"
      )
      if (currentPos >= totalSize) {
        ()
      } else {
        val remaining = totalSize - currentPos
        val actualChunkSize = if (remaining < chunkSize) remaining.toInt else chunkSize

        val chunkBytesRead: Try[Int] = Using(blob.reader()) { reader =>
          reader.seek(currentPos)
          val buffer = ByteBuffer.allocate(actualChunkSize)

          @tailrec
          def fillBuffer(): Unit =
            if (buffer.hasRemaining) {
              val bytesRead = reader.read(buffer)
              if (bytesRead != -1) fillBuffer()
            }

          fillBuffer()

          buffer.flip()
          writer.write(buffer)
          buffer.limit()
        }

        if (chunkBytesRead.success.value > 0) {
          processNextChunk(currentPos + chunkBytesRead.success.value)
        } else {
          ()
        }
      }
    }

    processNextChunk(0L)
  }

  private def findLatestOnboardingStateBlobName(): String = {
    val prefix = s"$environmentName/sv-1/"

    // List all blobs under the environment's sv-1/ prefix to discover snapshot folders.
    val blobs = storage
      .list(bucketName, BlobListOption.prefix(prefix))
      .iterateAll()
      .asScala
      .toSeq

    // Find the latest complete topology_snapshot folder by extracting folder names and sorting.
    // Blob names look like: mainzrh/sv-1/topology_snapshot_2026-04-15T08:12:31.642741Z/onboarding-state
    // If the file is compressed, it will be e.g. "onboarding-state.zst"
    // The exporter can upload the onboarding state before the metadata, so a folder without
    // metadata may still be in progress: skip it and use the latest complete one.
    val onboardingStatePattern = s"$prefix(topology_snapshot_[^/]+)/onboarding-state.*".r
    val metadataBlobNames = blobs.map(_.getName).filter(_.endsWith("/metadata")).toSet
    blobs
      .flatMap(blob => onboardingStatePattern.findFirstMatchIn(blob.getName))
      .filter(m => metadataBlobNames.contains(s"$prefix${m.group(1)}/metadata"))
      .map(_.matched)
      .distinct
      .sorted
      .maxOption
      .getOrElse(
        fail(
          s"No complete topology snapshot folder (onboarding-state and metadata) found in bucket $bucketName under prefix $prefix"
        )
      )
  }

  /** Download the latest onboarding-state file from the GCP bucket for [[environmentName]].
    *
    * Bucket structure:
    * {{{
    *   cn-topology-snapshots/
    *     <environment>/          (e.g. cilr, mainzrh)
    *       sv-1/
    *         topology_snapshot_<timestamp>/
    *           onboarding-state  (possibly with an extension if compressed, e.g. ".zst")
    * }}}
    *
    * We list the snapshot folders under `<environment>/sv-1/`, pick the latest one (lexicographic
    * max on the ISO timestamp), and download the `onboarding-state` blob into a local temporary
    * file.
    */
  private def downloadLatestOnboardingState(onboardingStateBlobName: String)(implicit
      ec: ExecutionContext
  ): (InputStream, String) = {

    val snapshotFolder =
      onboardingStateBlobName.substring(0, onboardingStateBlobName.lastIndexOf('/'))

    logger.info(s"Downloading $onboardingStateBlobName from bucket $bucketName")

    val blob = Option(storage.get(bucketName, onboardingStateBlobName))
      .getOrElse(
        fail(s"Blob $onboardingStateBlobName not found in bucket $bucketName")
      )

    val raw = new PipedInputStream()
    val out = new PipedOutputStream(raw)

    // Download the snapshot in a background thread, otherwise we deadlock
    FutureUtil.doNotAwait(
      Future {
        try {
          downloadAndProcessInChunks(blob, out)
        } finally out.close()
      },
      "Failed to download file from bucket",
    )

    val stream: InputStream = FilenameUtils.getExtension(onboardingStateBlobName) match {
      case "" => raw
      case "gz" => new GZIPInputStream(raw)
      case "zst" => new ZstdCompressorInputStream(raw)
      case other => fail(s"Unsupported file extension: $other")
    }
    (stream, snapshotFolder)
  }

  /** Try to download and parse the metadata file from the same snapshot folder. Returns the parsed
    * [[PhysicalSynchronizerId]] if the file exists and contains valid JSON with a "psid" field, or
    * throws an exception otherwise.
    */
  private def downloadAndParseMetadata(snapshotFolder: String): PhysicalSynchronizerId = {
    val storage = StorageOptions.getDefaultInstance.getService
    val metadataBlobName = s"$snapshotFolder/metadata"

    val blob = Option(storage.get(bucketName, metadataBlobName))
    blob
      .flatMap { b =>
        val content = new String(b.getContent(), "UTF-8")
        logger.info(s"Downloaded metadata file: $content")
        circeParser
          .parse(content)
          .toOption
          .flatMap(_.hcursor.get[String]("physicalSynchronizerId").toOption)
          .flatMap { psidStr =>
            PhysicalSynchronizerId.fromString(psidStr) match {
              case Right(psid) =>
                logger.info(s"Parsed physicalSynchronizerId from metadata: $psid")
                Some(psid)
              case Left(err) =>
                logger.warn(s"Failed to parse physicalSynchronizerId '$psidStr': $err")
                None
            }
          }
      }
      .getOrElse(
        fail(
          s"Unable to extract physical synchronizer id from topology snapshot $snapshotFolder"
        )
      )
  }

  private var psid: PhysicalSynchronizerId = _

  "Canton node " can {
    lazy val latestOnboardingStateBlobName = findLatestOnboardingStateBlobName()

    def snapshotSource()(implicit
        env: TestConsoleEnvironment
    ): (PhysicalSynchronizerId, Source[GenericStoredTopologyTransaction, NotUsed]) = {
      import env.*

      val (in, snapshotFolder) = downloadLatestOnboardingState(latestOnboardingStateBlobName)
      val physicalSynchronizerId = downloadAndParseMetadata(snapshotFolder)
      // Messages without a topology transaction (e.g. the static synchronizer parameters) are
      // skipped, the stream ends only at the end of the input.
      val transactions = Source
        .unfold(in)(stream =>
          OnboardingStateForSequencerV2
            .parseDelimitedFromTrusted(stream)
            .map(_.value.topologySnapshot)
            .map(bytesO =>
              stream -> bytesO.map(StoredTopologyTransaction.fromTrustedByteString(_).value)
            )
        )
        .mapConcat(_.toList)
      // An empty snapshot must not pass the tests silently
      val source = CantonNetworkRecentTopologyIntegrationTest
        .failIfEmpty(transactions)
        .watchTermination() { case (_, doneF) =>
          doneF.onComplete(_ => in.close())
          NotUsed
        }
      (physicalSynchronizerId, source)
    }

    "accept every topology transaction rebuilt with the tested protocol version" in {
      implicit env =>
        val (_, source) = snapshotSource()
        val static = StaticSynchronizerParameters.defaults(testedProtocolVersion).toInternal.value
        val context =
          TopologyTransactionDeserializationContext(static.synchronizerLimits.topologyLimitsView)
        implicit val materializer: Materializer = Materializer(env.actorSystem)

        // The next update of a mapping is a new transaction at the synchronizer's protocol
        // version, so rebuild each transaction at the tested one and parse it with its checks.
        def rebuildAndParse(stored: GenericStoredTopologyTransaction): Either[String, Unit] = {
          val signedTx = stored.transaction
          for {
            tx <- TopologyTransaction.create(
              signedTx.operation,
              signedTx.serial,
              signedTx.mapping,
              testedProtocolVersion,
            )
            signatures = signedTx.signatures.map {
              case single: SingleTransactionSignature =>
                SingleTransactionSignature(tx.hash, single.signature)
              case multi: MultiTransactionSignature =>
                multi.copy(transactionHashes =
                  NonEmpty.mk(Set, tx.hash, (multi.transactionHashes - signedTx.hash).toSeq*)
                )
            }
            rebuilt <- SignedTopologyTransaction.create(
              tx,
              signatures,
              signedTx.isProposal,
              testedProtocolVersion,
            )
            _ <- SignedTopologyTransaction
              .fromProtoV30(testedProtocolVersionValidation, context, rebuilt.toProtoV30)
              .leftMap(_.message)
          } yield ()
        }

        val failures = source
          .mapConcat { stored =>
            rebuildAndParse(stored).left.toOption.map { error =>
              s"${stored.mapping.code} ${stored.mapping.maybeUid.fold(
                  stored.mapping.namespace.toString
                )(_.toString)} serial=${stored.serial}: $error"
            }.toList
          }
          .runWith(Sink.seq)
          .futureValue(Timeout(timeout))

        failures shouldBe empty
    }

    "successfully validate the topology snapshot" in { implicit env =>
      // To avoid flooding the logs
      NodeLoggingUtil.setLevel(level = "INFO")
      val (downloadedPsid, source) = snapshotSource()
      psid = downloadedPsid
      // runValidation will fail if the validation fails. We discard the returned value because we don't need
      // it here and only assert that validation passed
      runValidation(
        // Index value is not important, it just needs to be an index that isn't used by default by the node
        topoStoreIdx = 11,
        source,
        timeout,
        psid = psid,
        validateInitialTopologySnapshot = true,
      ).discard
    }

    "successfully insert the non-validated topology snapshot" in { implicit env =>
      // To avoid flooding the logs
      NodeLoggingUtil.setLevel(level = "INFO")
      val (psid, source) = snapshotSource()
      // runValidation will fail if the validation fails. We discard the returned value because we don't need
      // it here and only assert that validation passed
      runValidation(
        // Index value is not important, it just needs to be an index that isn't used by default by the node
        topoStoreIdx = 12,
        source,
        timeout,
        psid = psid,
        validateInitialTopologySnapshot = false,
      ).discard
    }

    "validated and non-validated topology store contents should match" in { implicit env =>
      val store11 = getTopologyStore(11, psid)
      val store12 = getTopologyStore(12, psid)

      val hashComputationPatience = Timeout(Span(30, Minutes))

      implicit val materializer: Materializer = Materializer(env.actorSystem)
      val hash11 =
        store11
          .findEssentialStateHashAtSequencedTime(SequencedTime.MaxValue)
          .futureValueUS(hashComputationPatience)
      val hash12 =
        store12
          .findEssentialStateHashAtSequencedTime(SequencedTime.MaxValue)
          .futureValueUS(hashComputationPatience)

      if (hash11 != hash12) {
        // compare the store content hashes if the state hashes mismatch
        val source11 =
          store11.findEssentialStateAtSequencedTime(SequencedTime.MaxValue, includeRejected = true)
        val source12 =
          store12.findEssentialStateAtSequencedTime(SequencedTime.MaxValue, includeRejected = true)

        val completeF = source11
          .zip(source12)
          .runForeach { case (tx11, tx12) =>
            assert(
              tx11.hash == tx12.hash,
              s"Topology transactions differ between validated and non-validated stores: $tx11 vs $tx12",
            )
          }(materializer)
        completeF.futureValue(hashComputationPatience)
      }

      hash11 shouldBe hash12
    }
  }
}

final class CantonNetworkRecentCilrTopologyIntegrationTest
    extends CantonNetworkRecentTopologyIntegrationTest {
  override protected def environmentName: String = "cilr"
}

final class CantonNetworkRecentMainNetTopologyIntegrationTest
    extends CantonNetworkRecentTopologyIntegrationTest {
  override protected def environmentName: String = "mainzrh"
}

final class CantonNetworkRecentTestNetTopologyIntegrationTest
    extends CantonNetworkRecentTopologyIntegrationTest {
  override protected def environmentName: String = "testzrh"
}

final class CantonNetworkRecentDevNetTopologyIntegrationTest
    extends CantonNetworkRecentTopologyIntegrationTest {
  override protected def environmentName: String = "dev"
}
