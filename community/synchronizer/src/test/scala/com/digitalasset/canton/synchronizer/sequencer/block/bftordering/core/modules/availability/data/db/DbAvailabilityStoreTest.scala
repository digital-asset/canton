// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.availability.data.db

import com.daml.nameof.NameOf.functionFullName
import com.digitalasset.canton.config.BatchAggregatorConfig
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.resource.DbStorage
import com.digitalasset.canton.store.db.{DbTest, PostgresTest}
import com.digitalasset.canton.synchronizer.block.BlockFormat
import com.digitalasset.canton.synchronizer.metrics.SequencerMetrics
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.availability.data.AvailabilityStoreTest
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.EpochNumber
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.availability.BatchId
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.{
  OrderingRequest,
  OrderingRequestBatch,
}
import com.digitalasset.canton.synchronizer.sequencer.config.SequencerCachingConfigs
import com.digitalasset.canton.tracing.{TraceContext, Traced}
import com.digitalasset.canton.version.ProtocolVersion
import com.google.protobuf.ByteString
import slick.jdbc.GetResult

import scala.annotation.tailrec
import scala.concurrent.{ExecutionContext, Future}

trait DbAvailabilityStoreTest extends AvailabilityStoreTest { this: DbTest =>

  private def createStore(protocolVersion: ProtocolVersion): DbAvailabilityStore =
    new DbAvailabilityStore(
      BatchAggregatorConfig(),
      SequencerCachingConfigs(),
      SequencerMetrics.noop(getClass.getSimpleName).bftOrdering,
      storage,
      protocolVersion,
      timeouts,
      loggerFactory,
    )(
      implicitly[ExecutionContext]
    )

  override def cleanDb(
      storage: DbStorage
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = {
    import storage.api.*
    storage.update_(
      sqlu"truncate table ord_availability_batch",
      functionFullName,
    )
  }

  private val aBatch = OrderingRequestBatch.create(
    Seq(
      Traced(
        OrderingRequest(BlockFormat.SendTag, messageId = "mid", ByteString.copyFromUtf8("payload"))
      )
    ),
    EpochNumber.First,
  )
  private val aBatchId = BatchId.from(aBatch, logger)(implicitly, TraceContext.empty)

  private def storedBatchBytes(): Future[Seq[ByteString]] = {
    import storage.api.*
    implicit val getByteString: GetResult[ByteString] =
      GetResult(r => ByteString.copyFrom(r.nextBytes()))
    storage
      .query(
        sql"select batch from ord_availability_batch".as[ByteString],
        functionFullName,
      )
      .failOnShutdown
  }

  "DbAvailabilityStore with the legacy batch format (protocol version v38 and lower)" should {

    @tailrec
    def testStoreWithProtocolVersionBeforeInclusive(protocolVersion: ProtocolVersion): Unit = {
      behave like availabilityStore(
        () => createStore(protocolVersion),
        _ => createStore(protocolVersion),
        protocolVersion,
      )

      protocolVersion.previousSupported match {
        case Some(previousProtocolVersion) =>
          testStoreWithProtocolVersionBeforeInclusive(previousProtocolVersion)
        case None => ()
      }
    }

    testStoreWithProtocolVersionBeforeInclusive(ProtocolVersion.v38)

    "store batches as raw v30.Batch bytes" in {
      val store = createStore(ProtocolVersion.v38)
      for {
        _ <- toFuture(store.addBatch(aBatchId, aBatch))
        storedBytes <- storedBatchBytes()
      } yield storedBytes shouldBe Seq(aBatch.toProtoV30.toByteString)
    }
  }

  "DbAvailabilityStore with the versioned batch format (protocol version above v38)" should {
    behave like availabilityStore(
      () => createStore(ProtocolVersion.dev),
      _ => createStore(ProtocolVersion.dev),
      ProtocolVersion.dev,
    )

    "store batches as versioned bytes" in {
      val store = createStore(ProtocolVersion.dev)
      for {
        _ <- toFuture(store.addBatch(aBatchId, aBatch))
        storedBytes <- storedBatchBytes()
      } yield storedBytes shouldBe Seq(aBatch.toByteString)
    }
  }
}

class DbAvailabilityStoreTestPostgres extends DbAvailabilityStoreTest with PostgresTest
