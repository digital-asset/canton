// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.data.db

import com.daml.nameof.NameOf.functionFullName
import com.digitalasset.canton.RichGeneratedMessage
import com.digitalasset.canton.config.BatchAggregatorConfig
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.resource.DbStorage
import com.digitalasset.canton.store.db.{DbTest, PostgresTest}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.BftSequencerBaseTest
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.BftSequencerBaseTest.FakeSigner
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.data.EpochStoreTest
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.{
  BftNodeId,
  BlockNumber,
  EpochNumber,
  ViewNumber,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.SignedMessage
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.availability.OrderingBlock
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.bfttime.CanonicalCommitSet
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.iss.BlockMetadata
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.ConsensusSegment.ConsensusMessage.PrePrepare
import com.digitalasset.canton.synchronizer.sequencing.sequencer.bftordering.v30
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.validation.ProtoUnvalidatedString
import com.digitalasset.canton.version.ProtocolVersion
import com.google.protobuf.ByteString
import org.scalatest.wordspec.AsyncWordSpec
import slick.jdbc.GetResult

import scala.concurrent.Future

trait DbEpochStoreTest extends AsyncWordSpec with BftSequencerBaseTest with EpochStoreTest {
  this: DbTest =>

  override def cleanDb(
      storage: DbStorage
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = {
    import storage.api.*
    storage.update(
      DBIO.seq(
        sqlu"truncate table ord_epochs",
        sqlu"truncate table ord_pbft_messages_in_progress",
        sqlu"truncate table ord_pbft_messages_completed",
      ),
      functionFullName,
    )
  }

  private def createStore(protocolVersion: ProtocolVersion): DbEpochStore =
    new DbEpochStore(BatchAggregatorConfig(), storage, protocolVersion, timeouts, loggerFactory)

  private def aSignedPrePrepare: SignedMessage[PrePrepare] =
    PrePrepare
      .create(
        BlockMetadata.mk(EpochNumber.First, BlockNumber.First),
        ViewNumber.First,
        OrderingBlock.empty,
        CanonicalCommitSet(Set.empty),
        from = BftNodeId("self"),
      )
      .fakeSign

  private def storedPbftMessageBytes(): Future[Seq[ByteString]] = {
    import storage.api.*
    implicit val getByteString: GetResult[ByteString] =
      GetResult(r => ByteString.copyFrom(r.nextBytes()))
    storage
      .query(
        sql"select message from ord_pbft_messages_in_progress".as[ByteString],
        functionFullName,
      )
      .failOnShutdown
  }

  "DbEpochStore with the legacy signed message format (protocol version v38 or lower)" should {
    behave like epochStore(() => createStore(ProtocolVersion.v37))

    "store signed messages as raw v30.SignedMessage bytes" in {
      val store = createStore(ProtocolVersion.v38)
      val signedPrePrepare = aSignedPrePrepare
      for {
        _ <- toFuture(store.addPrePrepare(signedPrePrepare))
        storedBytes <- storedPbftMessageBytes()
      } yield {
        storedBytes shouldBe Seq(signedPrePrepare.toProtoV30.checkedToByteString)
        v30.SignedMessage
          .parseFrom(
            storedBytes.loneElement.toByteArray
          )
          .from shouldBe ProtoUnvalidatedString("self")
      }
    }
  }

  "DbEpochStore with the versioned signed message format (protocol version above v38)" should {
    behave like epochStore(() => createStore(ProtocolVersion.dev))

    "store signed messages as versioned bytes" in {
      val store = createStore(ProtocolVersion.dev)
      val signedPrePrepare = aSignedPrePrepare
      for {
        _ <- toFuture(store.addPrePrepare(signedPrePrepare))
        storedBytes <- storedPbftMessageBytes()
      } yield storedBytes shouldBe Seq(signedPrePrepare.toByteString)
    }
  }
}

class DbEpochStoreTestPostgres extends DbEpochStoreTest with PostgresTest
