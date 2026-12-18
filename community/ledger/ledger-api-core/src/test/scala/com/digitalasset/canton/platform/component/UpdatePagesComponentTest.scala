// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.component

import com.daml.ledger.api.v2.update_service.GetUpdatesPageResponse
import com.digitalasset.base.error.ErrorCode.LoggedApiException
import com.digitalasset.canton.data.Offset
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.ledger.api.*
import com.digitalasset.canton.ledger.api.TransactionShape.LedgerEffects
import com.digitalasset.canton.ledger.api.messages.update.GetUpdatesPageRequest
import com.digitalasset.canton.platform.store.PruningOffsetService
import com.digitalasset.canton.platform.store.dao.events.TopologyTransactionsStreamReader.TopologyTransactionsStreamQueryParams
import com.digitalasset.canton.platform.store.dao.events.{
  EventsRange,
  IdPageSizing,
  OffsetRange,
  QueryValidRangeImpl,
  TopologyTransactionsStreamReader,
}
import com.digitalasset.canton.platform.store.utils.QueueBasedConcurrencyLimiter
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.daml.lf.data.Ref
import com.google.protobuf.ByteString
import org.apache.pekko.stream.scaladsl.Sink
import org.scalatest.wordspec.AnyWordSpec

import scala.concurrent.Future

class UpdatePagesComponentTest extends AnyWordSpec with IndexComponentTest {
  private val nextRecordTime = new SingleStepIncreasingRecordTime

  def updateFormat(transactionShape: TransactionShape) = TemplatePartyUpdateFormat(
    includeTransactions = Some(
      TransactionFormat(
        eventFormat = EventFormat(
          filter = TemplatePartyFilter(
            filtersByParty = Map(dsoParty.value -> CumulativeFilter.templateWildcardFilter(true)),
            filtersForAnyParty = None,
          ),
          verbose = false,
        ),
        transactionShape = transactionShape,
      )
    ),
    includeReassignments = None,
    includeTopologyEvents = None,
    includeAcsCommitments = None,
    includeAcsChanges = None,
  )

  "update pages ascending with dynamic bounds" should {
    "return an empty pages with an empty ledger" in {
      val request = GetUpdatesPageRequest(
        startExclusive = None,
        endInclusive = None,
        continueStreamFromIncl = None,
        maxPageSize = 20,
        updateFormat = updateFormat(LedgerEffects),
        descendingOrder = false,
        requestChecksum = ByteString.EMPTY,
        participantChecksum = ByteString.EMPTY,
      )
      restartServices()
      val page = index.updatesPage(request).futureValue

      page.updates shouldBe empty
      page.nextPageToken shouldNot be(empty)
      page.lowestPageOffsetExclusive shouldEqual 0
      page.highestPageOffsetInclusive shouldEqual 0
    }
  }
  "update pages descending with dynamic bounds" should {
    "return an empty pages with an empty ledger" in {
      val request = GetUpdatesPageRequest(
        startExclusive = None,
        endInclusive = None,
        continueStreamFromIncl = None,
        maxPageSize = 20,
        updateFormat = updateFormat(LedgerEffects),
        descendingOrder = true,
        requestChecksum = ByteString.EMPTY,
        participantChecksum = ByteString.EMPTY,
      )
      restartServices()
      val page = index.updatesPage(request).futureValue

      page.updates shouldBe empty
      page.nextPageToken shouldBe empty
      page.lowestPageOffsetExclusive shouldEqual 0
      page.highestPageOffsetInclusive shouldEqual 0
    }

    "not throw an exception if hitting pruning offset in a middle of a page" in {
      val request = GetUpdatesPageRequest(
        startExclusive = None,
        endInclusive = None,
        continueStreamFromIncl = None,
        maxPageSize = 2,
        updateFormat = updateFormat(LedgerEffects),
        descendingOrder = true,
        requestChecksum = ByteString.EMPTY,
        participantChecksum = ByteString.EMPTY,
      )
      val create1 = creates(nextRecordTime, 10)(1)
      val create2 = creates(nextRecordTime, 10)(1)
      val create3 = creates(nextRecordTime, 10)(1)
      val create4 = creates(nextRecordTime, 10)(1)

      val pruneTo = ingestUpdates(create1)
      ingestUpdates(create2)
      ingestUpdates(create3)
      ingestUpdates(create4)

      val firstPage = index.updatesPage(request).futureValue
      index
        .prune(index.latestPrunedOffset().futureValue, Vector(), pruneTo, Vector())
        .futureValue
      eventually() {
        index.indexDbPrunedUpto.futureValue shouldEqual Some(pruneTo)
      }
      val secondPage = index
        .updatesPage(
          request.copy(continueStreamFromIncl =
            Some(Offset.tryFromLong(firstPage.lowestPageOffsetExclusive))
          )
        )
        .futureValue

      firstPage.updates should have length 2
      secondPage.updates should have length 1
      secondPage.nextPageToken shouldBe empty
    }

    "not throw an exception if hitting pruning index after page was fetched" in {
      val request = GetUpdatesPageRequest(
        startExclusive = None,
        endInclusive = None,
        continueStreamFromIncl = None,
        maxPageSize = 3,
        updateFormat = updateFormat(LedgerEffects),
        descendingOrder = true,
        requestChecksum = ByteString.EMPTY,
        participantChecksum = ByteString.EMPTY,
      )
      val create1 = creates(nextRecordTime, 10)(1)
      val create2 = creates(nextRecordTime, 10)(1)
      val create3 = creates(nextRecordTime, 10)(1)
      val create4 = creates(nextRecordTime, 10)(1)

      ingestUpdates(create1)
      val pruneTo = ingestUpdates(create2)
      ingestUpdates(create3)
      ingestUpdates(create4)

      val firstPage = index.updatesPage(request).futureValue
      index
        .prune(index.latestPrunedOffset().futureValue, Vector(), pruneTo, Vector())
        .futureValue
      eventually() {
        index.indexDbPrunedUpto.futureValue shouldEqual Some(pruneTo)
      }
      val secondPage = index
        .updatesPage(
          request.copy(continueStreamFromIncl =
            Some(Offset.tryFromLong(firstPage.lowestPageOffsetExclusive))
          )
        )
        .futureValue

      firstPage.updates should have length 3
      secondPage.updates should have length 0
      secondPage.nextPageToken shouldBe empty
    }
  }

  "update with ascending pages" should {
    "not fail if pruning bound does not catch up with current page generation" in {
      val create1 = creates(nextRecordTime, 10)(1)
      val create2 = creates(nextRecordTime, 10)(1)
      val create3 = creates(nextRecordTime, 10)(1)
      val create4 = creates(nextRecordTime, 10)(1)

      val fetchFrom = ingestUpdates(create1)
      val pruneTo = ingestUpdates(create2)
      ingestUpdates(create3)
      val fetchTo = ingestUpdates(create4)

      val request = GetUpdatesPageRequest(
        startExclusive = Some(fetchFrom.decrement),
        endInclusive = Some(fetchTo),
        continueStreamFromIncl = None,
        maxPageSize = 2,
        updateFormat = updateFormat(LedgerEffects),
        descendingOrder = false,
        requestChecksum = ByteString.EMPTY,
        participantChecksum = ByteString.EMPTY,
      )

      val firstPage = index.updatesPage(request).futureValue
      index
        .prune(index.latestPrunedOffset().futureValue, Vector(), pruneTo, Vector())
        .futureValue
      eventually() {
        index.indexDbPrunedUpto.futureValue shouldEqual Some(pruneTo)
      }
      val secondPage = index
        .updatesPage(
          request.copy(continueStreamFromIncl =
            Some(Offset.tryFromLong(firstPage.highestPageOffsetInclusive + 1))
          )
        )
        .futureValue

      firstPage.updates should have length 2
      secondPage.updates should have length 2
      secondPage.nextPageToken shouldBe empty
    }

    "fail if pruning bound does catches with current page generation" in {
      val create1 = creates(nextRecordTime, 10)(1)
      val create2 = creates(nextRecordTime, 10)(1)
      val create3 = creates(nextRecordTime, 10)(1)
      val create4 = creates(nextRecordTime, 10)(1)

      val fetchFrom = ingestUpdates(create1)
      ingestUpdates(create2)
      val pruneTo = ingestUpdates(create3)
      val fetchTo = ingestUpdates(create4)
      val request = GetUpdatesPageRequest(
        startExclusive = Some(fetchFrom.decrement),
        endInclusive = Some(fetchTo),
        continueStreamFromIncl = None,
        maxPageSize = 2,
        updateFormat = updateFormat(LedgerEffects),
        descendingOrder = false,
        requestChecksum = ByteString.EMPTY,
        participantChecksum = ByteString.EMPTY,
      )

      val firstPage = index.updatesPage(request).futureValue
      index
        .prune(index.latestPrunedOffset().futureValue, Vector(), pruneTo, Vector())
        .futureValue
      val exception = index
        .updatesPage(
          request.copy(continueStreamFromIncl =
            Some(Offset.tryFromLong(firstPage.highestPageOffsetInclusive + 1))
          )
        )
        .failed
        .futureValue

      exception shouldBe a[LoggedApiException]
      firstPage.updates should have length 2
    }
  }

  "first page of update pages ascending with dynamic bounds" should {
    // The first page of an ascending request with a dynamic lower bound reads the pruning offset,
    // and fetches the updates after it with the pruning checks skipped. If pruning moves the pruning
    // offset after the event sequential id range of the fetch was computed, the fetch cuts into
    // the pruned data. As for transactions, the topology transactions fetch must then drop the
    // pruned entries instead of failing, and leave it to the paging logic to decide whether enough
    // was fetched for the page.
    // This test computes the range before pruning and fetches after it.
    "not fail if pruning cuts into the topology transactions of the first page" in {
      val prunedParty = "first-page-pruned-party"
      val keptParties = Seq("first-page-kept-party-1", "first-page-kept-party-2")

      val pruneTo = ingestTopologyEvents(Set(prunedParty), recordTime = nextRecordTime())
      keptParties.foreach(party =>
        ingestTopologyEvents(Set(party), recordTime = nextRecordTime()).discard
      )
      val queryRange = eventsRangeFrom(pruneTo)
      prune(pruneTo)

      def readParties(skipPruningChecks: Boolean): Future[Seq[String]] =
        topologyTransactionsStreamReader
          .streamTopologyTransactions(
            TopologyTransactionsStreamQueryParams(
              queryRange = queryRange,
              descendingOrder = false,
              payloadQueriesLimiter = limiter,
              idPageSizing = IdPageSizing(minPageSize = 10, maxPageSize = 100),
              topologyFormat = TopologyFormat(
                participantAuthorizationFormat = Some(ParticipantAuthorizationFormat(None)),
                synchronizerParametersFormat = false,
                synchronizerId = None,
              ),
              maxParallelIdQueries = 1,
              maxPagesPerIdPagesBuffer = 1,
              maxPayloadsPerPayloadsPage = 10,
              maxParallelPayloadQueries = 1,
              skipPruningChecks = skipPruningChecks,
            ),
            limiter,
          )
          .mapConcat { case (_, response) =>
            response.events.map(_.getParticipantAuthorizationOnboarding.partyId)
          }
          .runWith(Sink.seq)

      readParties(skipPruningChecks = true).futureValue shouldBe keptParties
      readParties(skipPruningChecks = false).failed.futureValue shouldBe a[LoggedApiException]
    }

    "return only the topology transactions after the pruning offset" in {
      val prunedParty = "updates-page-pruned-party"
      val keptParties = (1 to 3).map(i => s"updates-page-kept-party-$i")
      val request = GetUpdatesPageRequest(
        startExclusive = None,
        endInclusive = None,
        continueStreamFromIncl = None,
        maxPageSize = 2,
        updateFormat = topologyUpdateFormat(parties = (prunedParty +: keptParties).toSet),
        descendingOrder = false,
        requestChecksum = ByteString.EMPTY,
        participantChecksum = ByteString.EMPTY,
      )

      val pruneTo = ingestTopologyEvents(Set(prunedParty), recordTime = nextRecordTime())
      val keptOffsets =
        keptParties.map(party => ingestTopologyEvents(Set(party), recordTime = nextRecordTime()))
      prune(pruneTo)

      val firstPage = index.updatesPage(request).futureValue
      val secondPage = index
        .updatesPage(
          request.copy(continueStreamFromIncl =
            Some(Offset.tryFromLong(firstPage.highestPageOffsetInclusive + 1))
          )
        )
        .futureValue

      firstPage.lowestPageOffsetExclusive shouldEqual pruneTo.unwrap
      topologyParties(firstPage) shouldBe keptParties.take(2)
      firstPage.highestPageOffsetInclusive shouldEqual keptOffsets(2).unwrap - 1
      firstPage.nextPageToken shouldNot be(empty)
      topologyParties(secondPage) shouldBe keptParties.drop(2)
    }

    "fail when requesting a first page of topology transactions before the pruning offset" in {
      val prunedParty = "updates-page-pruned-party"
      val keptParties = (1 to 3).map(i => s"updates-page-kept-party-$i")
      val pruneTo = ingestTopologyEvents(Set(prunedParty), recordTime = nextRecordTime())
      keptParties
        .map(party => ingestTopologyEvents(Set(party), recordTime = nextRecordTime()))
        .discard
      prune(pruneTo)

      val request = GetUpdatesPageRequest(
        startExclusive = Some(pruneTo.decrement),
        endInclusive = None,
        continueStreamFromIncl = None,
        maxPageSize = 2,
        updateFormat = topologyUpdateFormat(parties = (prunedParty +: keptParties).toSet),
        descendingOrder = false,
        requestChecksum = ByteString.EMPTY,
        participantChecksum = ByteString.EMPTY,
      )

      index
        .updatesPage(request)
        .failed
        .futureValue shouldBe a[LoggedApiException]
    }
  }

  private def topologyUpdateFormat(parties: Set[String]) = TemplatePartyUpdateFormat(
    includeTransactions = None,
    includeReassignments = None,
    includeTopologyEvents = Some(
      TopologyFormat(
        participantAuthorizationFormat = Some(
          ParticipantAuthorizationFormat(Some(parties.map(Ref.Party.assertFromString)))
        ),
        synchronizerParametersFormat = false,
        synchronizerId = None,
      )
    ),
    includeAcsCommitments = None,
    includeAcsChanges = None,
  )

  private def topologyParties(page: GetUpdatesPageResponse): Seq[String] =
    page.updates.flatMap(
      _.update.topologyTransaction.value.events.map(_.getParticipantAuthorizationOnboarding.partyId)
    )

  // The readers nest the limiters, so each one needs its own instance
  private def limiter = new QueueBasedConcurrencyLimiter(1, executorService)

  private lazy val eventStorageBackend = dbSupport.storageBackendFactory.createEventStorageBackend(
    ledgerEndCache = ledgerEndCache,
    stringInterning = stringInterning,
  )

  private def queryValidRange = QueryValidRangeImpl(
    ledgerEndCache = ledgerEndCache,
    pruningOffsetService = new PruningOffsetService {
      override def pruningOffset(implicit traceContext: TraceContext): Future[Option[Offset]] =
        index.indexDbPrunedUpto
    },
    loggerFactory = loggerFactory,
  )

  private def topologyTransactionsStreamReader = new TopologyTransactionsStreamReader(
    globalIdQueriesLimiter = limiter,
    globalPayloadQueriesLimiter = limiter,
    dbDispatcher = dbDispatcher,
    queryValidRange = queryValidRange,
    eventStorageBackend = eventStorageBackend,
    metrics = ledgerApiServerMetrics,
    loggerFactory = loggerFactory,
  )

  /** The events range from `startInclusive` to the ledger end, as computed before a pruning. */
  private def eventsRangeFrom(startInclusive: Offset): EventsRange = {
    val offsetRange = OffsetRange(
      startInclusive = startInclusive,
      endInclusive = index.currentLedgerEnd().value.lastOffset,
    )
    EventsRange(
      offsetRange = offsetRange,
      eventSeqIdRange =
        withConnection(eventStorageBackend.eventSequentialIdRange(offsetRange)).value,
    )
  }

  private def prune(pruneTo: Offset): Unit = {
    index
      .prune(index.latestPrunedOffset().futureValue, Vector(), pruneTo, Vector())
      .futureValue
    eventually() {
      index.indexDbPrunedUpto.futureValue shouldEqual Some(pruneTo)
    }
  }
}
