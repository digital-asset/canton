// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.component

import com.daml.ledger.api.v2.state_service.GetActiveContractsResponse
import com.daml.metrics.api.testing.InMemoryMetricsFactory
import com.daml.metrics.api.testing.InMemoryMetricsFactory.InMemoryTimer
import com.daml.metrics.api.{HistogramInventory, MetricName}
import com.digitalasset.canton.config.RequireTypes.NonNegativeLong
import com.digitalasset.canton.data.{CantonTimestamp, Offset}
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.ledger.api.TransactionShape.LedgerEffects
import com.digitalasset.canton.ledger.api.messages.state.{
  AcsContinuationPointer,
  AcsContinuationToken,
  AcsRangeInfo,
}
import com.digitalasset.canton.ledger.api.messages.update.GetUpdatesPageRequest
import com.digitalasset.canton.ledger.api.util.PageTokenUtils
import com.digitalasset.canton.ledger.api.validation.LedgerApiSizeLimitsConfig
import com.digitalasset.canton.ledger.api.{
  CumulativeFilter,
  EventFormat,
  ParticipantAuthorizationFormat,
  TemplatePartyFilter,
  TemplatePartyUpdateFormat,
  TopologyFormat,
  TransactionFormat,
  TransactionShape,
}
import com.digitalasset.canton.ledger.participant.state.Update.TopologyTransactionEffective.AuthorizationEvent
import com.digitalasset.canton.ledger.participant.state.Update.TopologyTransactionEffective.AuthorizationEvent.{
  Added,
  ChangedTo,
  Revoked,
}
import com.digitalasset.canton.ledger.participant.state.Update.TopologyTransactionEffective.AuthorizationLevel.{
  Confirmation,
  Observation,
  Submission,
}
import com.digitalasset.canton.ledger.participant.state.Update.TopologyTransactionEffective.TopologyEvent.PartyToParticipantAuthorization
import com.digitalasset.canton.ledger.participant.state.index.IndexerHostedPartyFilter
import com.digitalasset.canton.ledger.participant.state.{
  Reassignment,
  ReassignmentInfo,
  TestAcsChangeFactory,
  Update,
}
import com.digitalasset.canton.logging.LoggingContextWithTrace
import com.digitalasset.canton.metrics.{LedgerApiServerHistograms, LedgerApiServerMetrics}
import com.digitalasset.canton.participant.store.PersistedContractInstance
import com.digitalasset.canton.platform.indexer.IndexerConfig
import com.digitalasset.canton.platform.indexer.IndexerConfig.AchsConfig
import com.digitalasset.canton.platform.{ContractId, UserId, WorkflowId}
import com.digitalasset.canton.protocol.{ContractInstance, ReassignmentId}
import com.digitalasset.canton.store.db.DbStorageSetup.DbBasicConfig
import com.digitalasset.canton.topology.SynchronizerId
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.ReassignmentTag
import com.digitalasset.daml.lf.data.{Ref, Time}
import com.digitalasset.nonempty.NonEmpty
import com.google.protobuf.ByteString
import org.apache.pekko.stream.scaladsl.{Sink, Source}
import org.scalatest.concurrent.PatienceConfiguration
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.time.Span
import org.scalatest.{Assertion, Ignore}

import java.util.concurrent.atomic.{AtomicLong, AtomicReference}
import scala.concurrent.Future
import scala.concurrent.duration.{Duration, FiniteDuration}
import scala.util.Random
import scala.util.hashing.MurmurHash3

/** Goal of this test is to provide a light-weight approach to ingest synthetic Index DB data for
  * load-testing, benchmarking purposes. This test is not supposed to run in CI (this is why it is
  * ignored, and logs on WARN log level).
  */
@Ignore
class IndexComponentLoadTest extends IndexComponentLoadTestBase {

  override val ledgerApiServerMetrics: LedgerApiServerMetrics =
    new LedgerApiServerMetrics(
      new LedgerApiServerHistograms(prefix = MetricName("IndexComponentTest"))(
        new HistogramInventory
      ),
      InMemoryMetricsFactory,
    )

  it should "Index assign/unassign updates" ignore {
    val nextRecordTime = nextRecordTimeFactory()
    logger.warn(s"start preparing updates...")
    val passes = 1
    val batchesPerPasses = 50 // this is doubled: first all assign batches then all unassign batches
    val eventsPerBatch = 10
    val allUpdates =
      (1 to passes).toVector
        .flatMap(_ =>
          allAssignsThenAllUnassigns(
            nextRecordTime = nextRecordTime,
            assignPayloadLength = 400,
            unassignPayloadLength = 150,
            batchSize = eventsPerBatch,
            batches = batchesPerPasses,
          )
        ) :+ assigns(nextRecordTime(), 400)(2)
    val allUpdateSize = allUpdates.size
    logger.warn(s"prepared $allUpdateSize updates")
    indexUpdates(allUpdates)
  }

  it should "Index 10% CN ACS Export NFR fixture updates with completions" ignore cnNFRIngestionFixture(
    passes = 50,
    userIdSupplier = Some(() => UserId.assertFromString("user" + Random.nextInt(10_000))),
  )

  // will fail without an explicit flag
  it should "Index CN ACS Export NFR fixture updates" ignore cnNFRIngestionFixture()

  it should "10% CN NFR" ignore cnNFRIngestionFixture(passes = 432)

  it should "Cycle Contract Case" ignore cnNFRIngestionFixture(
    passes = 43,
    txsPerPass = 10000,
    activeTxsPerPass = 2,
  )

  it should "10% CN NFR with ACHS enabled (zero survival region)" ignore {
    val achsConfig = AchsConfig(
      validAtDistanceTarget = NonNegativeLong.tryCreate(40000L),
      lastPopulatedDistanceTarget = NonNegativeLong.tryCreate(0L),
      aggregationThreshold = 10000L,
    )
    restartServices(
      serviceParams.copy(indexerConfig = IndexerConfig(achsConfig = Some(achsConfig)))
    )
    cnNFRIngestionFixture(
      passes = 432,
      actionName = "ingesting with ACHS maintenance (zero survival region)",
    )

    // Restart to default indexer to not impact other tests
    restartServices()
  }

  it should "10% CN NFR with ACHS enabled (big survival region)" ignore {
    val achsConfig = AchsConfig(
      validAtDistanceTarget = NonNegativeLong.tryCreate(40000L),
      // the distance between a contract's creation and archival (if archived) in event sequential ids is (txsCreatedThenArchived + txsCreatedNotArchived) * txSize = 2023 * 5 = 10115
      lastPopulatedDistanceTarget = NonNegativeLong.tryCreate(20000L),
      aggregationThreshold = 10000L,
    )
    restartServices(
      serviceParams.copy(indexerConfig = IndexerConfig(achsConfig = Some(achsConfig)))
    )
    cnNFRIngestionFixture(
      passes = 432,
      actionName = "ingesting with ACHS maintenance (big survival region)",
    )

    // Restart to default indexer to not impact other tests
    restartServices()
  }

  it should "Fetch ACS" ignore TraceContext.withNewTraceContext("ACS fetch") {
    implicit traceContext =>
      fetchAcs()
  }

  it should "Fetch ACS with ACHS" ignore TraceContext.withNewTraceContext("ACS fetch with ACHS") {
    implicit traceContext =>
      restartServices(
        serviceParams.copy(indexerConfig =
          IndexerConfig(
            achsConfig = Some(
              AchsConfig(
                validAtDistanceTarget = NonNegativeLong.tryCreate(40000L),
                lastPopulatedDistanceTarget = NonNegativeLong.tryCreate(20000L),
              )
            )
          )
        )
      )
      fetchAcs()

      // Restart to default indexer to not impact other tests
      restartServices()
  }

  it should "Fetch ACS paginated" ignore TraceContext.withNewTraceContext("ACS paginated fetch") {
    implicit traceContext =>
      fetchAcsPaginated(pageSize = 1000)
  }

  it should "Fetch updates stream in ascending order" ignore {
    fetchUpdatesStream(descendingOrder = false)
  }

  it should "Fetch updates pages of size 100 in ascending order" ignore {
    fetchUpdatesPaged(100, descendingOrder = false)
  }

  it should "Fetch updates pages of size 500 in ascending order" ignore {
    fetchUpdatesPaged(500, descendingOrder = false)
  }

  it should "Fetch updates stream in descending order" ignore {
    fetchUpdatesStream(descendingOrder = true)
  }

  it should "Fetch updates pages of size 100 in descending order" ignore {
    fetchUpdatesPaged(100, descendingOrder = true)
  }

  it should "Fetch updates pages of size 500 in descending order" ignore {
    fetchUpdatesPaged(500, descendingOrder = true)
  }

  it should "Fetch completions" ignore TraceContext.withNewTraceContext("Completions") {
    implicit traceContext =>
      fetchCompletions()
  }

  it should "Ingest PtP history fixture" ignore {
    ptpHistoryIngestionFixture()
  }

  it should "Fetch hosted parties" ignore {
    fetchHostedParties()
  }

  it should "Fetch hosted parties on all participants" ignore {
    fetchHostedParties(filter = IndexerHostedPartyFilter(allParticipants = true))
  }

  it should "Fetch hosted parties on the dominant synchronizer" ignore {
    fetchHostedParties(
      filter = IndexerHostedPartyFilter(synchronizerIds = Some(NonEmpty(Set, synchronizer1)))
    )
  }

  it should "Fetch hosted parties on all participants on the dominant synchronizer" ignore {
    fetchHostedParties(
      filter = IndexerHostedPartyFilter(
        allParticipants = true,
        synchronizerIds = Some(NonEmpty(Set, synchronizer1)),
      )
    )
  }

  it should "Fetch hosted parties on a rare synchronizer" ignore {
    fetchHostedParties(
      filter = IndexerHostedPartyFilter(synchronizerIds = Some(NonEmpty(Set, synchronizer2)))
    )
  }

  it should "Fetch hosted parties on two rare synchronizers" ignore {
    fetchHostedParties(
      filter = IndexerHostedPartyFilter(
        synchronizerIds = Some(NonEmpty(Set, synchronizer2, synchronizer3))
      )
    )
  }

  it should "Fetch hosted parties for 1 party" ignore {
    fetchHostedParties(
      filter = IndexerHostedPartyFilter(
        parties = NonEmpty.from(ptpPartiesHostedOn(None, allParticipants = false, limit = 1))
      )
    )
  }

  it should "Fetch hosted parties for 1 party on all participants" ignore {
    fetchHostedParties(
      filter = IndexerHostedPartyFilter(
        parties = NonEmpty.from(ptpPartiesHostedOn(None, allParticipants = true, limit = 1)),
        allParticipants = true,
      )
    )
  }

  it should "Fetch hosted parties for 10 parties" ignore {
    fetchHostedParties(
      filter = IndexerHostedPartyFilter(
        parties = NonEmpty.from(ptpPartiesHostedOn(None, allParticipants = false, limit = 10))
      )
    )
  }

  it should "Fetch hosted parties for 1000 parties" ignore {
    fetchHostedParties(
      filter = IndexerHostedPartyFilter(
        parties = NonEmpty.from(ptpPartiesHostedOn(None, allParticipants = false, limit = 1000))
      )
    )
  }

  it should "Fetch hosted parties for 1000 parties on all participants" ignore {
    fetchHostedParties(
      filter = IndexerHostedPartyFilter(
        parties = NonEmpty.from(ptpPartiesHostedOn(None, allParticipants = true, limit = 1000)),
        allParticipants = true,
      )
    )
  }

  it should "Fetch hosted parties with combined filters" ignore {
    fetchHostedParties(
      filter = IndexerHostedPartyFilter(
        parties = NonEmpty.from(ptpPartiesHostedOn(None, allParticipants = true, limit = 1000)),
        allParticipants = true,
        synchronizerIds = Some(NonEmpty(Set, synchronizer2, synchronizer3)),
      )
    )
  }

  it should "Fetch hosted parties at a historical offset" ignore {
    // mid-history snapshot: a large part of the fixture is already hosted there
    val midLedger = Offset.tryFromLong(index.currentLedgerEnd().value.lastOffset.unwrap / 2)
    fetchHostedParties(validAt = Some(midLedger))
  }

  it should "Fetch hosted parties paginated" ignore {
    // the streamed count guards against the pagination terminating prematurely
    val streamedParties = fetchHostedParties()
    fetchHostedPartiesPaginated(pageSize = 1000) shouldBe streamedParties
  }

  it should "Measure ACHS rendering time during initialization with small survival region" ignore {
    measureAchsInitializationTime(
      regionName = "small",
      achsConfig = AchsConfig(
        validAtDistanceTarget = NonNegativeLong.tryCreate(200000L),
        lastPopulatedDistanceTarget = NonNegativeLong.tryCreate(0L),
      ),
    )
  }

  it should "Measure ACHS rendering time during initialization with big survival region" ignore {
    measureAchsInitializationTime(
      regionName = "big",
      achsConfig = AchsConfig(
        validAtDistanceTarget = NonNegativeLong.tryCreate(200000L),
        lastPopulatedDistanceTarget = NonNegativeLong.tryCreate(100000L),
      ),
    )
  }

  it should "Measure the ingestion utilization with various update sizes" ignore {
    weightedBatchingFixture()
    printIngestionMetrics()
  }
}

trait IndexComponentLoadTestBase
    extends AnyFlatSpec
    with IndexComponentTest
    with PersistenceSqlQueries {
  import IndexComponentLoadTestBase.PtpHosting

  val benchmarkedTaskPatience =
    PatienceConfiguration.Timeout(Span.convertDurationToSpan(Duration(2000, "seconds")))

  // a load test database has millions of interned strings to load, possibly from cold caches
  override protected def servicesStartupPatience: PatienceConfiguration.Timeout =
    benchmarkedTaskPatience

  val testAcsChangeFactory = TestAcsChangeFactory()

  def reportMetric(key: String, value: Float): Unit =
    logger.warn(s"Reporting metric: $key : $value")

  override val dbConfig: com.digitalasset.canton.config.DbConfig =
    DbBasicConfig(
      username = "postgres",
      password = "password",
      dbName = "load_test",
      host = "localhost",
      port = 5432,
      connectionPoolEnabled = true,
    ).toPostgresDbConfig

  override implicit val traceContext: TraceContext = TraceContext.createNew("load-test")

  protected def measureAchsInitializationTime(regionName: String, achsConfig: AchsConfig): Unit = {
    // Step 1: Clear any existing ACHS state by restarting without ACHS
    restartServices(serviceParams.copy(indexerConfig = IndexerConfig(achsConfig = None)))

    // Step 2: Measure baseline restart time without ACHS (no rendering work)
    logger.warn("Measuring baseline restart time without ACHS...")
    val baselineStart = System.currentTimeMillis()
    restartServices(serviceParams.copy(indexerConfig = IndexerConfig(achsConfig = None)))
    val baselineTime = System.currentTimeMillis() - baselineStart
    logger.warn(s"Baseline restart (no ACHS) completed in ${seconds(baselineTime)} s")

    val lastEventSeqIdBefore = getLastEventSeqId
    logger.warn(s"Last event sequential ID before enabling ACHS: $lastEventSeqIdBefore")

    val achsSizeBefore = getAchsSize
    val achsStateRows = getAchsStateRowCount
    achsSizeBefore shouldBe 0L
    achsStateRows shouldBe 0L

    // Step 3: Enable ACHS and measure rendering time
    logger.warn(
      s"Enabling ACHS with $regionName survival region (validAtDistance=${achsConfig.validAtDistanceTarget}, " +
        s"lastPopulatedDistance=${achsConfig.lastPopulatedDistanceTarget})..."
    )
    val renderStart = System.currentTimeMillis()
    restartServices(
      serviceParams.copy(indexerConfig = IndexerConfig(achsConfig = Some(achsConfig)))
    )
    val renderTime = System.currentTimeMillis() - renderStart
    val renderOverhead = renderTime - baselineTime
    logger.warn(
      s"ACHS rendering with $regionName survival region completed in ${seconds(renderTime)} s " +
        s"(rendering overhead: ${seconds(renderOverhead)} s)"
    )

    // Log and verify ACHS state after rendering
    logAchsState()
    val achsSize = getAchsSize
    val (achsValidAt, achsLastPopulated, achsLastRemoved) = getAchsState

    val initAggThreshold = AchsConfig.DefaultInitAggregationThreshold

    val removeTarget = lastEventSeqIdBefore - achsConfig.validAtDistanceTarget.unwrap
    val populateTarget = removeTarget - achsConfig.lastPopulatedDistanceTarget.unwrap

    achsValidAt shouldBe achsLastRemoved

    // Pointers should be within [target - threshold, target] due to aggregation rounding
    achsLastRemoved should be <= removeTarget
    achsLastRemoved should be >= (removeTarget - initAggThreshold).max(0L)
    achsLastPopulated should be <= populateTarget.max(0L)
    achsLastPopulated should be >= (populateTarget - initAggThreshold).max(0L)

    achsSize should be > 0L

    // Summary
    logger.warn(s"=== ACHS Rendering Time Summary (${regionName.capitalize} Survival) ===")
    logger.warn(s"Baseline restart (no ACHS): ${seconds(baselineTime)} s")
    logger.warn(
      s"${regionName.capitalize} survival region rendering: ${seconds(renderOverhead)} s (total: ${seconds(renderTime)} s, ACHS size: $achsSize)"
    )
  }

  protected def fetchAcs()(implicit traceContext: TraceContext): Unit = {
    val ledgerEndOffset = index.currentLedgerEnd().map(_.lastOffset)
    implicit val loggingContextWithTrace: LoggingContextWithTrace =
      LoggingContextWithTrace(loggerFactory)
    logger.warn("start fetching acs...")
    val startTime = System.currentTimeMillis()
    index
      .getActiveContracts(
        eventFormat = eventFormat(dsoParty.value),
        activeAt = ledgerEndOffset,
        rangeInfo = AcsRangeInfo.empty,
        configOverrides = None,
        includeIncompleteReassignments = true,
      )
      .zipWithIndex
      .runWith(Sink.last)
      .map { case (last, lastIndex) =>
        val totalMillis = System.currentTimeMillis() - startTime
        logger.warn(
          s"finished fetching acs in ${seconds(totalMillis)} s, ${lastIndex + 1} active contracts returned."
        )

        reportMetric("acs_fetch_time_seconds", totalMillis / 1000.0f)

        logger.warn(s"last active contract acs: $last")
      }
      .futureValue(
        benchmarkedTaskPatience
      )
  }

  protected def fetchCompletions()(implicit traceContext: TraceContext): Unit = {
    val ledgerEndOffset = index.currentLedgerEnd().map(_.lastOffset)
    implicit val loggingContextWithTrace: LoggingContextWithTrace =
      LoggingContextWithTrace(loggerFactory)
    logger.warn("start fetching completions...")
    val startTime = System.currentTimeMillis()
    index
      .getCompletions(
        begin = None,
        userId = None,
        parties = Set.empty,
      )
      .takeWhile(_.getCompletion.offset != ledgerEndOffset.value.positive, inclusive = true)
      .zipWithIndex
      .runWith(Sink.last)
      .map { case (last, lastIndex) =>
        val totalMillis = System.currentTimeMillis() - startTime
        logger.warn(
          s"finished fetching completions in ${seconds(totalMillis)} s, ${lastIndex + 1} completions returned."
        )

        reportMetric("completion_fetch_time_seconds", totalMillis / 1000.0f)

        logger.warn(s"last completion: $last")
      }
      .futureValue(
        benchmarkedTaskPatience
      )
  }

  protected def fetchAcsPaginated(pageSize: Int)(implicit traceContext: TraceContext): Unit = {
    implicit val loggingContextWithTrace: LoggingContextWithTrace =
      LoggingContextWithTrace(loggerFactory)
    val ledgerEndOffset = index.currentLedgerEnd().map(_.lastOffset)
    logger.warn(s"start fetching acs by pages with page size of $pageSize...")
    val startTime = System.currentTimeMillis()

    def fetch(continuationPointer: Option[AcsContinuationPointer], acc: Int): Future[Int] = index
      .getActiveContracts(
        eventFormat = eventFormat(dsoParty.value),
        activeAt = ledgerEndOffset,
        rangeInfo = AcsRangeInfo(
          continuationPointer,
          PageTokenUtils.emptyChecksum,
          Some(pageSize.toLong),
        ),
        configOverrides = None,
        includeIncompleteReassignments = true,
      )
      .runWith(Sink.collection[GetActiveContractsResponse, Vector[GetActiveContractsResponse]])
      .flatMap { page =>
        page.lastOption match {
          case Some(last) if !last.streamContinuationToken.isEmpty =>
            AcsContinuationToken.decodeAndValidate(
              expectedChecksum = PageTokenUtils.emptyChecksum,
              token = last.streamContinuationToken,
              fieldName = "stream_continuation_token",
              limit =
                LedgerApiSizeLimitsConfig().publicLapiSizeConfig.getActiveContractsRequest.streamContinuationTokenSizeLimit,
            ) match {
              case Right(continuationPointer) =>
                logger.warn(s"fetched page with ${page.size} active contracts")
                fetch(Some(continuationPointer), acc + page.size)
              case Left(error) =>
                logger.error(s"Failed to decode continuation token: ${error.getMessage}")
                Future.failed(
                  new RuntimeException(
                    s"Failed to decode continuation token: ${error.getMessage}",
                    error,
                  )
                )
            }
          case _ =>
            logger.warn("Last page received, finishing...")
            Future.successful(acc + page.size)
        }
      }

    fetch(None, 0)
      .map { total =>
        val totalMillis = System.currentTimeMillis() - startTime
        logger.warn(
          s"finished fetching acs in pages if $pageSize in ${seconds(totalMillis)} s, $total active contracts returned."
        )
      }
      .futureValue(benchmarkedTaskPatience)
  }

  // LAPI_PTP_PARTIES scales the fixture down for trying the tests out
  private val ptpFixtureParties: Int =
    sys.env.get("LAPI_PTP_PARTIES").fold(10_000_000)(_.toInt)

  private def ptpParty(index: Int): Ref.Party =
    Ref.Party.assertFromString(f"load-test-party-$index%09d")

  // The local participant comes first. There are 1001 participants because 1001 has no common
  // divisor with 100 and 1000: the parties of every synchronizer are spread over all participants.
  private val ptpParticipants: Vector[Ref.ParticipantId] =
    Vector(Ref.ParticipantId.assertFromString(IndexComponentTest.TestParticipantId)) ++
      (1 until 1001).map(index =>
        Ref.ParticipantId.assertFromString(s"load-test-participant-$index")
      )

  // Synchronizer1 hosts every party, synchronizer2 every 100th party and synchronizer3 every
  // 1000th party.
  private val ptpEveryNthPartyHostedOn: Map[SynchronizerId, Int] =
    Map(synchronizer1 -> 1, synchronizer2 -> 100, synchronizer3 -> 1000)

  // A party is hosted on three consecutive participants, the same on all its synchronizers.
  private def participantIndices(partyIndex: Int): Seq[Int] =
    (partyIndex until partyIndex + 3).map(_ % ptpParticipants.size)

  private def isRevoked(
      partyIndex: Int,
      synchronizerId: SynchronizerId,
      participantIndex: Int,
  ): Boolean =
    MurmurHash3.caseClassHash((partyIndex, synchronizerId, participantIndex)) % 10 == 0

  /** The deterministic hostings of the PtP fixture.
    *
    * Every party is hosted on 3 participants on synchronizer1. Every 100th party is also hosted on
    * 3 participants on synchronizer2, and every 1000th party on 3 participants on synchronizer3 as
    * well. For 10 million parties this gives 30.33 million hostings: 30 million on synchronizer1,
    * 300 thousand on synchronizer2 and 30 thousand on synchronizer3. A party has the same 3
    * participants on all its synchronizers: they are assigned round-robin, including the local
    * participant. Revocation is deterministic per hosting with a 10% share.
    */
  private def ptpHostings: Iterator[PtpHosting] =
    for {
      (synchronizerId, everyNthParty) <- ptpEveryNthPartyHostedOn.iterator
      partyIndex <- Iterator.range(0, ptpFixtureParties, everyNthParty)
      participantIndex <- participantIndices(partyIndex)
    } yield PtpHosting(
      party = ptpParty(partyIndex),
      participant = ptpParticipants(participantIndex),
      synchronizerId = synchronizerId,
      revoked = isRevoked(partyIndex, synchronizerId, participantIndex),
    )

  /** Ingests the PtP history of [[ptpHostings]]: every hosting is added with observation
    * permission, changed to confirmation and then to submission permission, and finally the revoked
    * hostings are revoked: approximately 94 million events for 10 million parties.
    *
    * The hostings are shuffled, so that the parties of subsequent events have no locality. Every
    * 1000 events share one update per synchronizer, approximately 250 thousand updates in total: an
    * update per event makes the ingestion three times slower and nearly doubles the database.
    *
    * All updates are prepared in memory before the ingestion, so that only the ingestion is
    * measured: this needs about 7 GB of heap, in addition to what the index services use.
    *
    * Rebuild the fixture database before rerunning: re-ingestion appends events rather than
    * replacing the earlier history.
    */
  protected def ptpHistoryIngestionFixture(): Unit = {
    logger.warn("start preparing hostings...")
    val hostings = Random.shuffle(ptpHostings.toVector)
    logger.warn(s"prepared ${hostings.size} hostings")
    val nextRecordTime = nextRecordTimeFactory()

    logger.warn("start preparing updates...")
    val steps = Iterator[(AuthorizationEvent, Iterator[PtpHosting])](
      Added(Observation) -> hostings.iterator,
      ChangedTo(Confirmation) -> hostings.iterator,
      ChangedTo(Submission) -> hostings.iterator,
      Revoked -> hostings.iterator.filter(_.revoked),
    )
    val events = for {
      (authorizationEvent, stepHostings) <- steps
      hosting <- stepHostings
    } yield hosting.synchronizerId -> PartyToParticipantAuthorization(
      party = hosting.party,
      participant = hosting.participant,
      authorizationEvent = authorizationEvent,
    )
    val updates = events
      .grouped(1000)
      .flatMap(_.groupMap(_._1)(_._2))
      .map { case (synchronizerId, events) =>
        Update.TopologyTransactionEffective(
          updateId = randomUpdateId,
          events = events.toSet,
          genericTopologyEvents = Seq.empty,
          synchronizerId = synchronizerId,
          effectiveTime = nextRecordTime(),
          traceContext = implicitly,
        ) -> Vector.empty[ContractInstance]
      }
      .toVector
    logger.warn(s"prepared ${updates.size} updates")
    indexUpdates(updates, actionName = "ingesting ptp history")
  }

  /** Random parties of [[ptpHostings]] with a hosting that is never revoked: the queries can filter
    * for hosted parties without looking them up. They are derived from the rules of the fixture, so
    * the database has to be ingested with the same rules.
    *
    * @param synchronizerId
    *   the synchronizer of the hosting. Without it any synchronizer counts: the parties are then
    *   taken from synchronizer1, which hosts every party
    * @param allParticipants
    *   whether the hostings on all participants count, or only those on the local participant
    * @param limit
    *   the number of parties: fewer are returned if the fixture has fewer
    */
  protected def ptpPartiesHostedOn(
      synchronizerId: Option[SynchronizerId],
      allParticipants: Boolean,
      limit: Int,
  ): Set[Ref.Party] = {
    val synchronizer = synchronizerId.getOrElse(synchronizer1)
    Random
      .shuffle(
        Iterator
          .range(0, ptpFixtureParties, ptpEveryNthPartyHostedOn(synchronizer))
          .filter(partyIndex =>
            participantIndices(partyIndex)
              // participant 0 is the local one
              .filter(allParticipants || _ == 0)
              .exists(!isRevoked(partyIndex, synchronizer, _))
          )
          .toVector
      )
      .take(limit)
      .map(ptpParty)
      .toSet
  }

  /** Fetches the hosted parties snapshot and checks that it is not empty.
    *
    * @return
    *   the number of parties in the snapshot
    */
  protected def fetchHostedParties(
      filter: IndexerHostedPartyFilter = IndexerHostedPartyFilter(),
      validAt: Option[Offset] = None,
  ): Long = {
    implicit val loggingContextWithTrace: LoggingContextWithTrace =
      LoggingContextWithTrace(loggerFactory)
    val snapshotAt = validAt.getOrElse(index.currentLedgerEnd().value.lastOffset)
    logger.warn(s"start hosted parties fetch at offset ${snapshotAt.unwrap}...")
    val startTime = System.currentTimeMillis()
    val (parties, hostings) = index
      .hostedParties(
        filter = filter,
        validAt = snapshotAt,
        fromExcl = None,
        limit = None,
        continuationChecksum = PageTokenUtils.emptyChecksum,
      )
      .runWith(Sink.fold((0L, 0L)) { case ((parties, hostings), response) =>
        (parties + 1, hostings + response.getHostedParty.hostingParticipants.size)
      })
      .futureValue(benchmarkedTaskPatience)
    val millis = System.currentTimeMillis() - startTime
    logger.warn(
      s"finished hosted parties fetch in ${seconds(millis)} s, $parties hosted parties with $hostings hostings returned."
    )
    parties should be > 0L
    parties
  }

  /** @return
    *   the number of parties in the hosted parties snapshot fetched page by page
    */
  protected def fetchHostedPartiesPaginated(
      pageSize: Int,
      filter: IndexerHostedPartyFilter = IndexerHostedPartyFilter(),
      validAt: Option[Offset] = None,
  ): Long = {
    implicit val loggingContextWithTrace: LoggingContextWithTrace =
      LoggingContextWithTrace(loggerFactory)
    val snapshotAt = validAt.getOrElse(index.currentLedgerEnd().value.lastOffset)
    logger.warn(
      s"start fetching hosted parties pages of size $pageSize at offset ${snapshotAt.unwrap}..."
    )
    val startTime = System.currentTimeMillis()

    def fetchPage(
        fromExcl: Option[Ref.Party],
        parties: Long,
        slowestPageMillis: Long,
    ): Future[(Long, Long)] = {
      val pageStartTime = System.currentTimeMillis()
      index
        .hostedParties(
          filter = filter,
          validAt = snapshotAt,
          fromExcl = fromExcl,
          limit = Some(pageSize),
          continuationChecksum = PageTokenUtils.emptyChecksum,
        )
        .runWith(Sink.seq)
        .flatMap { page =>
          val pageMillis = System.currentTimeMillis() - pageStartTime
          val slowestSoFarMillis = slowestPageMillis.max(pageMillis)
          page.lastOption.map(last => Ref.Party.assertFromString(last.getHostedParty.party)) match {
            case Some(lastParty) if page.sizeIs == pageSize =>
              fetchPage(Some(lastParty), parties + page.size, slowestSoFarMillis)
            case _ =>
              Future.successful((parties + page.size, slowestSoFarMillis))
          }
        }
    }

    val (parties, slowestPageMillis) =
      fetchPage(None, 0L, 0L).futureValue(benchmarkedTaskPatience)
    val millis = System.currentTimeMillis() - startTime
    logger.warn(
      s"finished fetching hosted parties in pages of $pageSize in ${seconds(millis)} s, " +
        s"$parties hosted parties returned, slowest page took ${seconds(slowestPageMillis)} s."
    )
    parties
  }

  protected def seconds(milliseconds: Long): String = {
    val secs = milliseconds / 1000
    val millis = milliseconds.abs - secs.abs * 1000
    val milliString = (1000 + millis).toString.substring(1)
    secs.toString + '.' + milliString
  }

  private def startRecordTime(): CantonTimestamp = {
    logger.warn(s"looking up base record time")
    // Record times only increase per synchronizer: the baseline has to be after all of them.
    val lastRecordTime = index
      .currentLedgerEnd()
      .flatMap(_.synchronizerIndices.values.map(_.recordTime).maxOption)
    lastRecordTime match {
      case Some(recordTime) =>
        logger.warn("looks like ledger not empty, using the last record time of all synchronizers")
        recordTime
      case None =>
        // empty ledger getting now
        logger.warn(s"looks like ledger is empty, using now as a baseline record time")
        CantonTimestamp.now()
    }
  }

  protected def nextRecordTimeFactory(
      from: CantonTimestamp = startRecordTime()
  ): () => CantonTimestamp = {
    val recordTime = new AtomicReference(from)
    () => recordTime.updateAndGet(_.immediateSuccessor)
  }

  /** Creates and ingests passes * txsPerPass transactions, each with 5 contracts. After each pass,
    * all but activeTxsPerPass of the txsPerPass transactions are archived.
    */
  protected def cnNFRIngestionFixture(
      passes: Int = 4320,
      txsPerPass: Int = 2023,
      activeTxsPerPass: Int = 23,
      yesIReallyWantToRunIt: Boolean = false,
      actionName: String = "ingesting",
      userIdSupplier: Option[() => UserId] = None,
  ): Unit = {
    def ingestionIteration(): Unit = {
      logger.warn(s"start preparing updates...")
      val start = startRecordTime()
      if (!yesIReallyWantToRunIt)
        fail(
          "WARNING! Please check if you really want to do this! The following parameters result in a fixture probably not fitting in the memory. Please verify parameters. Bigger workloads are possible with doing multiple iterations."
        )
      val txSize = 5
      val txsCreatedAndArchivedPerPass = txsPerPass - activeTxsPerPass
      val createPayloadLength = 300
      val archiveArgumentPayloadLengthFromTo = (13, 38)
      val archiveResultPayloadLengthFromTo = (13, 58)
      val allUpdates = Source(1 to passes)
        .mapAsync(10) { index =>
          Future {
            val nextRecordTime: () => CantonTimestamp = nextRecordTimeFactory(
              // giving 1 000 000 000 immediate successors between passes
              start.plusSeconds(1000 * index.toLong)
            )
            createsAndArchives(
              nextRecordTime = nextRecordTime,
              txSize = txSize,
              txsCreatedThenArchived = txsCreatedAndArchivedPerPass,
              txsCreatedNotArchived = activeTxsPerPass,
              createPayloadLength = createPayloadLength,
              archiveArgumentPayloadLengthFromTo = archiveArgumentPayloadLengthFromTo,
              archiveResultPayloadLengthFromTo = archiveResultPayloadLengthFromTo,
              userIdSupplier = userIdSupplier,
            )
          }
        }
        .runWith(Sink.seq)
        .futureValue(benchmarkedTaskPatience)
        .toVector
        .flatten
      val allUpdateSize = allUpdates.size
      logger.warn(s"prepared $allUpdateSize updates")
      indexUpdates(allUpdates, actionName = actionName)
    }

    (1 to 1).foreach { i =>
      logger.warn(s"ingestion iteration: $i started")
      ingestionIteration()
      logger.warn(s"ingestion iteration: $i finished")
    }
  }

  protected def weightedBatchingFixture(
      passes: Int = 1,
      txsCreatedThenArchived: Int = 2023,
      txsCreatedNotArchived: Int = 23,
      txsNoDbDto: Int = 800,
      txSizeMean: Int = 400,
      actionName: String = "ingesting",
  ): Unit = {
    val nextRecordTime: () => CantonTimestamp = nextRecordTimeFactory()
    val createPayloadLengthFromTo = (13, 58)
    val archiveArgumentPayloadLengthFromTo = (13, 38)
    val archiveResultPayloadLengthFromTo = (13, 58)
    logger.warn(s"start preparing updates...")
    val allUpdates = (1 to passes).toVector
      .flatMap(_ =>
        createsArchivesAndNoDbDtoUpdates(
          nextRecordTime = nextRecordTime,
          txsCreatedThenArchived = txsCreatedThenArchived,
          txsCreatedNotArchived = txsCreatedNotArchived,
          txsNoDbDto = txsNoDbDto,
          txSizeMean = txSizeMean,
          createPayloadLengthFromTo = createPayloadLengthFromTo,
          archiveArgumentPayloadLengthFromTo = archiveArgumentPayloadLengthFromTo,
          archiveResultPayloadLengthFromTo = archiveResultPayloadLengthFromTo,
        )
      )
    logger.warn(s"prepared ${allUpdates.size} updates")
    indexUpdates(allUpdates, actionName = actionName)
    logger.warn(s"ingestion finished")
  }

  protected def printIngestionMetrics(): Unit = {
    val values = ledgerApiServerMetrics.indexer.ingestion.executionTimer
      .asInstanceOf[InMemoryTimer]
      .data
      .recordedValues
    val executionTimeSamples = values.values.flatten
    val min = executionTimeSamples.min
    val max = executionTimeSamples.max
    val avg = executionTimeSamples.sum / executionTimeSamples.size
    val cnt = executionTimeSamples.size
    val stddev = math
      .sqrt(
        executionTimeSamples.map(t => (t - avg) * (t - avg)).sum.toDouble
          / executionTimeSamples.size
      )
      .toLong
    logger.warn(s"Ingestion execution time samples (seconds): min = ${seconds(
        min
      )}, max = ${seconds(max)}, avg = ${seconds(avg)}, stddev = ${seconds(stddev)}, count = $cnt")
  }

  protected def withReporter[UpdateT, ResultT, Out](
      updates: Vector[UpdateT],
      parallelism: Int,
      process: UpdateT => Future[ResultT],
      action: String,
      sink: Sink[ResultT, Future[Out]],
      waitingMessage: String = "",
      endCheck: () => Assertion = () => succeed,
  ): Out = {
    val numOfUpdates = updates.size
    val startTime = System.currentTimeMillis()
    val state = new AtomicLong(0L)
    logger.warn(s"start $action $numOfUpdates updates...")
    val reportingSeconds = 5
    val reporter = actorSystem.scheduler.scheduleAtFixedRate(
      initialDelay = FiniteDuration(reportingSeconds, "seconds"),
      interval = FiniteDuration(reportingSeconds, "seconds"),
    )(new Runnable {
      val lastState = new AtomicLong(0L)
      override def run(): Unit = {
        val current = state.get()
        val last = lastState.getAndSet(current)
        val reportRate = (current - last) / reportingSeconds
        val avgRate = current * 1000L / (System.currentTimeMillis() - startTime)
        val minutesLeft = (numOfUpdates - current) / avgRate / 60
        logger.warn(
          s"$action $current/$numOfUpdates, ${100L * current / numOfUpdates}% (since last: ${current - last}, $reportRate update/seconds) (avg: $avgRate update/seconds, estimated minutes left: $minutesLeft)..."
        )
      }
    })
    Source
      .fromIterator(() => updates.iterator)
      .async
      .mapAsync(parallelism)(process)
      .async
      .map { elem =>
        state.incrementAndGet()
        elem
      }
      .runWith(sink)
      .map { result =>
        reporter.cancel()
        logger.warn(
          s"finished $action $numOfUpdates updates to indexer" + waitingMessage
        )
        eventually(
          timeUntilSuccess = FiniteDuration(1000, "seconds"),
          maxPollInterval = FiniteDuration(100, "milliseconds"),
        )(endCheck())
        val avgRate = numOfUpdates * 1000L / (System.currentTimeMillis() - startTime)
        logger.warn(
          s"finished $action $numOfUpdates updates with average rate $avgRate updates/second"
        )
        reportMetric(
          s"$action time seconds",
          ((System.currentTimeMillis() - startTime) / 1000L).toFloat,
        )
        reportMetric(s"$action avg rate", avgRate.toFloat)
        result
      }
      .futureValue(
        PatienceConfiguration.Timeout(Span.convertDurationToSpan(Duration(200000, "seconds")))
      )
  }

  protected def indexUpdates(
      updates: Vector[(Update, Vector[ContractInstance])],
      actionName: String = "ingesting",
  ): Unit = {
    val startTime = System.currentTimeMillis
    val updatesWithIds = fillUpdatesWithInternalContractIds(updates)
    val ledgerEndLongBefore =
      index.currentLedgerEnd().map(_.lastOffset.unwrap).getOrElse(0L)
    withReporter(
      updates = updatesWithIds,
      parallelism = 1,
      process = ingestUpdateAsync,
      action = actionName,
      sink = Sink.ignore,
      waitingMessage = ", waiting for all to be indexed...",
      endCheck = () =>
        (index
          .currentLedgerEnd()
          .map(_.lastOffset.unwrap)
          .getOrElse(0L) - ledgerEndLongBefore) shouldBe updates.size,
    ).discard
    val timeSpan = seconds(System.currentTimeMillis - startTime)
    logger.warn(s"Ingestion cycle completed in $timeSpan seconds")
    logAchsState()
  }

  protected def logAchsState(): Unit = {
    val achsStateRows = getAchsStateRowCount
    if (achsStateRows > 0) {
      val lastEventSeqId = getLastEventSeqId
      val achsSize = getAchsSize
      val (achsValidAt, achsLastPopulated, achsLastRemoved) = getAchsState
      logger.warn(
        s"ACHS state: lastEventSequentialId=$lastEventSeqId, size=$achsSize, validAt=$achsValidAt, lastPopulated=$achsLastPopulated, lastRemoved=$achsLastRemoved"
      )
    } else {
      logger.warn("ACHS state: not initialized (no rows in lapi_achs_state)")
    }
  }

  private def fillUpdatesWithInternalContractIds(
      updates: Vector[(Update, Vector[ContractInstance])]
  ): Vector[Update] =
    withReporter[(Update, Vector[ContractInstance]), Update, Seq[Update]](
      updates = updates,
      parallelism = 100,
      process = (storeContracts _).tupled,
      action = "storing contracts of updates",
      sink = Sink.seq,
    ).toVector

  protected def allAssignsThenAllUnassigns(
      nextRecordTime: () => CantonTimestamp,
      assignPayloadLength: Int,
      unassignPayloadLength: Int,
      batchSize: Int,
      batches: Int,
  ): Vector[(Update.SequencedReassignmentAccepted, Vector[ContractInstance])] = {
    val assigned =
      Vector
        .fill(batches)(batchSize)
        .map(size => assigns(nextRecordTime(), assignPayloadLength)(size))

    val cidBatches =
      assigned.map(_._2.map(_.contractId))

    assigned ++ cidBatches.map(cids =>
      unassigns(nextRecordTime(), unassignPayloadLength)(cids) -> Vector.empty
    )
  }

  protected def assigns(recordTime: CantonTimestamp, payloadLength: Int)(
      size: Int
  ): (Update.SequencedReassignmentAccepted, Vector[ContractInstance]) = {
    val (reassignments, contracts) =
      (0 until size)
        .map(index =>
          assign(
            nodeId = index,
            ledgerEffectiveTime = recordTime.underlying,
            argumentPayload = randomString(payloadLength),
          )
        )
        .unzip

    reassignment(
      sourceSynchronizerId = synchronizer2,
      targetSynchronizerId = synchronizer1,
      synchronizerId = synchronizer1,
      recordTime = recordTime,
      workflowId = None,
    )(reassignments) -> contracts.toVector
  }

  protected def unassigns(recordTime: CantonTimestamp, payloadLength: Int)(
      coids: Seq[ContractId]
  ): Update.SequencedReassignmentAccepted =
    reassignment(
      sourceSynchronizerId = synchronizer1,
      targetSynchronizerId = synchronizer2,
      synchronizerId = synchronizer1,
      recordTime = recordTime,
      workflowId = Some(
        WorkflowId.assertFromString(randomString(payloadLength))
      ), // mimick unassign payload with workflowID. This is also stored with all events.
    )(coids.zipWithIndex.map { case (coid, index) =>
      unassign(
        coid = coid,
        nodeId = index,
      )
    })

  protected def assign(
      nodeId: Int,
      ledgerEffectiveTime: Time.Timestamp,
      argumentPayload: String,
  ): (Reassignment.Assign, ContractInstance) = {
    val contract = genContract(
      argumentPayload = argumentPayload,
      template = templates(0),
      signatories = Set(dsoParty),
      ledgerEffectiveTime = ledgerEffectiveTime,
    )
    Reassignment.Assign(
      reassignmentCounter = 10L,
      nodeId = nodeId,
      persistedContractInstance = PersistedContractInstance(
        internalContractId = -1, // will be filled later
        inst = contract.inst,
      ),
      representativePackageId = contract.templateId.packageId,
    ) -> contract
  }

  protected def unassign(
      coid: ContractId,
      nodeId: Int,
  ): Reassignment.Unassign =
    Reassignment.Unassign(
      contractId = coid,
      templateId = templates(0),
      packageName = packageName,
      stakeholders = Set(dsoParty.value),
      assignmentExclusivity = None,
      reassignmentCounter = 11L,
      nodeId = nodeId,
      keyOpt = None,
    )

  protected def reassignment(
      sourceSynchronizerId: SynchronizerId,
      targetSynchronizerId: SynchronizerId,
      synchronizerId: SynchronizerId,
      recordTime: CantonTimestamp,
      workflowId: Option[WorkflowId],
  )(reassignments: Seq[Reassignment]): Update.SequencedReassignmentAccepted =
    Update.SequencedReassignmentAccepted(
      optCompletionInfo = None,
      workflowId = workflowId,
      updateId = randomUpdateId,
      reassignmentInfo = ReassignmentInfo(
        sourceSynchronizer = ReassignmentTag.Source(sourceSynchronizerId),
        targetSynchronizer = ReassignmentTag.Target(targetSynchronizerId),
        submitter = Some(dsoParty.value),
        reassignmentId = ReassignmentId.tryCreate("000123"),
        unassignmentRecordTime = CantonTimestamp.Epoch,
        isReassigningParticipant = false,
      ),
      reassignment = Reassignment.Batch(reassignments.head, reassignments.tail*),
      recordTime = recordTime,
      synchronizerId = synchronizerId,
      acsChangeFactory = testAcsChangeFactory,
      traceContext = implicitly,
    )

  def updateFormat(transactionShape: TransactionShape) = TemplatePartyUpdateFormat(
    includeTransactions = Some(
      TransactionFormat(
        eventFormat = EventFormat(
          filter = TemplatePartyFilter(
            filtersByParty = Map(),
            filtersForAnyParty = Some(CumulativeFilter.templateWildcardFilter(true)),
          ),
          verbose = true,
        ),
        transactionShape = transactionShape,
      )
    ),
    includeReassignments = Some(
      EventFormat(
        filter = TemplatePartyFilter(
          filtersByParty = Map(),
          filtersForAnyParty = Some(CumulativeFilter.templateWildcardFilter(true)),
        ),
        verbose = true,
      )
    ),
    includeTopologyEvents = Some(
      TopologyFormat(
        participantAuthorizationFormat = Some(
          ParticipantAuthorizationFormat(None)
        ),
        synchronizerParametersFormat = false,
        synchronizerId = None,
      )
    ),
    includeAcsCommitments = None,
    includeAcsChanges = None,
  )

  protected def fetchUpdatesStream(descendingOrder: Boolean): Unit = {
    implicit val loggingContextWithTrace: LoggingContextWithTrace =
      LoggingContextWithTrace(loggerFactory)
    logger.warn("start fetching updates stream...")
    val startTime = System.currentTimeMillis()
    val ledgerEnd = index.currentLedgerEnd()
    val source = index.updates(
      begin = None,
      endAt = ledgerEnd.map(_.lastOffset),
      updateFormat = updateFormat(LedgerEffects),
      descendingOrder = descendingOrder,
      skipPruningChecks = false,
    )
    val fetchAndCountUpdates =
      source.grouped(1000).map(_.size).runWith(Sink.seq)(materializer).map(_.sum)

    fetchAndCountUpdates
      .map { count =>
        val totalMillis = System.currentTimeMillis() - startTime
        logger.warn(
          s"finished fetching updates in ${if (descendingOrder) "descending"
            else "ascending"} order in ${seconds(totalMillis)} s, $count transactions returned."
        )
        reportMetric(
          "updates stream fetch time seconds",
          totalMillis / 1000.0f,
        )
      }
      .futureValue(
        benchmarkedTaskPatience
      )
  }

  protected def fetchUpdatesPaged(pageSize: Int, descendingOrder: Boolean): Unit = {
    implicit val loggingContextWithTrace: LoggingContextWithTrace =
      LoggingContextWithTrace(loggerFactory)

    def fetchAllPages(
        request: GetUpdatesPageRequest,
        fetchedSoFar: Int,
    ): Future[Int] =
      index
        .updatesPage(request)
        .flatMap(response =>
          response.nextPageToken match {
            case Some(_) =>
              fetchAllPages(
                request.copy(continueStreamFromIncl =
                  Some(
                    if (descendingOrder)
                      Offset.tryFromLong(response.lowestPageOffsetExclusive)
                    else
                      Offset.tryFromLong(response.highestPageOffsetInclusive + 1)
                  )
                ),
                fetchedSoFar + response.updates.size,
              )
            case None => Future.successful(fetchedSoFar + response.updates.size)
          }
        )

    logger.warn(s"start fetching updates pages($pageSize) in ${if (descendingOrder) "descending"
      else "ascending"} order...")
    val startTime = System.currentTimeMillis()
    val ledgerEnd = index.currentLedgerEnd()
    val request = GetUpdatesPageRequest(
      startExclusive = None,
      endInclusive = ledgerEnd.map(_.lastOffset),
      continueStreamFromIncl = None,
      maxPageSize = pageSize,
      updateFormat = updateFormat(LedgerEffects),
      descendingOrder = descendingOrder,
      requestChecksum = ByteString.empty(),
      participantChecksum = ByteString.empty(),
    )
    val fetchAndCountUpdates = fetchAllPages(request, 0)

    fetchAndCountUpdates
      .map { count =>
        val totalMillis = System.currentTimeMillis() - startTime
        logger.warn(
          s"finished fetching paged($pageSize) updates in ${if (descendingOrder) "descending"
            else "ascending"} order in ${seconds(totalMillis)} s, $count transactions returned."
        )
      }
      .futureValue(
        benchmarkedTaskPatience
      )
  }
}

object IndexComponentLoadTestBase {

  private final case class PtpHosting(
      party: Ref.Party,
      participant: Ref.ParticipantId,
      synchronizerId: SynchronizerId,
      revoked: Boolean,
  )
}
