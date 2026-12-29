// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.component

import com.digitalasset.canton.data.Offset
import com.digitalasset.canton.ledger.participant.state.index.IndexerHostedPartyFilter
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.nonempty.NonEmpty

/** Ingests the PtP history fixture that [[HostedPartiesPerfTest]] reads, into an empty database. */
class HostedPartiesPrepareTest extends PerfTestBase {

  override val filenameSuffix = "lapi_hosted_parties_prepare_perf_test_" + timestamp

  override implicit val traceContext: TraceContext =
    TraceContext.createNew("lapi-hosted-parties-prepare-perf-test")

  it should "ingest the PtP history fixture" in {
    ptpHistoryIngestionFixture()
  }
}

/** Measures the duration and the party count of one hosted parties snapshot. The environment
  * variables LAPI_HOSTED_PARTIES_OFFSET, LAPI_HOSTED_PARTIES_PARTIES,
  * LAPI_HOSTED_PARTIES_SYNCHRONIZER, LAPI_HOSTED_PARTIES_PARTICIPANT and LAPI_HOSTED_PARTIES_FETCH
  * select the snapshot.
  *
  * See scripts/canton-testing/LAPI_HOSTED_PARTIES_PERF_TEST_README.md for cold runs and
  * repetitions.
  */
class HostedPartiesPerfTest extends PerfTestBase {

  override val filenameSuffix = "lapi_hosted_parties_perf_test_" + timestamp

  override implicit val traceContext: TraceContext =
    TraceContext.createNew("lapi-hosted-parties-perf-test")

  private val offsets = Map[String, Long => Long](
    "half" -> (_ / 2),
    "near-end" -> (_ - 1000),
    "ledger-end" -> identity,
  )
  private val partyLimits =
    Map("1" -> Some(1), "10" -> Some(10), "1000" -> Some(1000), "all" -> None)
  private val synchronizers = Map(
    "all" -> None,
    "rare" -> Some(synchronizer3), // 0.1% of the hostings
    "main" -> Some(synchronizer1), // 99% of the hostings
  )
  private val participants = Map("local" -> false, "all" -> true)
  private val pageSizes = Map("stream" -> None, "paginated" -> Some(10000))

  private def setting[A](variable: String, values: Map[String, A]): A = {
    val name = sys.env.getOrElse(variable, fail(s"$variable is not set"))
    values.getOrElse(name, fail(s"$variable=$name is not one of ${values.keys.mkString(", ")}"))
  }

  it should "fetch a hosted parties snapshot" in {
    val offsetOf = setting("LAPI_HOSTED_PARTIES_OFFSET", offsets)
    val partyLimit = setting("LAPI_HOSTED_PARTIES_PARTIES", partyLimits)
    val synchronizerId = setting("LAPI_HOSTED_PARTIES_SYNCHRONIZER", synchronizers)
    val allParticipants = setting("LAPI_HOSTED_PARTIES_PARTICIPANT", participants)
    val pageSize = setting("LAPI_HOSTED_PARTIES_FETCH", pageSizes)

    val filter = IndexerHostedPartyFilter(
      parties = partyLimit.map { limit =>
        val hosted = ptpPartiesHostedOn(synchronizerId, allParticipants, limit)
        assume(hosted.size == limit, "parties of the fixture match the filter")
        NonEmpty.from(hosted).value
      },
      allParticipants = allParticipants,
      synchronizerIds = synchronizerId.map(NonEmpty(Set, _)),
    )
    val ledgerEnd = index.currentLedgerEnd().value.lastOffset.unwrap
    val validAt = Some(Offset.tryFromLong(offsetOf(ledgerEnd)))

    val start = System.nanoTime()
    val hostedParties = pageSize.fold(fetchHostedParties(filter, validAt))(
      fetchHostedPartiesPaginated(_, filter, validAt)
    )
    reportMetric("hosted parties fetch time seconds", (System.nanoTime() - start) / 1e9f)
    reportMetric("hosted parties count", hostedParties.toFloat)
  }
}
