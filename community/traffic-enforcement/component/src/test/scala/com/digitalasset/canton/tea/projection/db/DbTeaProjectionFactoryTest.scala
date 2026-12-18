// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.tea.projection.db

import com.daml.metrics.api.testing.InMemoryMetricsFactory
import com.daml.metrics.api.{HistogramInventory, MetricName, MetricsContext}
import com.daml.nameof.NameOf.functionFullName
import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.platform.apiserver.services.metrics.{
  TrafficEnforcementInventory,
  TrafficEnforcementMetrics,
}
import com.digitalasset.canton.platform.config.TrafficEnforcementServerConfig
import com.digitalasset.canton.platform.config.TrafficEnforcementServerConfig.ProjectionConfig
import com.digitalasset.canton.resource.DbStorage
import com.digitalasset.canton.store.db.{DbTest, H2Test, PostgresTest}
import com.digitalasset.canton.tea.projection.{
  CompletionAccountingPolicy,
  TeaProjectionFactory,
  TeaProjectionTest,
  TeaTrafficStore,
}
import com.digitalasset.canton.tracing.TraceContext
import org.apache.pekko.actor.typed.ActorSystem
import org.scalatest.wordspec.AnyWordSpec

trait DbTeaProjectionFactoryTest extends AnyWordSpec with BaseTest with TeaProjectionTest {
  this: DbTest =>

  override def cleanDb(
      storage: DbStorage
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = {
    import storage.api.*
    storage.update(
      DBIO.seq(
        sqlu"truncate table par_traffic_enforcement_event",
        sqlu"truncate table par_traffic_enforcement_balance",
        sqlu"truncate table par_traffic_enforcement_correlations",
        sqlu"truncate table par_traffic_enforcement_uncharged_completions",
        sqlu"truncate table par_traffic_enforcement_state",
        sqlu"truncate table par_traffic_enforcement_routing_budgets",
        // Double quotes to force H2 to use lower case table names
        sqlu"""truncate table "pekko_projection_offset_store"""",
        sqlu"""truncate table "pekko_projection_management"""",
      ),
      functionFullName,
    )
  }

  // The DB backends persist the offset in the pekko offset store, so a restarted projection
  // resumes exactly where the previous one left off.
  override protected def offsetsArePersisted: Boolean = true

  // The deltas of an event and the offset bump run in the same DB transaction.
  override protected def deltasAreAppliedAtomically: Boolean = true

  // The store is a stateless query wrapper; data isolation between tests is provided by cleanDb.
  // The execution context comes from HasExecutionContext (mixed in via DbTest).
  private lazy val dbStore: TeaDbTrafficStore =
    new TeaDbTrafficStore(
      storage,
      loggerFactory,
      timeouts,
      TrafficEnforcementServerConfig.Internal().databaseQueryTimeout,
      TrafficEnforcementServerConfig.Internal().accountLookupTimeout,
    )

  override protected def createBackend()(implicit system: ActorSystem[?]): Backend =
    new Backend {
      override val metricsFactory = new InMemoryMetricsFactory
      override val metrics = new TrafficEnforcementMetrics(
        inventory = new TrafficEnforcementInventory(MetricName("test"))(new HistogramInventory()),
        metricsFactory = metricsFactory,
      )(MetricsContext.Empty)

      override val store: TeaTrafficStore = dbStore
      // The slick projection needs the raw single/multi storage, not the idempotency wrapper.
      override def newProjection(policy: CompletionAccountingPolicy): TeaProjectionFactory =
        new TeaDbProjectionFactory(
          storage.underlying,
          loggerFactory,
          dbStore,
          ProjectionConfig(),
          metrics,
          policy,
        )
    }

  "DbTeaProjection" should {
    behave like teaProjection()
  }
}

class DbTeaProjectionFactoryPostgresTest extends DbTeaProjectionFactoryTest with PostgresTest

class DbTeaProjectionFactoryH2Test extends DbTeaProjectionFactoryTest with H2Test
