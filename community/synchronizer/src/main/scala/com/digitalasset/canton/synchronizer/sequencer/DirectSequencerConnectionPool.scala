// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer

import cats.data.EitherT
import cats.syntax.either.*
import com.daml.metrics.api.MetricsContext
import com.daml.nameof.NameOf.functionFullName
import com.digitalasset.canton.SequencerAlias
import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.config.RequireTypes.{
  NonNegativeDouble,
  NonNegativeInt,
  Port,
  PositiveInt,
}
import com.digitalasset.canton.health.HealthQuasiComponent
import com.digitalasset.canton.lifecycle.{FutureUnlessShutdown, LifeCycle}
import com.digitalasset.canton.logging.NamedLoggerFactory
import com.digitalasset.canton.networking.Endpoint
import com.digitalasset.canton.protocol.StaticSynchronizerParameters
import com.digitalasset.canton.sequencing.SequencerConnectionPenaltyConfig
import com.digitalasset.canton.sequencing.client.pool.Connection.ConnectionConfig
import com.digitalasset.canton.sequencing.client.pool.SequencerConnectionPool.{
  SequencerConnectionPoolConfig,
  SequencerConnectionPoolError,
  SequencerConnectionPoolHealth,
}
import com.digitalasset.canton.sequencing.client.pool.{SequencerConnection, SequencerConnectionPool}
import com.digitalasset.canton.time.NonNegativeFiniteDuration
import com.digitalasset.canton.topology.{PhysicalSynchronizerId, SequencerId}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.{EitherTUtil, ErrorUtil}
import com.digitalasset.nonempty.NonEmpty
import com.google.common.annotations.VisibleForTesting

import scala.concurrent.ExecutionContextExecutor

/** This connection pool is meant to be used to create a sequencer client that connects directly to
  * an in-process sequencer. Needed for cases when the sequencer node itself needs to listen to
  * specific events such as identity events.
  */
class DirectSequencerConnectionPool(
    sequencer: Sequencer,
    mySynchronizerId: PhysicalSynchronizerId,
    sequencerId: SequencerId,
    staticParameters: StaticSynchronizerParameters,
    override protected val timeouts: ProcessingTimeout,
    override protected val loggerFactory: NamedLoggerFactory,
)(implicit ec: ExecutionContextExecutor)
    extends SequencerConnectionPool {
  import DirectSequencerConnectionPool.*

  val directConnection = new DirectSequencerConnection(
    directConnectionDummyConfig,
    sequencer,
    mySynchronizerId,
    sequencerId,
    staticParameters,
    timeouts,
    loggerFactory,
  )

  override def physicalSynchronizerIdO: Option[PhysicalSynchronizerId] = Some(mySynchronizerId)

  override def staticSynchronizerParametersO: Option[StaticSynchronizerParameters] = Some(
    staticParameters
  )

  override def start()(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SequencerConnectionPoolError, Unit] =
    EitherTUtil.unitUS

  override val config: SequencerConnectionPoolConfig = directPoolConfig

  override def updateConfig(newConfig: SequencerConnectionPoolConfig)(implicit
      traceContext: TraceContext
  ): Either[SequencerConnectionPoolError, Unit] =
    ErrorUtil.internalError(
      new UnsupportedOperationException(
        s"$functionFullName is not implemented for DirectSequencerConnectionPool"
      )
    )

  override val health: SequencerConnectionPoolHealth =
    new SequencerConnectionPoolHealth.AlwaysHealthy("direct-pool-health", logger)

  override def getConnectionsHealthStatus: Seq[HealthQuasiComponent] = Seq(
    directConnection.health
  )

  override protected def onClosed(): Unit = {
    super.onClosed()
    LifeCycle.close(directConnection)(logger)
  }

  override def nbSequencers: NonNegativeInt = NonNegativeInt.one

  override def nbConnections: NonNegativeInt = NonNegativeInt.one

  override def getConnections(
      requester: String,
      nb: PositiveInt,
      excluded: Set[SequencerId],
      acceptableO: Option[Set[SequencerId]],
  )(implicit
      traceContext: TraceContext
  ): Set[SequencerConnection] = Set(directConnection)

  override def getOneConnectionPerSequencer(
      requester: String,
      acceptableO: Option[Set[SequencerId]],
  )(implicit
      traceContext: TraceContext
  ): Map[SequencerId, SequencerConnection] = Map(sequencerId -> directConnection)

  override def getAllConnections: Seq[SequencerConnection] =
    Seq(directConnection)

  override def getAllSequencerIds(implicit
      traceContext: TraceContext
  ): Map[SequencerAlias, SequencerId] = Map(
    SequencerAlias.tryCreate(
      directConnectionDummyConfig.name
    ) -> directConnection.attributes.sequencerId
  )

  @VisibleForTesting
  override val contents: Map[SequencerId, Set[SequencerConnection]] = Map(
    sequencerId -> Set(directConnection)
  )

  @VisibleForTesting
  override def connectionPenalties: Map[SequencerId, NonNegativeDouble] = Map.empty

  override def isThresholdStillReachable(
      threshold: PositiveInt,
      ignored: Set[SequencerId],
  )(implicit
      traceContext: TraceContext
  ): Either[SequencerConnectionPoolError.ThresholdUnreachableError, Unit] = Either.unit

  override val metricsContext: MetricsContext = MetricsContext.Empty
}

object DirectSequencerConnectionPool {
  private val directConnectionDummyConfig = ConnectionConfig(
    name = "direct-connection",
    endpoint = Endpoint("dummy-endpoint-direct-connection", Port.tryCreate(0)),
    transportSecurity = false,
    customTrustCertificates = None,
    expectedSequencerIdO = None,
  )

  private val directPoolConfig = SequencerConnectionPoolConfig(
    connections = NonEmpty(Seq, directConnectionDummyConfig),
    trustThreshold = PositiveInt.one,
    // Not relevant for the direct pool
    minRestartConnectionDelay = NonNegativeFiniteDuration.Zero,
    maxRestartConnectionDelay = NonNegativeFiniteDuration.Zero,
    minStableConnectionDuration = NonNegativeFiniteDuration.Zero,
    warnConnectionValidationDelay = NonNegativeFiniteDuration.Zero,
    sequencerConnectionPenaltyConfig = SequencerConnectionPenaltyConfig.default,
  )
}
