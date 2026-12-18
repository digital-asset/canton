// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.http

import cats.instances.option.*
import cats.syntax.show.*
import com.daml.grpc.adapter.PekkoExecutionSequencerPool
import com.daml.ledger.resources.ResourceOwner
import com.daml.tls.TlsServerConfig
import com.digitalasset.canton.auth.{AuthInterceptor, Authorizer}
import com.digitalasset.canton.config.ApiLoggingConfig
import com.digitalasset.canton.http.metrics.HttpApiMetrics
import com.digitalasset.canton.http.util.Logging.instanceUUIDLogCtx
import com.digitalasset.canton.ledger.participant.state.PackageSyncService
import com.digitalasset.canton.logging.NamedLoggerFactory
import com.digitalasset.canton.platform.PackagePreferenceBackend
import com.digitalasset.canton.tracing.NoTracing
import io.grpc.Channel
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.Materializer

import java.nio.file.Path
import scala.concurrent.ExecutionContext

object HttpApiServer extends NoTracing {

  def apply(
      config: JsonApiConfig,
      httpsConfiguration: Option[TlsServerConfig],
      channel: Channel,
      authorizer: Authorizer,
      packageSyncService: PackageSyncService,
      loggerFactory: NamedLoggerFactory,
      authInterceptor: AuthInterceptor,
      packagePreferenceBackend: PackagePreferenceBackend,
      trafficEnforcementEnabled: Boolean,
      apiLoggingConfig: ApiLoggingConfig,
      executionContext: ExecutionContext,
  )(implicit
      jsonApiMetrics: HttpApiMetrics
  ): ResourceOwner[Unit] = {
    val logger = loggerFactory.getTracedLogger(getClass)
    for {
      actorSystem <- ResourceOwner.forActorSystem(() => ActorSystem("http-json-ledger-api"))
      materializer <- ResourceOwner.forMaterializer(() => Materializer(actorSystem))
      executionSequencerFactory <- ResourceOwner.forCloseable(() =>
        new PekkoExecutionSequencerPool("httpPool", executionContext)(actorSystem)
      )
      serverBinding <- instanceUUIDLogCtx(implicit loggingContextOf =>
        new HttpService(
          config,
          httpsConfiguration,
          channel,
          packageSyncService,
          packagePreferenceBackend,
          trafficEnforcementEnabled,
          apiLoggingConfig,
          loggerFactory,
        )(
          actorSystem,
          materializer,
          executionSequencerFactory,
          loggingContextOf,
          jsonApiMetrics,
          authInterceptor,
          authorizer,
        )
      )
    } yield {
      logger.info(
        s"HTTP JSON API Server started with (address=${config.address: String}" +
          s", port=${config.port}" +
          s", portFile=${config.portFile: Option[Path]}" +
          s", pathPrefix=${config.pathPrefix}" +
          s", wsConfig=${config.websocketConfig.show}" +
          ")"
      )
    }
  }
}
