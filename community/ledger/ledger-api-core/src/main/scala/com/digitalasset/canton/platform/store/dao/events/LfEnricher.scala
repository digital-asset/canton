// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.store.dao.events

import com.digitalasset.canton.logging.LoggingContextWithTrace
import com.digitalasset.canton.metrics.LedgerApiServerMetrics
import com.digitalasset.canton.platform.PackageId as LfPackageId
import com.digitalasset.canton.platform.packages.DeduplicatingPackageLoader
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.daml.lf.data.Ref.{ChoiceName, Identifier}
import com.digitalasset.daml.lf.engine as LfEngine
import com.digitalasset.daml.lf.engine.{Engine, Enricher}
import com.digitalasset.daml.lf.value.Value

import scala.concurrent.{ExecutionContext, Future}

/** Enricher for LF values.
  */
trait LfEnricher {

  def enrichContractValue(toIdentifier: Identifier, value: Value)(implicit
      ec: ExecutionContext,
      loggingContext: LoggingContextWithTrace,
  ): Future[Value]

  def enrichChoiceArgument(
      toIdentifier: Identifier,
      interfaceId: Option[Identifier],
      choiceName: ChoiceName,
      unversioned: Value,
  )(implicit
      ec: ExecutionContext,
      loggingContext: LoggingContextWithTrace,
  ): Future[Value]

  def enrichChoiceResult(
      toIdentifier: Identifier,
      interfaceId: Option[Identifier],
      choiceName: ChoiceName,
      unversioned: Value,
  )(implicit
      ec: ExecutionContext,
      loggingContext: LoggingContextWithTrace,
  ): Future[Value]

  def enrichContractKey(toIdentifier: Identifier, value: Value)(implicit
      ec: ExecutionContext,
      loggingContext: LoggingContextWithTrace,
  ): Future[Value]

  def enrichView(interfaceId: Identifier, value: Value)(implicit
      ec: ExecutionContext,
      loggingContext: LoggingContextWithTrace,
  ): Future[Value]
}

object LfEnricher {
  import LoggingContextWithTrace.implicitExtractTraceContext

  def apply(
      engine: Engine,
      forbidLocalContractIds: Boolean,
      metrics: LedgerApiServerMetrics,
      packageLoader: DeduplicatingPackageLoader,
      loadPackage: (
          LfPackageId,
          TraceContext,
      ) => Future[Option[com.digitalasset.daml.lf.archive.DamlLf.Archive]],
  ): LfEnricher =
    new Impl(
      Enricher(
        engine = engine,
        addTrailingNoneFields = false,
        forbidLocalContractIds = forbidLocalContractIds,
      ),
      metrics,
      packageLoader,
      loadPackage,
    )

  private class Impl(
      delegate: Enricher,
      metrics: LedgerApiServerMetrics,
      packageLoader: DeduplicatingPackageLoader,
      loadPackage: (
          LfPackageId,
          TraceContext,
      ) => Future[Option[com.digitalasset.daml.lf.archive.DamlLf.Archive]],
  ) extends LfEnricher {

    override def enrichContractValue(toIdentifier: Identifier, value: Value)(implicit
        ec: ExecutionContext,
        loggingContext: LoggingContextWithTrace,
    ): Future[Value] =
      consume(delegate.enrichContract(toIdentifier, value))

    override def enrichChoiceArgument(
        toIdentifier: Identifier,
        interfaceId: Option[Identifier],
        choiceName: ChoiceName,
        unversioned: Value,
    )(implicit
        ec: ExecutionContext,
        loggingContext: LoggingContextWithTrace,
    ): Future[Value] =
      consume(delegate.enrichChoiceArgument(toIdentifier, interfaceId, choiceName, unversioned))

    override def enrichChoiceResult(
        toIdentifier: Identifier,
        interfaceId: Option[Identifier],
        choiceName: ChoiceName,
        unversioned: Value,
    )(implicit
        ec: ExecutionContext,
        loggingContext: LoggingContextWithTrace,
    ): Future[Value] =
      consume(delegate.enrichChoiceResult(toIdentifier, interfaceId, choiceName, unversioned))

    override def enrichContractKey(toIdentifier: Identifier, value: Value)(implicit
        ec: ExecutionContext,
        loggingContext: LoggingContextWithTrace,
    ): Future[Value] =
      consume(delegate.enrichContractKey(toIdentifier, value))

    override def enrichView(interfaceId: Identifier, value: Value)(implicit
        ec: ExecutionContext,
        loggingContext: LoggingContextWithTrace,
    ): Future[Value] =
      consume(delegate.enrichView(interfaceId, value))

    private def consume[V](
        result: LfEngine.Result[V]
    )(implicit
        ec: ExecutionContext,
        loggingContext: LoggingContextWithTrace,
    ): Future[V] = {
      def drive(step: LfEngine.Result.Step[V]): Future[V] =
        step match {
          case LfEngine.Result.Step.Pure(r) => Future.successful(r)
          case LfEngine.Result.Step.Error(e) => Future.failed(new RuntimeException(e.message))
          case im: LfEngine.Result.Step.Impure[x, V] =>
            im.fx match {
              case LfEngine.Result.Need.Package(packageId) =>
                packageLoader
                  .loadPackage(
                    packageId = packageId,
                    delegate = packageId => loadPackage(packageId, loggingContext.traceContext),
                    metric = metrics.index.db.translation.getLfPackage,
                  )
                  .flatMap(pkgO => drive(im.resume(pkgO)))
              case other =>
                Future.failed(new RuntimeException(s"Unexpected ValueEnricher need: $other"))
            }
        }

      drive(result.start)
    }

  }

}
