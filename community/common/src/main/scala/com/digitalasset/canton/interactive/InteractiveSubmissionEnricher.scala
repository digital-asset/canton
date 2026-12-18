// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.interactive

import cats.data.{EitherT, NonEmptySet}
import cats.implicits.toBifunctorOps
import com.digitalasset.canton.LfPackageId
import com.digitalasset.canton.interactive.InteractiveSubmissionEnricher.{
  EnrichmentError,
  GeneralEnrichmentError,
  MissingLegacyKeyPackageError,
}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.PackageConsumer.PackageResolver
import com.digitalasset.daml.lf.engine.*
import com.digitalasset.daml.lf.transaction.{FatContractInstance, VersionedTransaction}

import scala.collection.immutable.SortedSet
import scala.concurrent.ExecutionContext

class InteractiveSubmissionEnricher(engine: Engine, packageResolver: PackageResolver) {
  private lazy val enricher = Enricher(
    engine,
    // TODO(i21582) Because we do not hash suffixed CIDs, we need to disable validation of suffixed CIDs otherwise enrichment
    // will fail
    forbidLocalContractIds = false,
    // Add type info for the pretty-printed prepared transaction
    addTypeInfo = true,
    // Add field names for the pretty-printed prepared transaction
    addFieldNames = true,
    // Do not add trailing none fields to stay consistent between the submitted transaction and the re-interpreted transaction
    // Without this, conformance checking will fail.
    addTrailingNoneFields = false,
  )

  /** Enrich versioned transaction with type info and labels. Leave out trailing none fields.
    */
  def enrichVersionedTransaction(versionedTransaction: VersionedTransaction)(implicit
      ec: ExecutionContext,
      traceContext: TraceContext,
  ): FutureUnlessShutdown[VersionedTransaction] =
    consumeEnricherResult(enricher.enrichVersionedTransaction(versionedTransaction))

  /** Enrich FCI with type info and labels. Leave out trailing none fields.
    */

  private def rejectIfRequiredKeyPackageUnavailable(
      contract: FatContractInstance,
      enrichKeyWithCreatingPackage: Boolean,
  )(implicit
      ec: ExecutionContext,
      traceContext: TraceContext,
  ): EitherT[FutureUnlessShutdown, EnrichmentError, Unit] =
    EitherT(contract.contractKeyWithMaintainers match {
      case Some(key) if enrichKeyWithCreatingPackage =>
        packageResolver
          .resolve(key.globalKey.templateId.packageId, PackageResolver.ignoreMissingPackage)
          .map(
            _.toRight(MissingLegacyKeyPackageError(key.globalKey.templateId.packageId)).map(_ => ())
          )
      case _ =>
        FutureUnlessShutdown.pure(Right(()))
    })

  def enrichContract(
      contract: FatContractInstance,
      targetPackageIds: Set[LfPackageId],
      enrichKeyWithCreatingPackage: Boolean,
  )(implicit
      ec: ExecutionContext,
      traceContext: TraceContext,
  ): EitherT[FutureUnlessShutdown, EnrichmentError, FatContractInstance] =
    for {
      _ <- rejectIfRequiredKeyPackageUnavailable(contract, enrichKeyWithCreatingPackage)

      packageIds <- EitherT.fromEither[FutureUnlessShutdown](
        NonEmptySet
          .fromSet(SortedSet.from(targetPackageIds))
          .toRight(GeneralEnrichmentError("No target package ids provided"))
      )
      enriched <- EitherT(
        consumeEnricherResult(
          enricher.enrichContractWithPackages(contract, packageIds, enrichKeyWithCreatingPackage)
        ).map(_.leftMap[EnrichmentError](GeneralEnrichmentError.apply))
      )
    } yield enriched

  private[this] def consumeEnricherResult[V](
      result: Result[V]
  )(implicit
      ec: ExecutionContext,
      traceContext: TraceContext,
  ): FutureUnlessShutdown[V] = {
    def drive(step: Result.Step[V]): FutureUnlessShutdown[V] =
      step match {
        case Result.Step.Pure(r) => FutureUnlessShutdown.pure(r)
        case Result.Step.Error(e) => FutureUnlessShutdown.failed(new RuntimeException(e.message))
        case im: Result.Step.Impure[x, V] =>
          im.fx match {
            case Result.Need.Package(packageId) =>
              packageResolver
                .resolve(packageId, PackageResolver.ignoreMissingPackage)
                .flatMap(pkgO => drive(im.resume(pkgO)))
            case other =>
              FutureUnlessShutdown.failed(
                new RuntimeException(s"Unexpected LfEnricher need: $other")
              )
          }
      }

    drive(result.start)
  }
}

object InteractiveSubmissionEnricher {
  sealed trait EnrichmentError {
    def message: String
  }
  final case class GeneralEnrichmentError(message: String) extends EnrichmentError
  final case class MissingLegacyKeyPackageError(creatingPackageId: LfPackageId)
      extends EnrichmentError {
    val message = s"Could not find key creation package: $creatingPackageId"
  }
}
