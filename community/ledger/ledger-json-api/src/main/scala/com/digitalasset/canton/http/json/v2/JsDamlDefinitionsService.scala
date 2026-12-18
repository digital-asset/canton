// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.http.json.v2

import cats.syntax.traverse.*
import com.digitalasset.canton.auth.AuthInterceptor
import com.digitalasset.canton.http.json.v2.Endpoints.{CallerContext, TracedInput}
import com.digitalasset.canton.http.json.v2.damldefinitionsservice.Schema.Codecs.*
import com.digitalasset.canton.http.json.v2.damldefinitionsservice.Schema.{
  AllTemplatesResponse,
  TemplateDefinition,
  TypeSig,
}
import com.digitalasset.canton.http.json.v2.damldefinitionsservice.{
  DamlDefinitionsBuilders,
  DamlDefinitionsView,
}
import com.digitalasset.canton.ledger.error.groups.RequestValidationErrors.InvalidArgument
import com.digitalasset.canton.logging.NamedLoggerFactory
import com.digitalasset.canton.logging.audit.ApiRequestLogger
import com.digitalasset.canton.tracing.TraceContext
import sttp.tapir.path

import scala.annotation.unused
import scala.concurrent.{ExecutionContext, Future}

class JsDamlDefinitionsService(
    damlDefinitionsView: DamlDefinitionsView,
    override protected val requestLogger: ApiRequestLogger,
    val loggerFactory: NamedLoggerFactory,
)(implicit val authInterceptor: AuthInterceptor, val executionContext: ExecutionContext)
    extends Endpoints {
  import JsDamlDefinitionsService.*
  private val packageSignatureSelectorPath = "package-signature"
  private val templateSelectorPath = "template-id"

  // TODO(#21695): Enrich endpoints with more dimensions on which we can query the definitions
  //               e.g. all templates by package-id; interface definitions; etc.
  @SuppressWarnings(Array("org.wartremover.warts.Product", "org.wartremover.warts.Serializable"))
  def endpoints() =
    List(
      json(
        packageDefinitions.get
          .in(path[String](packageSignatureSelectorPath))
          .description("Get the package signature"),
        getPackageSignature,
      ),
      json(
        templateDefinitions.get
          .description("Get all the templates pertaining to packages uploaded on the participant"),
        getAllTemplates,
      ),
      json(
        templateDefinitions.get
          .in(path[String](templateSelectorPath))
          .description("Get the template definition"),
        getTemplateDefinition,
      ),
    )

  // TODO(#21695): Propagate TraceContext
  private def getPackageSignature(callerContext: CallerContext)(
      req: TracedInput[String]
  ): Future[Either[JsSchema.JsCantonError, Option[TypeSig]]] =
    Future.successful(
      encodable(damlDefinitionsView.packageSignature(req.in))(callerContext.traceContext())
    )

  private def getAllTemplates(@unused _callerContext: CallerContext)(
      @unused req: TracedInput[Unit]
  ): Future[Either[JsSchema.JsCantonError, AllTemplatesResponse]] =
    Future.successful(Right(damlDefinitionsView.allTemplates()))

  private def getTemplateDefinition(callerContext: CallerContext)(
      req: TracedInput[String]
  ): Future[Either[JsSchema.JsCantonError, Option[TemplateDefinition]]] =
    Future.successful(
      encodable(damlDefinitionsView.templateDefinition(req.in))(callerContext.traceContext())
    )

  // Fails instead of letting the JSON encoding of a too deeply nested definition overflow the stack
  private def encodable[A <: Product](definition: Option[A])(implicit
      traceContext: TraceContext
  ): Either[JsSchema.JsCantonError, Option[A]] =
    definition
      .traverse(DamlDefinitionsBuilders.checkEncodable)
      .left
      .map(reason => JsSchema.JsCantonError.fromErrorCode(InvalidArgument.Reject(reason)))
}

object JsDamlDefinitionsService {
  import Endpoints.*
  private val definitions = v2Endpoint.in(sttp.tapir.stringToPath("definitions"))
  private val packageDefinitions = definitions.in(sttp.tapir.stringToPath("packages"))
  private val templateDefinitions = definitions.in(sttp.tapir.stringToPath("templates"))
}
