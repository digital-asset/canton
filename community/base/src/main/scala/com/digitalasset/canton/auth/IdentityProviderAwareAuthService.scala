// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.auth

import com.auth0.jwt.JWT
import com.daml.jwt.{
  AuthServiceJWTCodec,
  AuthServiceJWTPayload,
  DecodedJwt,
  JwtFromBearerHeader,
  JwtVerifier,
  PartyJWTPayload,
  StandardJWTPayload,
  WithExecuteUnsafe,
  Error as JwtError,
}
import com.digitalasset.canton.logging.{LoggingContextWithTrace, NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.user.IdentityProviderId
import io.circe.parser

import scala.concurrent.{ExecutionContext, Future}

/** @param enableScopeOnlyJwt
  *   whether scope-only tokens (a scope but no audience) are accepted from an identity provider
  *   configured without an audience, see
  *   [[com.digitalasset.canton.config.DeprecatedFeaturesConfig.enableScopeOnlyJwt]]
  */
class IdentityProviderAwareAuthService(
    identityProviderConfigLoader: IdentityProviderConfigLoader,
    jwtVerifierLoader: JwtVerifierLoader,
    val loggerFactory: NamedLoggerFactory,
    enableScopeOnlyJwt: Boolean,
)(implicit
    executionContext: ExecutionContext
) extends AuthService
    with NamedLogging
    with WithExecuteUnsafe {

  def decodeToken(
      authToken: Option[String],
      serviceName: String,
  )(implicit traceContext: TraceContext): Future[AuthService.Result] =
    authToken match {
      case None => Future.successful(AuthService.Result(ClaimSet.Unauthenticated))
      case Some(header) =>
        parseJWTPayload(header).map(AuthService.Result(_)).recover { case error =>
          // While we failed to authorize the token using IDP, it could still be possible
          // to be valid by other means of authorizations, i.e. using default auth service
          AuthService.Result(
            ClaimSet.Unauthenticated,
            Some("Failed to authorize the token: " + error.getMessage),
          )
        }
    }

  private def parseJWTPayload(
      header: String
  )(implicit traceContext: TraceContext): Future[ClaimSet] =
    for {
      token <- toFuture(JwtFromBearerHeader(header))
      decodedJWT <- toFuture(
        executeUnsafe(JWT.decode(token), Symbol("IdentityProviderAwareAuthService.decode"))
      )
      claims <- extractClaims(
        token,
        Option(decodedJWT.getIssuer),
        Option(decodedJWT.getKeyId),
      )
    } yield claims

  def extractClaims(
      token: String,
      issuer: Option[String],
      keyId: Option[String],
  )(implicit traceContext: TraceContext): Future[ClaimSet] =
    issuer match {
      case None => Future.successful(ClaimSet.Unauthenticated)
      case Some(issuer) =>
        for {
          identityProviderConfig <- identityProviderConfigLoader
            .getIdentityProviderConfig(issuer)(LoggingContextWithTrace(loggerFactory))
          verifier <- jwtVerifierLoader.loadJwtVerifier(
            jwksUrl = identityProviderConfig.jwksUrl.toJwksUrl,
            keyId,
          )
          decodedJwt <- verifyToken(token, verifier)
          payload <- Future(
            parse(
              decodedJwt.payload,
              targetAudience = identityProviderConfig.audience.map(_.unwrap),
            )
          )
          // TODO (i#33090): remove together with the scope-only token format
          _ <- toFuture(AuthServiceJWT.rejectScopeOnlyJwtUnlessEnabled(payload, enableScopeOnlyJwt))
          _ <- checkAudience(payload, identityProviderConfig.audience.map(_.unwrap))
          jwtPayload <- parsePayload(payload)
        } yield toAuthenticatedUser(jwtPayload, identityProviderConfig.identityProviderId)
    }

  private def checkAudience(
      payload: AuthServiceJWTPayload,
      targetAudience: Option[String],
  ): Future[Unit] =
    (payload, targetAudience) match {
      case (payload: StandardJWTPayload, Some(audience)) if payload.audiences.contains(audience) =>
        Future.unit
      case (_, None) =>
        Future.unit
      case _ =>
        Future.failed(new Exception(s"JWT token has an audience which is not recognized"))
    }

  private def verifyToken(token: String, verifier: JwtVerifier): Future[DecodedJwt[String]] =
    toFuture(verifier.verify(com.daml.jwt.Jwt(token)))

  private def toFuture[T](e: Either[JwtError, T]): Future[T] =
    e.fold(err => Future.failed(new Exception(err.message)), Future.successful)

  private def parsePayload(
      jwtPayload: AuthServiceJWTPayload
  ): Future[StandardJWTPayload] =
    jwtPayload match {
      case payload: StandardJWTPayload =>
        Future.successful(payload)
      case _: PartyJWTPayload =>
        Future.failed(new Exception("unexpected Party JWT"))
    }

  private def parse(jwtPayload: String, targetAudience: Option[String]): AuthServiceJWTPayload =
    if (targetAudience.isDefined)
      parseAudienceBasedPayload(jwtPayload)
    else
      parseAuthServicePayload(jwtPayload)

  private def parseAuthServicePayload(jwtPayload: String): AuthServiceJWTPayload = {
    import AuthServiceJWTCodec.JsonImplicits.*
    parser
      .decode(jwtPayload)
      .fold(
        err => throw new RuntimeException("Failed to decode JWT JSON payload", err),
        identity,
      )
  }

  private[this] def parseAudienceBasedPayload(jwtPayload: String): AuthServiceJWTPayload = {
    import AuthServiceJWTCodec.AudienceBasedTokenJsonImplicits.*
    parser
      .decode(jwtPayload)
      .fold(
        err => throw new RuntimeException("Failed to decode JWT JSON payload", err),
        identity,
      )
  }

  private def toAuthenticatedUser(payload: StandardJWTPayload, id: IdentityProviderId.Id) =
    ClaimSet.AuthenticatedUser(
      identityProviderId = Some(id.value),
      participantId = payload.participantId,
      userId = payload.userId,
      expiration = payload.exp,
      restriction = payload.scope.fold(Seq.empty[Claim])(Claim.parseJwtScope(_)),
    )
}
