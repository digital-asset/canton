// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.auth

import cats.syntax.either.*
import cats.syntax.eq.*
import cats.syntax.traverse.*
import com.daml.jwt.JwtTimestampLeeway
import com.digitalasset.canton.LfLedgerString
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.tracing.{TraceContext, TraceContextGrpc}
import com.digitalasset.canton.util.EqInstances.eqLfLedgerString
import io.grpc.StatusRuntimeException
import io.grpc.stub.{ServerCallStreamObserver, StreamObserver}
import scalapb.lenses.Lens

import java.time.Instant
import scala.annotation.tailrec
import scala.concurrent.Future
import scala.util.{Failure, Success, Try}

/** A simple helper that allows services to use authorization claims that have been stored by
  * [[AuthInterceptor]].
  */
final class Authorizer(
    now: () => Instant,
    participantId: String,
    ongoingAuthorizationFactory: OngoingAuthorizationFactory = NoOpOngoingAuthorizationFactory(),
    jwtTimestampLeeway: Option[JwtTimestampLeeway] = None,
    val loggerFactory: NamedLoggerFactory,
) extends NamedLogging {

  /** Validates all properties of claims that do not depend on the request, such as expiration time
    * or ledger ID.
    */
  private def valid(claims: ClaimSet.Claims): Either[AuthorizationError, Unit] =
    for {
      _ <- claims.notExpired(
        now(),
        jwtTimestampLeeway,
        None,
      ) // Don't use the grace period for the initial check
      _ <- claims.validForParticipant(participantId)
    } yield {
      ()
    }

  private def implyIdentityProviderIdFromClaims[Req](
      identityProviderIdL: Lens[Req, String],
      claims: ClaimSet.Claims,
      req: Req,
      requiredForCrossIDP: ClaimApiArea.Idps,
  ): Req =
    if (
      identityProviderIdL.get(req) === ""
      && !claims.canAccessApiArea(requiredForCrossIDP).isRight
    ) {
      val impliedIdpId = claims.identityProviderId.getOrElse(ClaimSet.DefaultIdentityProviderId)
      identityProviderIdL.set(impliedIdpId)(req)
    } else req

  private def sanitizeIdentityProviderId(
      identityProviderId: String
  ): Either[AuthorizationError, Option[LfLedgerString]] =
    (Some(identityProviderId).filter(_.nonEmpty) match {
      case Some(id) => LfLedgerString.fromString(id).map(Some(_))
      case None => Right(None)
    }).left.map { reason =>
      AuthorizationError.InvalidField("identity_provider_id", reason)
    }

  private def validateRequestIdentityProviderId(
      requestIdentityProviderId: Option[LfLedgerString],
      claims: ClaimSet.Claims,
      requiredForCrossIDP: ClaimApiArea.Idps,
  ): Either[AuthorizationError, Unit] = claims.identityProviderId match {
    case Some(_) if requestIdentityProviderId =!= claims.identityProviderId =>
      // Claim is valid only for the specific Identity Provider,
      // and identity_provider_id in the request matches the one provided in the claim.
      Left(
        AuthorizationError.InvalidIdentityProviderId(requestIdentityProviderId.getOrElse("<empty>"))
      )
    case None if requestIdentityProviderId.isDefined =>
      // Must have idps:* to reach accross IDPs.
      claims.canAccessApiArea(requiredForCrossIDP)
    case _ =>
      Either.unit
  }

  private def authenticatedUserId(
      claims: ClaimSet.Claims
  ): Either[AuthorizationError, Option[String]] =
    if (claims.resolvedFromUser)
      claims.userId match {
        case Some(userId) => Right(Some(userId))
        case None =>
          Left(
            AuthorizationError.InternalAuthorizationError(
              "User-id is not set in the authenticated claims",
              new RuntimeException(),
            )
          )
      }
    else
      Right(None)

  /** Compute the user-id for a request, defaulting to the one in the claims in case the request
    * does not specify an user-id.
    */
  private def defaultUserId(
      reqUserId: String,
      claims: ClaimSet.Claims,
  ): Either[AuthorizationError, String] =
    if (reqUserId.isEmpty)
      claims.userId match {
        case Some(userId) if userId.nonEmpty => Right(userId)
        case _ =>
          Left(
            AuthorizationError.MissingUserId(
              "Cannot default user_id field because claims do not specify an user-id. Is authentication turned on?"
            )
          )
      }
    else Right(reqUserId)

  private def authorizationErrorAsGrpc[T](
      errOrV: Either[AuthorizationError, T]
  )(implicit traceContext: TraceContext): Either[StatusRuntimeException, T] =
    errOrV.fold(
      {
        case AuthorizationError.InvalidField(fieldName, reason) =>
          Left(
            AuthorizationChecksErrors.InvalidToken
              .InvalidField(fieldName = fieldName, message = reason)
              .asGrpcError
          )

        case AuthorizationError.MissingUserId(reason) =>
          Left(
            AuthorizationChecksErrors.InvalidToken
              .MissingUserId(reason)
              .asGrpcError
          )

        case AuthorizationError.InternalAuthorizationError(reason, throwable) =>
          Left(
            AuthorizationChecksErrors.InternalAuthorizationError
              .Reject(reason, throwable)
              .asGrpcError
          )

        case err =>
          Left(
            AuthorizationChecksErrors.PermissionDenied.Reject(err.reason).asGrpcError
          )
      },
      Right(_),
    )

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def assertServerCall[A](observer: StreamObserver[A]): ServerCallStreamObserver[A] =
    observer match {
      case _: ServerCallStreamObserver[?] =>
        observer.asInstanceOf[ServerCallStreamObserver[A]]
      case _ =>
        throw new IllegalArgumentException(
          s"The wrapped stream MUST be a ${classOf[ServerCallStreamObserver[?]].getName}"
        )
    }

  /** Directly access the authenticated claims from the thread-local context.
    *
    * Prefer to use the more specialized methods of [[Authorizer]] instead of this method to avoid
    * skipping required authorization checks.
    */
  private def authenticatedClaimsFromContext(): Try[ClaimSet.Claims] = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext
    AuthInterceptor
      .extractClaimSetFromContext()
      .flatMap(claimSet => authenticatedClaims(claimSet).toTry)
  }

  private def authenticatedClaims(claimSet: ClaimSet)(implicit
      traceContext: TraceContext
  ): Either[StatusRuntimeException, ClaimSet.Claims] =
    claimSet match {
      case ClaimSet.Unauthenticated =>
        Left(
          AuthorizationChecksErrors.Unauthenticated
            .MissingJwtToken()
            .asGrpcError
        )
      case authenticatedUser: ClaimSet.AuthenticatedUser =>
        Left(
          AuthorizationChecksErrors.InternalAuthorizationError
            .Reject(
              s"Unexpected unresolved authenticated user claim",
              new RuntimeException(
                s"Unexpected unresolved authenticated user claim for user '${authenticatedUser.userId}"
              ),
            )
            .asGrpcError
        )
      case claims: ClaimSet.Claims => Right(claims)
    }

  private def defaultToAuthenticatedUser(
      claims: ClaimSet.Claims,
      userId: String,
  ): Either[AuthorizationError, Option[String]] =
    authenticatedUserId(claims).flatMap {
      case Some(authUserId) if userId.isEmpty || userId === authUserId =>
        // We include the case where the request userId is equal to the authenticated userId in the defaulting.
        Right(Some(authUserId))

      case None if userId.isEmpty =>
        // This case can be hit both when running without authentication and when using custom Daml tokens.
        Left(
          AuthorizationError.MissingUserId(
            "requests with an empty user-id are only supported if there is an authenticated user"
          )
        )

      // No authenticated user but a user-id present in the request OR
      // Authenticated user different from user-id in the request (likely an admin operation)
      case _ => Right(None)
    }

  private def authorizeRequiredClaim[Req](
      requiredClaim: RequiredClaim[Req],
      claims: ClaimSet.Claims,
      req: Req,
  ): Either[AuthorizationError, Req] =
    requiredClaim match {
      case RequiredClaim.ReadAs(party) => claims.canReadAs(party).map(_ => req)

      case RequiredClaim.ReadAsAnyParty() => claims.canReadAsAnyParty.map(_ => req)

      case RequiredClaim.ActAs(party) => claims.canActAs(party).map(_ => req)

      case RequiredClaim.ExecuteAs(party) => claims.canExecuteAs(party).map(_ => req)

      case RequiredClaim.ReadTrafficFrom(accountId, acceptExecuteRights) =>
        claims
          .canListTrafficAccounts(acceptExecuteRights)
          .recoverWith { _ =>
            claims
              .canAccessApiArea(ClaimApiArea.trafficSelf.area)
              .flatMap { _ =>
                claims.canDebitTrafficFrom(accountId, acceptExecuteRights)
              }
          }
          .map(_ => req)

      case RequiredClaim.DebitTrafficFrom(accountId, acceptExecuteRights) =>
        claims.canDebitTrafficFrom(accountId, acceptExecuteRights).map(_ => req)

      case RequiredClaim.ListTrafficAccounts(acceptExecuteRights) =>
        claims.canListTrafficAccounts(acceptExecuteRights).map(_ => req)

      case RequiredClaim.MatchIdentityProviderId(_, requiredForCrossIDP) =>
        val identityProviderIdL = requiredClaim.requestStringL
        val modifiedRequest =
          implyIdentityProviderIdFromClaims(identityProviderIdL, claims, req, requiredForCrossIDP)
        sanitizeIdentityProviderId(identityProviderIdL.get(modifiedRequest))
          .flatMap(validateRequestIdentityProviderId(_, claims, requiredForCrossIDP))
          .map(_ => modifiedRequest)

      case RequiredClaim.MatchUserId(_, skipUserIdValidationForAnyPartyReaders) =>
        val userIdL = requiredClaim.requestStringL
        defaultUserId(userIdL.get(req), claims).flatMap(defaultedUserId =>
          Option
            .when(
              skipUserIdValidationForAnyPartyReaders && claims.claims.contains(
                ClaimReadAsAnyParty
              )
            )(Either.unit)
            .getOrElse(claims.validForUser(defaultedUserId))
            .map(_ => userIdL.set(defaultedUserId)(req))
        )

      case RequiredClaim.MatchUserIdForUserRead(_) =>
        val userIdL = requiredClaim.requestStringL
        defaultToAuthenticatedUser(
          claims = claims,
          userId = userIdL.get(req),
        ).flatMap {
          case Some(userId) =>
            claims
              .canAccessApiArea(ClaimApiArea.usersSelf.area)
              .map(_ => userIdL.set(userId)(req))
          case None =>
            claims
              .canAccessApiArea(ClaimApiArea.usersRead.area)
              .map(_ => req)
        }

      case RequiredClaim.PartiesReadOrSelfAllocate() =>
        claims
          .canAccessApiArea(ClaimApiArea.partiesRead.area)
          .left
          .flatMap { _ =>
            claims.canAccessApiArea(ClaimApiArea.partiesAllocate.area)
          }
          .map(_ => req)

      case RequiredClaim.PartiesWriteOrSelfAllocate(_) =>
        claims
          .canAccessApiArea(ClaimApiArea.partiesWrite.area)
          .left
          .flatMap { err =>
            val userId = requiredClaim.requestStringL.get(req)
            authenticatedUserId(claims).flatMap {
              case Some(authUserId) if authUserId === userId =>
                claims.canAccessApiArea(ClaimApiArea.partiesAllocate.area)
              case _ =>
                Left(err)
            }
          }
          .map(_ => req)

      case RequiredClaim.MatchReadAsParties(partiesL) =>
        claims.canReadAsAnyParty match {
          case Right(_) => Right(partiesL.set(Set.empty[String])(req))
          case Left(_) =>
            // TODO(#36415) we can only do this if we have ``parties:self``
            val parties: Set[String] = claims.claims.view.collect {
              case ClaimActAsParty(p) => p
              case ClaimReadAsParty(p) => p
            }.toSet
            Either.cond(
              parties.nonEmpty,
              partiesL.set(parties)(req),
              AuthorizationError.NoReadableParties,
            )
        }

      case RequiredClaim.Admin() => claims.isAdmin.map(_ => req)

      case RequiredClaim.PartiesReadOrSelfRead(parties) =>
        (claims.canAccessApiArea(ClaimApiArea.partiesRead.area) match {
          case Left(_) if parties.nonEmpty =>
            claims.canAccessApiArea(ClaimApiArea.partiesSelf.area).flatMap { _ =>
              parties.traverse(claims.canOperateAs) match {
                case Left(AuthorizationError.MissingOperationClaim(party)) =>
                  Left(AuthorizationError.MissingPartiesReadOrOperateAsPartyClaim(party))
                case x => x
              }
            }
          case x => x
        }).map(_ => req)

      case RequiredClaim.ApiArea(area) =>
        claims.canAccessApiArea(area).map(_ => req)
    }

  @tailrec
  private def authorizedIteration[Req](
      requiredClaims: List[RequiredClaim[Req]],
      claims: ClaimSet.Claims,
      req: Req,
  ): Either[AuthorizationError, Req] =
    requiredClaims match {
      case Nil => Right(req)
      case requiredClaim :: rest =>
        authorizeRequiredClaim(requiredClaim, claims, req) match {
          case Left(err) => Left(err)
          case Right(newReq) => authorizedIteration(rest, claims, newReq)
        }
    }

  private def authorized[Req](
      requiredClaims: List[RequiredClaim[Req]],
      claims: ClaimSet.Claims,
      req: Req,
  )(implicit traceContext: TraceContext): Either[StatusRuntimeException, Req] =
    authorizationErrorAsGrpc(
      valid(claims).flatMap(_ => authorizedIteration(requiredClaims, claims, req))
    )

  /** Runs the checks of [[rpc]] on claims obtained outside a gRPC call, such as by the JSON API. */
  def authorize[Req](claimSet: ClaimSet, requiredClaims: RequiredClaim[Req]*)(req: Req)(implicit
      traceContext: TraceContext
  ): Either[StatusRuntimeException, Req] =
    authenticatedClaims(claimSet).flatMap(claims => authorized(requiredClaims.toList, claims, req))

  def stream[Req, Res](
      call: (Req, StreamObserver[Res]) => Unit
  )(
      requiredClaims: RequiredClaim[Req]*
  )(req: Req, responseObserver: StreamObserver[Res]): Unit = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext
    val serverCallStreamObserver = assertServerCall(responseObserver)
    authenticatedClaimsFromContext() match {
      case Failure(ex) => responseObserver.onError(ex)
      case Success(claims) =>
        authorized(requiredClaims.toList, claims, req) match {
          case Right(modifiedRequest) =>
            call(
              modifiedRequest,
              if (claims.expiration.isDefined || claims.resolvedFromUser)
                ongoingAuthorizationFactory(serverCallStreamObserver, claims)
              else
                serverCallStreamObserver,
            )
          case Left(ex) =>
            responseObserver.onError(ex)
        }
    }
  }

  def rpc[Req, Res](
      call: Req => Future[Res]
  )(
      requiredClaims: RequiredClaim[Req]*
  )(req: Req): Future[Res] =
    withAuthorizedClaims(requiredClaims, req)((_, modifiedReq) => call(modifiedReq))

  private def withAuthorizedClaims[Req, Res](
      requiredClaims: Seq[RequiredClaim[Req]],
      req: Req,
  )(f: (ClaimSet.Claims, Req) => Future[Res]): Future[Res] = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext
    authenticatedClaimsFromContext() match {
      case Failure(ex) => Future.failed(ex)
      case Success(claims) =>
        authorized(requiredClaims.toList, claims, req) match {
          case Right(modifiedReq) => f(claims, modifiedReq)
          case Left(ex) => Future.failed(ex)
        }
    }
  }
}

sealed trait RequiredClaim[Req] extends Product with Serializable {
  def requestStringL: Lens[Req, String] = throw new UnsupportedOperationException()
}

object RequiredClaim {
  final case class ReadAs[Req](party: String) extends RequiredClaim[Req]
  final case class ReadAsAnyParty[Req]() extends RequiredClaim[Req]
  final case class ActAs[Req](party: String) extends RequiredClaim[Req]
  final case class ExecuteAs[Req](party: String) extends RequiredClaim[Req]
  final case class DebitTrafficFrom[Req](accountId: String, acceptExecuteRights: Boolean)
      extends RequiredClaim[Req]
  final case class ReadTrafficFrom[Req](accountId: String, acceptExecuteRights: Boolean)
      extends RequiredClaim[Req]
  final case class ListTrafficAccounts[Req](acceptExecuteRights: Boolean) extends RequiredClaim[Req]

  /** Requires that the caller's IDP matches the IDP set in the request. The IDP in the request may
    * be implicit (see `implyIdentityProviderIdFromClaims`).
    *
    * @param requiredForCrossIDP
    *   If the caller's IDP does not match, the specified claim will allow the caller to break IDP
    *   boundaries. These are permissions only assigned to a participant admin.
    */
  final case class MatchIdentityProviderId[Req](
      override val requestStringL: Lens[Req, String],
      requiredForCrossIDP: ClaimApiArea.Idps = ClaimApiArea.Idps(ClaimApiArea.ReadWrite.Read),
  ) extends RequiredClaim[Req]

  final case class MatchUserId[Req](
      override val requestStringL: Lens[Req, String],
      skipUserIdValidationForAnyPartyReaders: Boolean = false,
  ) extends RequiredClaim[Req]
  final case class MatchUserIdForUserRead[Req](override val requestStringL: Lens[Req, String])
      extends RequiredClaim[Req]
  final case class Admin[Req]() extends RequiredClaim[Req]

  /** Backfills parties for by-hash lookups. The auth layer always replaces the lens target: empty
    * when the caller holds `CanReadAsAnyParty`, or their act/read parties. Fails if neither.
    */
  final case class MatchReadAsParties[Req](partiesL: Lens[Req, Set[String]])
      extends RequiredClaim[Req]

  /** Can read parties from the ledger, or have parties:self and operate as the parties in the
    * request.
    */
  final case class PartiesReadOrSelfRead[Req](parties: Seq[String]) extends RequiredClaim[Req]

  /** Can write parties in the IDP, or a user allocating its own parties. */
  final case class PartiesWriteOrSelfAllocate[Req](override val requestStringL: Lens[Req, String])
      extends RequiredClaim[Req]

  /** Can read parties in the IDP, or a user generating an external topology for creating their own
    * parties.
    */
  final case class PartiesReadOrSelfAllocate[Req]() extends RequiredClaim[Req]

  /** Can access a specific api area. */
  final case class ApiArea[Req](area: ClaimApiArea.Area) extends RequiredClaim[Req]
}
