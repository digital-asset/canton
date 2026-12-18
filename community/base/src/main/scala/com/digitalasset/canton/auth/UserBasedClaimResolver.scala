// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.auth

import cats.syntax.eq.*
import com.digitalasset.canton.logging.{ErrorLoggingContext, LoggingContextWithTrace}
import com.digitalasset.canton.user.store.UserManagementStore
import com.digitalasset.canton.user.{IdentityProviderId, User, UserRight}
import com.digitalasset.daml.lf.data.Ref
import com.digitalasset.daml.lf.data.Ref.UserId

import scala.concurrent.{ExecutionContext, Future}

/** This interceptor uses the given [[com.digitalasset.canton.auth.AuthService]] to get
  * [[com.digitalasset.canton.auth.ClaimSet.Claims]] for the current request, and then stores them
  * in the current [[io.grpc.Context]].
  *
  * @param userManagementStoreO
  *   use None if user management is disabled
  */
class UserBasedClaimResolver(
    userManagementStoreO: Option[UserManagementStore],
    implicit val ec: ExecutionContext,
) extends ClaimResolver {

  override def apply(claimSet: ClaimSet)(implicit
      loggingContext: LoggingContextWithTrace,
      errorLoggingContext: ErrorLoggingContext,
  ): Future[ClaimSet] =
    resolveAuthenticatedUserRights(claimSet)

  import UserBasedClaimResolver.*

  private[this] def resolveAuthenticatedUserRights(
      claimSet: ClaimSet
  )(implicit
      loggingContext: LoggingContextWithTrace,
      errorLoggingContext: ErrorLoggingContext,
  ): Future[ClaimSet] =
    claimSet match {
      case ClaimSet.AuthenticatedUser(
            identityProviderId,
            userIdStr,
            participantId,
            expiration,
            restriction,
          ) =>
        val idpId = IdentityProviderId.fromOptionalLedgerString(identityProviderId)
        for {
          userManagementStore <- getUserManagementStore(userManagementStoreO)
          userId <- getUserId(userIdStr)
          user <- verifyUserIsActive(userManagementStore, userId, idpId)
          _ <- verifyUserIsWithinIdentityProvider(idpId, user)
          userRightsResult <- userManagementStore.listUserRights(userId, idpId)
          userClaims <- userRightsResult match {
            case Left(msg) =>
              Future.failed(
                AuthorizationChecksErrors.Unauthenticated
                  .UserBasedAuthenticationFailed(
                    s"Could not resolve rights for user '$userId' due to '$msg'"
                  )
                  .asGrpcError
              )
            case Right(userRights: Set[UserRight]) =>
              Future.successful(convertUserRightsToClaims(userRights, idpId))
          }
          restrictedUserClaims <- Claim
            .restrict(userClaims, restriction)
            .fold(
              err =>
                Future.failed(
                  AuthorizationChecksErrors.PermissionDenied.Reject(err.reason).asGrpcError
                ),
              Future.successful(_),
            )
        } yield {
          ClaimSet.Claims(
            claims = restrictedUserClaims,
            participantId = participantId,
            userId = Some(userId),
            expiration = expiration,
            resolvedFromUser = true,
            identityProviderId = identityProviderId,
            appliedRestriction = restriction,
          )
        }
      case _ => Future.successful(claimSet)
    }

  private def verifyUserIsWithinIdentityProvider(
      identityProviderId: IdentityProviderId,
      user: User,
  )(implicit errorLoggingContext: ErrorLoggingContext): Future[Unit] =
    if (user.identityProviderId =!= identityProviderId) {
      Future.failed(
        AuthorizationChecksErrors.PermissionDenied
          .Reject(
            s"User is assigned to another identity provider"
          )
          .asGrpcError
      )
    } else Future.unit

  private def verifyUserIsActive(
      userManagementStore: UserManagementStore,
      userId: UserId,
      identityProviderId: IdentityProviderId,
  )(implicit
      loggingContext: LoggingContextWithTrace,
      errorLoggingContext: ErrorLoggingContext,
  ): Future[User] =
    for {
      userResult <- userManagementStore.getUser(id = userId, identityProviderId)
      value <- userResult match {
        case Left(msg) =>
          Future.failed(
            AuthorizationChecksErrors.Unauthenticated
              .UserBasedAuthenticationFailed(
                s"Could not resolve is_deactivated status for user '$userId' and identity_provider_id '$identityProviderId' due to '$msg'"
              )
              .asGrpcError
          )
        case Right(user: User) =>
          if (user.isDeactivated) {
            Future.failed(
              AuthorizationChecksErrors.Unauthenticated
                .UserBasedAuthenticationFailed(
                  s"User $userId is deactivated"
                )
                .asGrpcError
            )
          } else {
            Future.successful(user)
          }
      }
    } yield value

  private[this] def getUserManagementStore(
      userManagementStoreO: Option[UserManagementStore]
  )(implicit errorLoggingContext: ErrorLoggingContext): Future[UserManagementStore] =
    userManagementStoreO match {
      case None =>
        Future.failed(
          AuthorizationChecksErrors.Unauthenticated
            .UserBasedAuthenticationIsDisabled()
            .asGrpcError
        )
      case Some(userManagementStore) =>
        Future.successful(userManagementStore)
    }

  private[this] def getUserId(
      userIdStr: String
  )(implicit errorLoggingContext: ErrorLoggingContext): Future[Ref.UserId] =
    Ref.UserId.fromString(userIdStr) match {
      case Left(err) =>
        Future.failed(
          AuthorizationChecksErrors.InvalidToken
            .MissingUserId(s"token $err")
            .asGrpcError
        )
      case Right(userId) =>
        Future.successful(userId)
    }
}

object UserBasedClaimResolver {

  def convertUserRightsToClaims(
      userRights: Set[UserRight],
      identityProviderId: IdentityProviderId,
  ): Seq[Claim] =
    userRights.view
      .filter {
        // There is no such thing as being an IDP admin for the default IDP:
        // the default IDP indicates a lack of an IDP, rather than behaving like a real one.
        case UserRight.IdentityProviderAdmin if identityProviderId === IdentityProviderId.Default =>
          false
        case _ => true
      }
      .flatMap(userRightToClaim)
      .toList
      .prependedAll(ClaimApiArea.user)

  private[this] def userRightToClaim(r: UserRight): Seq[Claim] = r match {
    case UserRight.CanActAs(p) => Seq(ClaimActAsParty(Ref.Party.assertFromString(p)))
    case UserRight.CanReadAs(p) => Seq(ClaimReadAsParty(Ref.Party.assertFromString(p)))
    case UserRight.CanExecuteAs(p) => Seq(ClaimExecuteAsParty(Ref.Party.assertFromString(p)))
    case UserRight.IdentityProviderAdmin => ClaimApiArea.idpAdmin
    case UserRight.ParticipantAdmin =>
      // TODO(#37552): It would be nice if we could get rid of the ClaimAdmin here,
      // but there are some legitimate use cases, most prominently the Admin API.
      // Consider removing it by a new claim which specifically applies to the,
      // and use more granular claims in other places.
      Seq[Claim](ClaimAdmin) ++ ClaimApiArea.admin
    case UserRight.CanReadAsAnyParty => Seq(ClaimReadAsAnyParty)
    case UserRight.CanExecuteAsAnyParty => Seq(ClaimExecuteAsAnyParty)
    case UserRight.CanActAsAnyParty => Seq(ClaimActAsAnyParty)
    case UserRight.CanDebitTrafficFrom(a) => Seq(ClaimDebitTrafficFromAccount(a))
    case UserRight.CanDebitTrafficFromAnyAccount => Seq(ClaimDebitTrafficFromAnyAccount)
  }
}
