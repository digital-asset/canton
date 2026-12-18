// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.apiserver.services.admin

import cats.syntax.traverse.*
import com.daml.ledger.api.v2.admin.user_management_service as proto
import com.daml.ledger.api.v2.admin.user_management_service.{
  CreateUserResponse,
  GetUserResponse,
  UpdateUserIdentityProviderIdRequest,
  UpdateUserIdentityProviderIdResponse,
  UpdateUserRequest,
  UpdateUserResponse,
}
import com.daml.platform.v1.page_tokens.ListUsersPageTokenPayload
import com.digitalasset.base.error.ErrorResource
import com.digitalasset.canton.auth.AuthorizationChecksErrors
import com.digitalasset.canton.config.CantonRequireTypes.String255
import com.digitalasset.canton.ledger.api.SubmissionIdGenerator
import com.digitalasset.canton.ledger.api.auth.UserRightsAuthorization
import com.digitalasset.canton.ledger.api.grpc.GrpcApiService
import com.digitalasset.canton.ledger.api.validation.UserManagementServiceRequestValidator.{
  validateCreateUserRequest,
  validateGrantUserRightsRequest,
  validateRevokeUserRightsRequest,
  validateUpdateUserRequest,
}
import com.digitalasset.canton.ledger.api.validation.{
  FieldValidator,
  LedgerApiSizeLimitsConfig,
  ValueValidator,
}
import com.digitalasset.canton.ledger.error.groups.{
  RequestValidationErrors,
  UserManagementServiceErrors,
}
import com.digitalasset.canton.logging.LoggingContextUtil.createLoggingContext
import com.digitalasset.canton.logging.LoggingContextWithTrace.withEnrichedLoggingContext
import com.digitalasset.canton.logging.{
  ErrorLoggingContext,
  LoggingContextWithTrace,
  NamedLoggerFactory,
  NamedLogging,
}
import com.digitalasset.canton.platform.apiserver.update
import com.digitalasset.canton.platform.apiserver.update.UserUpdateMapper
import com.digitalasset.canton.tracing.TraceContextGrpc
import com.digitalasset.canton.user.store.UserManagementStore
import com.digitalasset.canton.user.{
  IdentityProviderId,
  ObjectMeta,
  User,
  UserRight,
  UserRightForParty,
  UserUpdate,
}
import com.digitalasset.daml.lf.data.Ref
import io.grpc.{ServerServiceDefinition, StatusRuntimeException}

import java.nio.charset.StandardCharsets
import java.util.Base64
import scala.concurrent.{ExecutionContext, Future}
import scala.util.Try

private[apiserver] final class ApiUserManagementService(
    userManagementStore: UserManagementStore,
    identityProviderExists: IdentityProviderExists,
    partyRecordExist: PartyRecordsExist,
    maxUsersPageSize: Int,
    submissionIdGenerator: SubmissionIdGenerator,
    val loggerFactory: NamedLoggerFactory,
)(implicit
    executionContext: ExecutionContext,
    sizeLimitsConfig: LedgerApiSizeLimitsConfig,
) extends proto.UserManagementServiceGrpc.UserManagementService
    with GrpcApiService
    with NamedLogging
    with AuthenticatedUserContextResolver {

  import ApiUserManagementService.*
  import AuthenticatedUserContextResolver.*
  import FieldValidator.*
  import ValueValidator.*

  override def close(): Unit = ()

  override def bindService(): ServerServiceDefinition =
    proto.UserManagementServiceGrpc.bindService(this, executionContext)

  override def createUser(request: proto.CreateUserRequest): Future[CreateUserResponse] =
    withSubmissionId(loggerFactory) { implicit loggingContext =>
      implicit val errorLoggingContext = ErrorLoggingContext(logger, loggingContext)
      // Retrieving the authenticated user context from the thread-local context
      val authorizedUserContextF: Future[AuthenticatedUserContext] =
        resolveAuthenticatedUserContext
      withValidation {
        for {
          _ <- validateCreateUserRequest(request)
          pUser <- requirePresence(request.user, "user")
          pUserId <- requireUserId(pUser.id, "id")
          pMetadata = pUser.metadata.getOrElse(
            com.daml.ledger.api.v2.admin.object_meta.ObjectMeta(
              resourceVersion = "",
              annotations = Map.empty,
            )
          )
          _ <- requireEmptyString(
            pMetadata.resourceVersion,
            "user.metadata.resource_version",
          )
          pAnnotations <- verifyMetadataAnnotations(
            pMetadata.annotations,
            allowEmptyValues = false,
            "user.metadata.annotations",
          )
          pOptPrimaryParty <- optionalString(pUser.primaryParty)(requireParty)
          pRights <- fromProtoRights(request.rights)
          identityProviderId <- optionalIdentityProviderId(
            pUser.identityProviderId,
            "identity_provider_id",
          )
        } yield (
          User(
            id = pUserId,
            primaryParty = pOptPrimaryParty,
            isDeactivated = pUser.isDeactivated,
            metadata = ObjectMeta(
              resourceVersionO = None,
              annotations = pAnnotations,
            ),
            identityProviderId = identityProviderId,
            primaryPartyAuthentication = pUser.primaryPartyAuthentication,
          ),
          pRights,
        )
      } { case (user, pRights) =>
        for {
          _ <- identityProviderExistsOrError(user.identityProviderId)
          authorizedUserContext <- authorizedUserContextF
          _ <- verifyPartiesExistInIdp(
            pRights,
            user.identityProviderId,
            authorizedUserContext.isParticipantAdmin,
          )
          result <- userManagementStore
            .createUser(
              user = user,
              rights = pRights,
            )
          createdUser <- Utils.handleResult("creating user")(result)
        } yield CreateUserResponse(Some(toProtoUser(createdUser)))
      }
    }
  override def updateUser(request: UpdateUserRequest): Future[UpdateUserResponse] =
    withSubmissionId(loggerFactory) { implicit loggingContext =>
      implicit val errorLoggingContext = ErrorLoggingContext(logger, loggingContext)
      val authorizedUserContextF: Future[AuthenticatedUserContext] =
        resolveAuthenticatedUserContext
      withValidation(validateUpdateUserRequest(request)) { case (user, fieldMask) =>
        for {
          userUpdate <- handleUpdatePathResult(user.id, UserUpdateMapper.toUpdate(user, fieldMask))
          _ <- identityProviderExistsOrError(user.identityProviderId)
          authorizedUserContext <- authorizedUserContextF
          _ <- verifyPartiesExistInIdp(
            Set(),
            user.identityProviderId,
            authorizedUserContext.isParticipantAdmin,
          )
          _ <- verifyAdminRequired(userUpdate, authorizedUserContext)
          _ <-
            if (
              authorizedUserContext.userId
                .contains(userUpdate.id) && userUpdate.isDeactivatedUpdateO.contains(true)
            ) {
              Future.failed(
                RequestValidationErrors.InvalidArgument
                  .Reject(
                    "Requesting user cannot self-deactivate"
                  )
                  .asGrpcError
              )
            } else {
              Future.unit
            }
          resp <- userManagementStore
            .updateUser(userUpdate = userUpdate)
            .flatMap(Utils.handleResult("updating user"))
            .map { u =>
              UpdateUserResponse(user = Some(toProtoUser(u)))
            }
        } yield resp
      }
    }

  override def getUser(request: proto.GetUserRequest): Future[GetUserResponse] = {
    implicit val loggingContextWithTrace =
      LoggingContextWithTrace(loggerFactory)(TraceContextGrpc.fromGrpcContext)
    implicit val errorLoggingContext = ErrorLoggingContext(logger, loggingContextWithTrace)
    withValidation {
      for {
        userId <- requireUserId(request.userId, "user_id")
        identityProviderId <- optionalIdentityProviderId(
          request.identityProviderId,
          "identity_provider_id",
        )
      } yield (userId, identityProviderId)
    } { case (userId, identityProviderId) =>
      userManagementStore
        .getUser(userId, identityProviderId)
        .flatMap(Utils.handleResult("getting user"))
        .map(u => GetUserResponse(Some(toProtoUser(u))))
    }
  }

  override def deleteUser(request: proto.DeleteUserRequest): Future[proto.DeleteUserResponse] =
    withSubmissionId(loggerFactory) { implicit loggingContext =>
      implicit val errorLoggingContext = ErrorLoggingContext(logger, loggingContext)
      val authorizedUserContextF: Future[AuthenticatedUserContext] =
        resolveAuthenticatedUserContext
      withValidation {
        for {
          userId <- requireUserId(request.userId, "user_id")
          identityProviderId <- optionalIdentityProviderId(
            request.identityProviderId,
            "identity_provider_id",
          )
        } yield (userId, identityProviderId)
      } { case (userId, identityProviderId) =>
        for {
          authorizedUserContext <- authorizedUserContextF
          _ <-
            if (authorizedUserContext.userId.contains(userId)) {
              Future.failed(
                RequestValidationErrors.InvalidArgument
                  .Reject(
                    "Requesting user cannot delete itself"
                  )
                  .asGrpcError
              )
            } else {
              Future.unit
            }
          resp <- userManagementStore
            .deleteUser(userId, identityProviderId)
            .flatMap(Utils.handleResult("deleting user"))
            .map(_ => proto.DeleteUserResponse())
        } yield resp
      }
    }

  override def listUsers(request: proto.ListUsersRequest): Future[proto.ListUsersResponse] = {
    implicit val loggingContextWithTrace =
      LoggingContextWithTrace(loggerFactory)(TraceContextGrpc.fromGrpcContext)
    implicit val errorLoggingContext = ErrorLoggingContext(logger, loggingContextWithTrace)
    withValidation(
      for {
        fromExcl <- decodeUserIdFromPageToken(request.pageToken)
        rawPageSize <- Either.cond(
          request.pageSize >= 0,
          request.pageSize,
          RequestValidationErrors.InvalidArgument
            .Reject("Max page size must be non-negative")
            .asGrpcError,
        )
        identityProviderId <- optionalIdentityProviderId(
          request.identityProviderId,
          "identity_provider_id",
        )
        pageSize =
          if (rawPageSize == 0) maxUsersPageSize
          else Math.min(request.pageSize, maxUsersPageSize)
      } yield {
        (fromExcl, pageSize, identityProviderId)
      }
    ) { case (fromExcl, pageSize, identityProviderId) =>
      userManagementStore
        .listUsers(fromExcl, pageSize, identityProviderId)
        .flatMap(Utils.handleResult("listing users"))
        .map { page =>
          val protoUsers = page.users.map(toProtoUser)
          proto.ListUsersResponse(
            protoUsers,
            encodeNextPageToken(if (page.users.sizeIs < pageSize) None else page.lastUserIdOption),
          )
        }
    }
  }

  override def grantUserRights(
      request: proto.GrantUserRightsRequest
  ): Future[proto.GrantUserRightsResponse] = withSubmissionId(loggerFactory) {
    implicit loggingContext =>
      implicit val errorLoggingContext: ErrorLoggingContext =
        ErrorLoggingContext(logger, loggingContext)
      // Retrieving the authenticated user context from the thread-local context
      val authorizedUserContextF: Future[AuthenticatedUserContext] =
        resolveAuthenticatedUserContext
      withValidation(
        for {
          _ <- validateGrantUserRightsRequest(request)
          userId <- requireUserId(request.userId, "user_id")
          rights <- fromProtoRights(request.rights)
          identityProviderId <- optionalIdentityProviderId(
            request.identityProviderId,
            "identity_provider_id",
          )
        } yield (userId, rights, identityProviderId)
      ) { case (userId, rights, identityProviderId) =>
        for {
          authorizedUserContext <- authorizedUserContextF
          _ <- verifyPartiesExistInIdp(
            rights,
            identityProviderId,
            authorizedUserContext.isParticipantAdmin,
          )
          result <- userManagementStore
            .grantRights(
              id = userId,
              rights = rights,
              identityProviderId = identityProviderId,
            )
          handledResult <- Utils.handleResult("grant user rights")(result)
        } yield proto.GrantUserRightsResponse(handledResult.view.map(toProtoRight).toList)
      }
  }

  override def revokeUserRights(
      request: proto.RevokeUserRightsRequest
  ): Future[proto.RevokeUserRightsResponse] = withSubmissionId(loggerFactory) {
    implicit loggingContext =>
      implicit val errorLoggingContext = ErrorLoggingContext(logger, loggingContext)
      // Retrieving the authenticated user context from the thread-local context
      val authorizedUserContextF: Future[AuthenticatedUserContext] =
        resolveAuthenticatedUserContext
      withValidation(
        for {
          _ <- validateRevokeUserRightsRequest(request)
          userId <- FieldValidator.requireUserId(request.userId, "user_id")
          rights <- fromProtoRights(request.rights)
          identityProviderId <- optionalIdentityProviderId(
            request.identityProviderId,
            "identity_provider_id",
          )
        } yield (userId, rights, identityProviderId)
      ) { case (userId, rights, identityProviderId) =>
        for {
          authorizedUserContext <- authorizedUserContextF
          _ <- verifyNotRemovingOwnAdminRights(
            authorizedUserId = authorizedUserContext.userId.getOrElse(""),
            userId = userId,
            rights = rights,
          )
          _ <- verifyPartiesExistInIdp(
            rights,
            identityProviderId,
            authorizedUserContext.isParticipantAdmin,
          )
          result <- userManagementStore
            .revokeRights(
              id = userId,
              rights = rights,
              identityProviderId = identityProviderId,
            )
          handledResult <- Utils.handleResult("revoke user rights")(result)
        } yield proto.RevokeUserRightsResponse(handledResult.view.map(toProtoRight).toList)
      }
  }

  override def listUserRights(
      request: proto.ListUserRightsRequest
  ): Future[proto.ListUserRightsResponse] = {
    implicit val loggingContextWithTrace =
      LoggingContextWithTrace(loggerFactory)(TraceContextGrpc.fromGrpcContext)
    implicit val errorLoggingContext = ErrorLoggingContext(logger, loggingContextWithTrace)
    withValidation {
      for {
        userId <- requireUserId(request.userId, "user_id")
        identityProviderId <- optionalIdentityProviderId(
          request.identityProviderId,
          "identity_provider_id",
        )
      } yield (userId, identityProviderId)
    } { case (userId, identityProviderId) =>
      userManagementStore
        .listUserRights(userId, identityProviderId)
        .flatMap(Utils.handleResult("list user rights"))
        .map(_.view.map(toProtoRight).toList)
        .map(proto.ListUserRightsResponse(_))
    }
  }
  override def updateUserIdentityProviderId(
      request: UpdateUserIdentityProviderIdRequest
  ): Future[UpdateUserIdentityProviderIdResponse] = {
    implicit val loggingContextWithTrace =
      LoggingContextWithTrace(loggerFactory)(TraceContextGrpc.fromGrpcContext)
    implicit val errorLoggingContext = ErrorLoggingContext(logger, loggingContextWithTrace)
    withValidation {
      for {
        userId <- requireUserId(request.userId, "user_id")
        sourceIdentityProviderId <- optionalIdentityProviderId(
          request.sourceIdentityProviderId,
          "source_identity_provider_id",
        )
        targetIdentityProviderId <- optionalIdentityProviderId(
          request.targetIdentityProviderId,
          "target_identity_provider_id",
        )
      } yield (userId, sourceIdentityProviderId, targetIdentityProviderId)
    } { case (userId, sourceIdentityProviderId, targetIdentityProviderId) =>
      for {
        _ <- identityProviderExistsOrError(sourceIdentityProviderId)
        _ <- identityProviderExistsOrError(targetIdentityProviderId)
        result <- userManagementStore
          .updateUserIdp(
            sourceIdp = sourceIdentityProviderId,
            targetIdp = targetIdentityProviderId,
            id = userId,
          )
          .flatMap(Utils.handleResult("update user identity provider"))
          .map(_ => proto.UpdateUserIdentityProviderIdResponse())
      } yield result
    }
  }

  private def handleUpdatePathResult[T](userId: Ref.UserId, result: update.Result[T])(implicit
      errorLogger: ErrorLoggingContext
  ): Future[T] =
    result match {
      case Left(e: update.UpdatePathError) =>
        Future.failed(
          UserManagementServiceErrors.InvalidUpdateUserRequest
            .Reject(userId = userId, e.getReason)
            .asGrpcError
        )
      case scala.util.Right(t) =>
        Future.successful(t)
    }

  private def verifyPartiesExistInIdp(
      rights: Set[UserRight],
      identityProviderId: IdentityProviderId,
      isParticipantAdmin: Boolean,
  )(implicit
      loggingContext: LoggingContextWithTrace,
      errorLogger: ErrorLoggingContext,
  ): Future[Unit] = {
    val parties = userParties(rights)
    val partiesKnownF =
      if (isParticipantAdmin)
        Future.successful(parties)
      else
        partyRecordExist
          .filterPartiesExistingInPartyRecordStore(identityProviderId, parties)

    partiesKnownF
      .flatMap { partiesKnown =>
        val unknownParties = parties -- partiesKnown
        if (unknownParties.isEmpty)
          Future.unit
        else
          partiesNotExistsError(unknownParties, identityProviderId)
      }
  }

  private def verifyAdminRequired(
      userUpdate: UserUpdate,
      authorizedUserContext: AuthenticatedUserContext,
  )(implicit
      loggingContext: LoggingContextWithTrace,
      errorLogger: ErrorLoggingContext,
  ): Future[Unit] = {
    // The primary party lets its key holder authenticate as the user (Party JWT), so only a
    // participant admin may change it on users with privileged rights.
    val touchesAuthentication =
      userUpdate.primaryPartyUpdateO.isDefined ||
        userUpdate.primaryPartyAuthenticationUpdateO.isDefined
    if (!touchesAuthentication || authorizedUserContext.isParticipantAdmin) Future.unit
    else
      userManagementStore
        .getUserInfo(userUpdate.id, userUpdate.identityProviderId)
        .flatMap(Utils.handleResult("checking target user rights"))
        .flatMap { targetInfo =>
          if (
            targetInfo.rights
              .exists(right => UserRightsAuthorization.needsParticipantAdmin(toProtoRight(right)))
          )
            Future.failed(
              AuthorizationChecksErrors.PermissionDenied
                .Reject(
                  s"Only a participant admin may change the primary party or primary party authentication of user ${userUpdate.id}, as it holds privileged rights"
                )
                .asGrpcError
            )
          else Future.unit
        }
  }

  private def verifyNotRemovingOwnAdminRights(
      authorizedUserId: String,
      userId: String,
      rights: Set[UserRight],
  )(implicit errorLogger: ErrorLoggingContext): Future[Unit] =
    if (
      authorizedUserId == userId && rights.collect { case UserRight.ParticipantAdmin =>
        true
      }.nonEmpty
    )
      Future.failed(
        RequestValidationErrors.InvalidArgument
          .Reject(
            "Requesting user cannot remove own admin rights"
          )
          .asGrpcError
      )
    else
      Future.successful(())

  private def partiesNotExistsError(
      unknownParties: Set[Ref.Party],
      identityProviderId: IdentityProviderId,
  )(implicit errorLogger: ErrorLoggingContext) = {
    val message =
      s"Provided parties have not been found in " +
        s"identity_provider_id=`${identityProviderId.toRequestString}`: [${unknownParties.mkString(",")}]."
    Future.failed(
      RequestValidationErrors.UnknownResource
        .Reject(ErrorResource.Parties, unknownParties.toSeq, message)
        .asGrpcError
    )
  }

  private def identityProviderExistsOrError(
      id: IdentityProviderId
  )(implicit
      loggingContext: LoggingContextWithTrace,
      errorLogger: ErrorLoggingContext,
  ): Future[Unit] =
    identityProviderExists(id)
      .flatMap { idpExists =>
        if (idpExists)
          Future.unit
        else
          Future.failed(
            RequestValidationErrors.InvalidArgument
              .Reject(s"Provided identity_provider_id $id has not been found.")
              .asGrpcError
          )
      }

  private def userParties(rights: Set[UserRight]): Set[Ref.Party] =
    rights.collect { case u: UserRightForParty => u.party }

  private def withValidation[A, B](validatedResult: Either[StatusRuntimeException, A])(
      f: A => Future[B]
  ): Future[B] =
    validatedResult.fold(Future.failed, Future.successful).flatMap(f)

  private def fromProtoRight(
      right: proto.Right
  )(implicit errorLogger: ErrorLoggingContext): Either[StatusRuntimeException, UserRight] =
    right match {
      case proto.Right(_: proto.Right.Kind.ParticipantAdmin) =>
        Right(UserRight.ParticipantAdmin)

      case proto.Right(_: proto.Right.Kind.IdentityProviderAdmin) =>
        Right(UserRight.IdentityProviderAdmin)

      case proto.Right(proto.Right.Kind.CanActAs(r)) =>
        requireParty(r.party).map(UserRight.CanActAs(_))

      case proto.Right(proto.Right.Kind.CanReadAs(r)) =>
        requireParty(r.party).map(UserRight.CanReadAs(_))

      case proto.Right(_: proto.Right.Kind.CanReadAsAnyParty) =>
        Right(UserRight.CanReadAsAnyParty)

      case proto.Right(proto.Right.Kind.CanExecuteAs(r)) =>
        requireParty(r.party).map(UserRight.CanExecuteAs(_))

      case proto.Right(_: proto.Right.Kind.CanExecuteAsAnyParty) =>
        Right(UserRight.CanExecuteAsAnyParty)

      case proto.Right(_: proto.Right.Kind.CanActAsAnyParty) =>
        Right(UserRight.CanActAsAnyParty)

      case proto.Right(proto.Right.Kind.CanDebitTrafficFrom(r)) =>
        requireAccountId(r.accountId, "account_id").map(UserRight.CanDebitTrafficFrom(_))

      case proto.Right(_: proto.Right.Kind.CanDebitTrafficFromAnyAccount) =>
        Right(UserRight.CanDebitTrafficFromAnyAccount)

      case proto.Right(proto.Right.Kind.Empty) =>
        Left(
          RequestValidationErrors.InvalidArgument
            .Reject(
              "unknown kind of right - check that the Ledger API version of the server is recent enough"
            )
            .asGrpcError
        )
    }

  private def fromProtoRights(
      rights: Seq[proto.Right]
  )(implicit
      errorLogger: ErrorLoggingContext
  ): Either[StatusRuntimeException, Set[UserRight]] =
    rights.toList.traverse(fromProtoRight).map(_.toSet)

  private def withSubmissionId[A](loggerFactory: NamedLoggerFactory)(
      f: LoggingContextWithTrace => A
  ): A = {
    val loggingContext = createLoggingContext(loggerFactory)(identity)
    withEnrichedLoggingContext(TraceContextGrpc.fromGrpcContext)(
      "submissionId" -> submissionIdGenerator.generate()
    )(f)(
      loggingContext
    )
  }

}

object ApiUserManagementService {

  private def toProtoUser(user: User): proto.User =
    proto.User(
      id = user.id,
      primaryParty = user.primaryParty.getOrElse(""),
      isDeactivated = user.isDeactivated,
      metadata = Some(Utils.toProtoObjectMeta(user.metadata)),
      identityProviderId = user.identityProviderId.toRequestString,
      primaryPartyAuthentication = user.primaryPartyAuthentication,
    )

  private[admin] val toProtoRight: UserRight => proto.Right = {
    case UserRight.ParticipantAdmin =>
      proto.Right(proto.Right.Kind.ParticipantAdmin(proto.Right.ParticipantAdmin()))
    case UserRight.IdentityProviderAdmin =>
      proto.Right(proto.Right.Kind.IdentityProviderAdmin(proto.Right.IdentityProviderAdmin()))
    case UserRight.CanActAs(party) =>
      proto.Right(proto.Right.Kind.CanActAs(proto.Right.CanActAs(party)))
    case UserRight.CanReadAs(party) =>
      proto.Right(proto.Right.Kind.CanReadAs(proto.Right.CanReadAs(party)))
    case UserRight.CanReadAsAnyParty =>
      proto.Right(proto.Right.Kind.CanReadAsAnyParty(proto.Right.CanReadAsAnyParty()))
    case UserRight.CanExecuteAs(party) =>
      proto.Right(proto.Right.Kind.CanExecuteAs(proto.Right.CanExecuteAs(party)))
    case UserRight.CanExecuteAsAnyParty =>
      proto.Right(proto.Right.Kind.CanExecuteAsAnyParty(proto.Right.CanExecuteAsAnyParty()))
    case UserRight.CanActAsAnyParty =>
      proto.Right(proto.Right.Kind.CanActAsAnyParty(proto.Right.CanActAsAnyParty()))
    case UserRight.CanDebitTrafficFrom(accountId) =>
      proto.Right(
        proto.Right.Kind.CanDebitTrafficFrom(proto.Right.CanDebitTrafficFrom(accountId.unwrap))
      )
    case UserRight.CanDebitTrafficFromAnyAccount =>
      proto.Right(
        proto.Right.Kind.CanDebitTrafficFromAnyAccount(proto.Right.CanDebitTrafficFromAnyAccount())
      )
  }

  def encodeNextPageToken(token: Option[Ref.UserId]): String =
    token
      .map { id =>
        val bytes = Base64.getUrlEncoder.encode(
          ListUsersPageTokenPayload(userIdLowerBoundExcl = id).toByteArray
        )
        new String(bytes, StandardCharsets.UTF_8)
      }
      .getOrElse("")

  def decodeUserIdFromPageToken(pageTokenUnvalidated: String)(implicit
      loggingContext: ErrorLoggingContext
  ): Either[StatusRuntimeException, Option[Ref.UserId]] =
    if (pageTokenUnvalidated.isEmpty) {
      Right(None)
    } else {
      for {
        pageToken <- String255.create(pageTokenUnvalidated).left.map(_ => invalidPageToken)
        bytes = pageToken.unwrap.getBytes(StandardCharsets.UTF_8)
        decodedBytes <- Try[Array[Byte]](Base64.getUrlDecoder.decode(bytes)).toEither.left
          .map(_ => invalidPageToken)
        tokenPayload <- Try[ListUsersPageTokenPayload] {
          ListUsersPageTokenPayload.parseFrom(decodedBytes)
        }.toEither.left
          .map(_ => invalidPageToken)
        userId <- Ref.UserId
          .fromString(tokenPayload.userIdLowerBoundExcl)
          .map(Some(_))
          .left
          .map(_ => invalidPageToken)
      } yield {
        userId
      }
    }

  private def invalidPageToken(implicit
      errorLogger: ErrorLoggingContext
  ): StatusRuntimeException =
    RequestValidationErrors.InvalidArgument
      .Reject("Invalid page token")
      .asGrpcError
}
