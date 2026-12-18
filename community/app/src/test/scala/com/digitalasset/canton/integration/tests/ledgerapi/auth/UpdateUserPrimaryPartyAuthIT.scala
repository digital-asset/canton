// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.ledgerapi.auth

import com.daml.ledger.api.v2.admin.user_management_service as proto
import com.daml.ledger.api.v2.admin.user_management_service.Right
import com.digitalasset.canton.integration.TestConsoleEnvironment
import com.digitalasset.canton.integration.plugins.{UseBftSequencer, UseH2}
import com.digitalasset.canton.integration.tests.ledgerapi.SuppressionRules.ApiUserManagementServiceSuppressionRule
import com.google.protobuf.field_mask.FieldMask

import java.util.UUID
import scala.concurrent.Future

/** An IDP admin may not change primary party authentication on a participant admin in the same IDP.
  */
final class UpdateUserPrimaryPartyAuthIT
    extends ServiceCallAuthTests
    with IdentityProviderConfigAuth
    with UserManagementAuth {
  registerPlugin(new UseH2(loggerFactory))
  registerPlugin(new UseBftSequencer(loggerFactory))

  override def serviceCallName: String = "UserManagementService#UpdateUser"

  override protected def serviceCall(context: ServiceCallContext)(implicit
      env: TestConsoleEnvironment
  ): Future[Any] = ???

  private val participantAdminRight =
    Right(Right.Kind.ParticipantAdmin(Right.ParticipantAdmin()))

  private def setPrimaryParty(
      context: ServiceCallContext,
      user: proto.User,
      party: String,
  ): Future[proto.UpdateUserResponse] =
    stub(context.token).updateUser(
      proto.UpdateUserRequest(
        user = Some(user.copy(primaryParty = party)),
        updateMask = Some(FieldMask(Seq("primary_party"))),
      )
    )

  private def setPrimaryPartyAuthentication(
      context: ServiceCallContext,
      user: proto.User,
  ): Future[proto.UpdateUserResponse] =
    stub(context.token).updateUser(
      proto.UpdateUserRequest(
        user = Some(user.copy(primaryPartyAuthentication = true)),
        updateMask = Some(FieldMask(Seq("primary_party_authentication"))),
      )
    )

  private def setBoth(
      context: ServiceCallContext,
      user: proto.User,
      party: String,
  ): Future[proto.UpdateUserResponse] =
    stub(context.token).updateUser(
      proto.UpdateUserRequest(
        user = Some(
          user.copy(primaryParty = party, primaryPartyAuthentication = true)
        ),
        updateMask = Some(FieldMask(Seq("primary_party", "primary_party_authentication"))),
      )
    )

  serviceCallName should {
    "not allow an IDP admin to change primary party authentication of a participant admin in the same IDP" in {
      implicit env =>
        import env.*
        loggerFactory.suppress(ApiUserManagementServiceSuppressionRule) {
          val (idpAdminContext, adminUser, party) = (
            for {
              idpConfig <- createConfig(canBeAnAdmin)
              idp = idpConfig.identityProviderId
              party <- allocateParty(
                canBeAnAdmin,
                "primary-party-" + UUID.randomUUID().toString,
                "",
                Some(idp),
              )
              (_, idpAdminContext) <- createUserByAdminRSA(
                userId = "idp-admin-" + UUID.randomUUID().toString,
                identityProviderId = idp,
                tokenIssuer = Some(idpConfig.issuer),
                rights = idpAdminRights,
                privateKey = key1.privateKey,
                keyId = key1.id,
              )
              adminUser <- createFreshUser(canBeAnAdmin.token, idp, Seq(participantAdminRight))
            } yield (idpAdminContext, adminUser, party)
          ).futureValue
          expectPermissionDenied(setPrimaryParty(idpAdminContext, adminUser.getUser, party))
          expectPermissionDenied(setPrimaryPartyAuthentication(idpAdminContext, adminUser.getUser))
          expectPermissionDenied(setBoth(idpAdminContext, adminUser.getUser, party))
        }
    }

    "allow an IDP admin to change primary party authentication of a regular user in the same IDP" in {
      implicit env =>
        import env.*
        expectSuccess {
          for {
            idpConfig <- createConfig(canBeAnAdmin)
            idp = idpConfig.identityProviderId
            party <- allocateParty(
              canBeAnAdmin,
              "primary-party-" + UUID.randomUUID().toString,
              "",
              Some(idp),
            )
            (_, idpAdminContext) <- createUserByAdminRSA(
              userId = "idp-admin-" + UUID.randomUUID().toString,
              identityProviderId = idp,
              tokenIssuer = Some(idpConfig.issuer),
              rights = idpAdminRights,
              privateKey = key1.privateKey,
              keyId = key1.id,
            )
            adminUser <- createFreshUser(canBeAnAdmin.token, idp, Seq.empty)
            _ <- setBoth(idpAdminContext, adminUser.getUser, party)
          } yield ()
        }
    }

    "allow a participant admin to change primary party authentication of a participant admin" in {
      implicit env =>
        import env.*
        expectSuccess {
          for {
            idpConfig <- createConfig(canBeAnAdmin)
            idp = idpConfig.identityProviderId
            party <- allocateParty(
              canBeAnAdmin,
              "primary-party-" + UUID.randomUUID().toString,
              "",
              Some(idp),
            )
            adminUser <- createFreshUser(canBeAnAdmin.token, idp, Seq(participantAdminRight))
            _ <- setBoth(canBeAnAdmin, adminUser.getUser, party)
          } yield ()
        }
    }
  }
}
