// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.ledgerapi.auth

import com.daml.ledger.api.v2.admin.user_management_service as uproto
import com.daml.test.evidence.scalatest.ScalaTestSupport.Implicits.*
import com.digitalasset.canton.auth.ClaimApiArea
import com.digitalasset.canton.concurrent.DirectExecutionContext.directExecutionContext
import com.digitalasset.canton.integration.TestConsoleEnvironment
import com.digitalasset.canton.integration.plugins.{UseBftSequencer, UseH2}
import com.digitalasset.canton.integration.tests.ledgerapi.SuppressionRules.{
  ApiUserManagementServiceSuppressionRule,
  AuthInterceptorSuppressionRule,
  AuthServiceJWTSuppressionRule,
}

import java.util.UUID
import scala.concurrent.Future

/** A participant admin token that has its scope restricted by omitting `idps:read` or `idps:write`
  * must not be able to modify users and parties in another IDP.
  */
final class IDPRestrictedAdminAuthIT
    extends ServiceCallAuthTests
    with IdentityProviderConfigAuth
    with UserManagementAuth {
  registerPlugin(new UseH2(loggerFactory))
  registerPlugin(new UseBftSequencer(loggerFactory))

  override def serviceCallName: String = "IDPRestrictedAdmin"

  override protected def serviceCall(context: ServiceCallContext)(implicit
      env: TestConsoleEnvironment
  ): Future[Any] = ???

  // Participant admin with users:write and parties:write only, no idps:*.
  private def restrictedAdmin: ServiceCallContext = {
    val scope = List(ClaimApiArea.usersWrite.area, ClaimApiArea.partiesWrite.area)
      .map(_.toJwtScope)
      .mkString(" ")
    ServiceCallContext(Some(toHeader(adminToken.copy(scope = Some(scope)))))
  }

  private lazy val otherIdp: String =
    createConfig(canBeAnAdmin)(directExecutionContext).futureValue.identityProviderId

  private val suppressionRule =
    ApiUserManagementServiceSuppressionRule || AuthInterceptorSuppressionRule || AuthServiceJWTSuppressionRule

  serviceCallName should {

    "deny CreateUser in another IDP without idps:write" taggedAs adminSecurityAsset
      .setAttack(
        attackPermissionDenied(threat = "Create a user in a foreign IDP with default-IDP claims")
      ) in { implicit env =>
      import env.*
      expectSuccess(
        createFreshUser(
          token = canBeAnAdmin.token,
          identityProviderId = otherIdp,
        )
      )
      loggerFactory.suppress(suppressionRule) {
        expectPermissionDenied(
          createFreshUser(
            token = restrictedAdmin.token,
            identityProviderId = otherIdp,
          )
        )
      }
    }

    "deny GrantUserRights(IdentityProviderAdmin) in another IDP without idps:write" taggedAs adminSecurityAsset
      .setAttack(
        attackPermissionDenied(threat = "Grant IDP admin in a foreign IDP with default-IDP claims")
      ) in { implicit env =>
      import env.*
      val userId = "user-" + UUID.randomUUID().toString
      expectSuccess(createFreshUser(userId, canBeAnAdmin.token, otherIdp, Seq.empty))
      loggerFactory.suppress(suppressionRule) {
        expectPermissionDenied(
          stub(restrictedAdmin.token).grantUserRights(
            uproto.GrantUserRightsRequest(
              userId = userId,
              rights = Seq(
                uproto.Right(
                  uproto.Right.Kind.IdentityProviderAdmin(uproto.Right.IdentityProviderAdmin())
                )
              ),
              identityProviderId = otherIdp,
            )
          )
        )
      }
    }

    "deny DeleteUser in another IDP without idps:write" taggedAs adminSecurityAsset
      .setAttack(
        attackPermissionDenied(threat = "Delete a user in a foreign IDP with default-IDP claims")
      ) in { implicit env =>
      import env.*
      val userId = "user-" + UUID.randomUUID().toString
      expectSuccess(createFreshUser(userId, canBeAnAdmin.token, otherIdp, Seq.empty))
      loggerFactory.suppress(suppressionRule) {
        expectPermissionDenied(
          stub(restrictedAdmin.token).deleteUser(
            uproto.DeleteUserRequest(userId = userId, identityProviderId = otherIdp)
          )
        )
      }
    }

    "deny AllocateParty in another IDP without idps:write" taggedAs adminSecurityAsset
      .setAttack(
        attackPermissionDenied(threat = "Allocate a party in a foreign IDP with default-IDP claims")
      ) in { implicit env =>
      import env.*
      loggerFactory.suppress(suppressionRule) {
        expectPermissionDenied(
          allocatePartyWithDetails(
            restrictedAdmin,
            party = "victim-party-" + UUID.randomUUID().toString,
            identityProviderIdOverride = Some(otherIdp),
          )
        )
      }
    }
  }
}
