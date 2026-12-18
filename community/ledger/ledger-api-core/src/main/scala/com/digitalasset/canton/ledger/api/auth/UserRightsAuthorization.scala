// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.ledger.api.auth

import com.daml.ledger.api.v2.admin.user_management_service.Right

/** Authorization rules on user rights.
  *
  * Defined on the proto `Right` rather than on the domain `UserRight` because the auth layer
  * (`UserManagementServiceAuthorization`) runs on the raw gRPC request.
  */
object UserRightsAuthorization {

  /** Only a ParticipantAdmin is allowed to toggle the rights:
    *
    *   - ParticipantAdmin
    *   - CanReadAsAnyParty
    *   - CanExecuteAsAnyParty
    *   - CanActAsAnyParty
    *   - CanDebitTrafficFrom
    *   - CanDebitTrafficFromAnyAccount
    */
  def needsParticipantAdmin(rights: Seq[Right]): Boolean =
    rights.exists(needsParticipantAdmin)

  def needsParticipantAdmin(right: Right): Boolean =
    // Exhaustive match so we get an error here when we add new items to Kind.
    right.kind match {
      case Right.Kind.ParticipantAdmin(_) => true
      case Right.Kind.CanReadAsAnyParty(_) => true
      case Right.Kind.CanExecuteAsAnyParty(_) => true
      case Right.Kind.CanActAsAnyParty(_) => true
      case Right.Kind.CanDebitTrafficFrom(_) => true
      case Right.Kind.CanDebitTrafficFromAnyAccount(_) => true
      case Right.Kind.CanActAs(_) => false
      case Right.Kind.CanReadAs(_) => false
      case Right.Kind.CanExecuteAs(_) => false
      case Right.Kind.IdentityProviderAdmin(_) => false
      case Right.Kind.Empty => false
    }
}
