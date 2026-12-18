// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol.reassignment

import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveInt}
import com.digitalasset.canton.crypto.TestSignatures
import com.digitalasset.canton.crypto.provider.symbolic.SymbolicPureCrypto
import com.digitalasset.canton.data.{Quorum, ViewConfirmationParameters, ViewPosition}
import com.digitalasset.canton.protocol.ExampleContractFactory
import com.digitalasset.canton.sequencing.protocol.MediatorGroupRecipient
import com.digitalasset.canton.topology.MediatorGroup.MediatorGroupIndex
import com.digitalasset.canton.topology.{DefaultTestIdentities, SynchronizerId, UniqueIdentifier}
import com.digitalasset.canton.util.ReassignmentTag.{Source, Target}
import com.digitalasset.canton.{BaseTest, LfPartyId}
import org.scalatest.wordspec.AnyWordSpec

final class ReassignmentMediatorMessageTest extends AnyWordSpec with BaseTest {
  private val sourceSynchronizer = Source(DefaultTestIdentities.physicalSynchronizerId)
  private val targetSynchronizer = Target(
    SynchronizerId(UniqueIdentifier.tryFromProtoPrimitive("synchronizer::target")).toPhysical
  )
  private val mediator = MediatorGroupRecipient(MediatorGroupIndex.tryCreate(0))

  private val signatory: LfPartyId = DefaultTestIdentities.party1.toLf
  private val observer: LfPartyId = DefaultTestIdentities.party2.toLf

  private val submittingParticipant = DefaultTestIdentities.participant1
  private val adminParty: LfPartyId = submittingParticipant.adminParty.toLf

  private def confirmationParameters(
      signatories: Set[LfPartyId],
      observers: Set[LfPartyId],
  ): Map[ViewPosition, ViewConfirmationParameters] =
    ReassignmentDataHelpers(
      contract = ExampleContractFactory
        .build(signatories = signatories, stakeholders = signatories ++ observers),
      sourceSynchronizer = sourceSynchronizer,
      targetSynchronizer = targetSynchronizer,
      pureCrypto = new SymbolicPureCrypto,
    ).fullUnassignmentTree(signatory, submittingParticipant, mediator)()
      .mediatorMessage(TestSignatures.noSignature, Source(testedProtocolVersion))
      .informeesAndConfirmationParamsByViewPosition

  private def expectedParameters(
      informees: Set[LfPartyId],
      confirmers: Set[LfPartyId],
  ): Map[ViewPosition, ViewConfirmationParameters] =
    Map(
      ViewPosition.root -> ViewConfirmationParameters.tryCreate(
        informees,
        Seq(
          Quorum(
            confirmers.map(_ -> PositiveInt.one).toMap,
            NonNegativeInt.tryCreate(confirmers.size),
          )
        ),
      )
    )

  "ReassignmentMediatorMessage" should {
    "require the confirmation of the submitting admin party" when {
      "it is not a stakeholder" in {
        confirmationParameters(Set(signatory), Set(observer)) shouldBe expectedParameters(
          informees = Set(signatory, observer, adminParty),
          confirmers = Set(signatory, adminParty),
        )
      }

      "it is an observer" in {
        confirmationParameters(Set(signatory), Set(observer, adminParty)) shouldBe
          expectedParameters(
            informees = Set(signatory, observer, adminParty),
            confirmers = Set(signatory, adminParty),
          )
      }

      "it is a signatory" in {
        confirmationParameters(Set(signatory, adminParty), Set(observer)) shouldBe
          expectedParameters(
            informees = Set(signatory, observer, adminParty),
            confirmers = Set(signatory, adminParty),
          )
      }
    }
  }
}
