// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.security

import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveInt}
import com.digitalasset.canton.damltests.java.maptest.SharedUsesMap
import com.digitalasset.canton.data.FullUnassignmentTree
import com.digitalasset.canton.integration.util.{AcsInspection, EntitySyntax, PartiesAllocator}
import com.digitalasset.canton.integration.{
  CommunityIntegrationTest,
  ConfigTransforms,
  EnvironmentDefinition,
  SharedEnvironment,
  TestConsoleEnvironment,
}
import com.digitalasset.canton.logging.SuppressionRule
import com.digitalasset.canton.participant.ledger.api.client.JavaDecodeUtil
import com.digitalasset.canton.participant.protocol.reassignment.ReassignmentDataHelpers
import com.digitalasset.canton.participant.protocol.submission.SeedGenerator
import com.digitalasset.canton.participant.sync.SyncServiceError.SyncServiceAlarm
import com.digitalasset.canton.protocol.{
  AuthenticatedContractIdVersionV11,
  CantonContractIdVersion,
  ContractInstance,
  ExampleContractFactory,
}
import com.digitalasset.canton.sequencing.protocol.MediatorGroupRecipient
import com.digitalasset.canton.topology.transaction.ParticipantPermission.Submission
import com.digitalasset.canton.util.MaliciousParticipantNode
import com.digitalasset.canton.util.ReassignmentTag.{Source, Target}
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.daml.lf.data.ImmArray
import com.digitalasset.daml.lf.value.Value.ValueRecord
import monocle.macros.syntax.lens.*
import org.slf4j.event.Level

import java.util.UUID
import scala.jdk.CollectionConverters.CollectionHasAsScala

/** Tests that reassignments of contracts with contract id version V11 are compared with the
  * contract store. For more background, see #32765.
  *
  * Topology:
  *   - Synchronizers: da (source) and acme (target)
  *   - owner (signatory) -> P1 (honest)
  *   - viewer (observer) -> P2 (malicious)
  */
class ContractIdV11ReassignmentIntegrationTest
    extends CommunityIntegrationTest
    with SharedEnvironment
    with AcsInspection
    with EntitySyntax {

  override def environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition.P2_S1M1_S1M1
      // Enable contract id V11 so that the problem can actually be observed.
      .updateTestingConfig(_.focus(_.useLegacyContractIdVersionV11).replace(true))
      .addConfigTransforms(ConfigTransforms.enableMultiSynchronizerTopologyFeatureFlag)
      .withSetup { implicit env =>
        import env.*

        participants.all.synchronizers.connect_local(sequencer1, alias = daName)
        participants.all.synchronizers.connect_local(sequencer2, alias = acmeName)
        participants.all.dars.upload(CantonTestsPath, synchronizerId = daId)
        participants.all.dars.upload(CantonTestsPath, synchronizerId = acmeId)

        PartiesAllocator(participants.all.toSet)(
          Seq("owner" -> participant1, "viewer" -> participant2),
          Map(
            "owner" -> Map(
              daId -> (PositiveInt.one, Set(participant1.id -> Submission)),
              acmeId -> (PositiveInt.one, Set(participant1.id -> Submission)),
            ),
            "viewer" -> Map(
              daId -> (PositiveInt.one, Set(participant2.id -> Submission)),
              acmeId -> (PositiveInt.one, Set(participant2.id -> Submission)),
            ),
          ),
        )
      }

  private def createContract()(implicit env: TestConsoleEnvironment): ContractInstance = {
    import env.*

    val owner = "owner".toPartyId(participant1)
    val viewer = "viewer".toPartyId(participant2)
    val created = JavaDecodeUtil
      .decodeAllCreated(SharedUsesMap.COMPANION)(
        participant1.ledger_api.javaapi.commands.submit(
          Seq(owner),
          // Note the first map is empty.
          new SharedUsesMap(
            owner.toProtoPrimitive,
            viewer.toProtoPrimitive,
            java.util.Map.of[java.lang.Long, java.lang.Long](),
            java.util.Map.of[java.lang.Long, java.lang.Long](0L, 42L),
          ).create().commands().asScala.toSeq,
          Some(daId),
        )
      )
      .loneElement
    val contract = participant1.testing
      .acs_search(daName, exactId = created.id.contractId, limit = PositiveInt.one)
      .loneElement

    CantonContractIdVersion
      .extractCantonContractIdVersion(contract.contractId)
      .value shouldBe AuthenticatedContractIdVersionV11
    contract
  }

  /** Flips myMap1 and myMap2 in the contract data. */
  private def swapMaps(contract: ContractInstance): ContractInstance =
    ExampleContractFactory.modify(
      contract,
      arg = Some(inside(contract.inst.createArg) { case ValueRecord(tycon, fields) =>
        inside(fields.toSeq) { case Seq(owner, viewer, map1, map2) =>
          ValueRecord(tycon, ImmArray(owner, viewer, map1._1 -> map2._2, map2._1 -> map1._2))
        }
      }),
    )

  private def unassignmentTree(contract: ContractInstance)(implicit
      env: TestConsoleEnvironment
  ): FullUnassignmentTree = {
    import env.*

    val pureCrypto = participant2.underlying.value.sync.syncCrypto
      .forSynchronizer(daId, staticSynchronizerParameters1)
      .value
      .pureCrypto

    ReassignmentDataHelpers(
      contract = contract,
      sourceSynchronizer = Source(daId),
      targetSynchronizer = Target(acmeId),
      pureCrypto = pureCrypto,
      submitterTargetTimestamp = Target(environment.clock.now),
    ).unassignmentRequest(
      "viewer".toPartyId(participant2).toLf,
      participant2,
      MediatorGroupRecipient(NonNegativeInt.zero),
    )(Set(participant1, participant2))
      .toFullUnassignmentTree(
        pureCrypto,
        pureCrypto,
        new SeedGenerator(pureCrypto).generateSaltSeed(),
        UUID.randomUUID(),
      )
  }

  "A participant" when {
    "contract id V11 is used" can {
      "reassign a contract with GenMap" in { implicit env =>
        import env.*

        val contract = createContract()
        val owner = "owner".toPartyId(participant1)

        val unassigned = participant1.ledger_api.commands
          .submit_unassign(owner, Seq(contract.contractId), daId, acmeId)
        participant1.ledger_api.commands
          .submit_assign(owner, unassigned.reassignmentId, daId, acmeId)

        assertContractState(
          participant1,
          contract.contractId,
          activeOn = Seq(acmeName),
          inactiveOn = Seq(daName),
        )
      }

      "reject an unassignment whose contract data differs from the contract store" onlyRunWithOrGreaterThan
        ProtocolVersion.legacyContractV11ReassignmentStoreCheck in { implicit env =>
          import env.*

          val contract = createContract()
          val maliciousP2 = MaliciousParticipantNode(
            participant2,
            daId,
            testedProtocolVersion,
            testedTransactionLimits,
            timeouts,
            loggerFactory,
          )

          loggerFactory.assertEventuallyLogsSeq(SuppressionRule.LevelAndAbove(Level.WARN))(
            maliciousP2
              .submitUnassignmentRequest(unassignmentTree(swapMaps(contract)))
              .futureValueUS
              .value,
            // Both participants store the contract, so both raise the alarm and reject. Waiting for
            // the warnings of both keeps all of them suppressed, whichever participant logs last.
            logs =>
              forEvery(Seq(participant1, participant2)) { participant =>
                val participantLogger = s"participant=${participant.name}"
                forAtLeast(1, logs) { entry =>
                  entry.loggerName should include(participantLogger)
                  entry.shouldBeCantonError(
                    SyncServiceAlarm,
                    _ should startWith("Contract data mismatch: The input contract in the request"),
                  )
                }
                forAtLeast(1, logs) { entry =>
                  entry.loggerName should include(participantLogger)
                  entry.warningMessage should (include(
                    "Rejected transaction due to a failed model conformance check"
                  ) and include("does not match the version in the contract store"))
                }
              },
          )

          // A pending unassignment leaves the contract active as well. The ping serves as a proxy
          // for both participants having processed the verdict.
          participant1.health.ping(participant2, synchronizerId = Some(daId))

          // The contract stays active on the source synchronizer with its original data.
          assertContractState(
            participant1,
            contract.contractId,
            activeOn = Seq(daName),
            inactiveOn = Seq(acmeName),
          )
          participant1.testing
            .acs_search(daName, exactId = contract.contractId.coid, limit = PositiveInt.one)
            .loneElement shouldBe contract
        }
    }
  }
}
