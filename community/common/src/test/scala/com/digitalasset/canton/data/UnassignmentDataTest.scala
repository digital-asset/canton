// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.data

import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.protocol.ExampleContractFactory
import com.digitalasset.canton.topology.{DefaultTestIdentities, PhysicalSynchronizerId}
import com.digitalasset.canton.util.ReassignmentTag.{Source, Target}
import com.digitalasset.canton.version.{ProtoVersion, ProtocolVersion}
import com.digitalasset.canton.{
  BaseTest,
  LedgerCommandId,
  LedgerSubmissionId,
  LedgerUserId,
  LfWorkflowId,
  ReassignmentCounter,
}
import com.google.protobuf.ByteString
import org.scalatest.wordspec.AnyWordSpec

/** This test ensures that [[UnassignmentData]] stored by a participant connected to a synchronizer
  * on protocol version 36 stays readable, so that the assignment of an unassignment that is not
  * completed yet can still use it.
  */
final class UnassignmentDataTest extends AnyWordSpec with BaseTest {

  private val submitterMetadata = ReassignmentSubmitterMetadata(
    submitter = ExampleContractFactory.signatory,
    submittingParticipant = DefaultTestIdentities.participant1,
    commandId = LedgerCommandId.assertFromString("command-id"),
    submissionId = Some(LedgerSubmissionId.assertFromString("submission-id")),
    userId = LedgerUserId.assertFromString("user-id"),
    workflowId = Some(LfWorkflowId.assertFromString("workflow-id")),
    maxSequencingTime = None,
  )
  private val reassignmentCounter = ReassignmentCounter(3)
  private val sourcePsid = PhysicalSynchronizerId(
    DefaultTestIdentities.synchronizerId,
    NonNegativeInt.zero,
    ProtocolVersion.v36,
  ).opaque
  private val targetPsid = PhysicalSynchronizerId(
    DefaultTestIdentities.synchronizerId,
    NonNegativeInt.one,
    ProtocolVersion.v37,
  ).opaque
  private val targetTimestamp = CantonTimestamp.ofEpochSecond(10)
  private val unassignmentTs = CantonTimestamp.ofEpochSecond(20)

  // Used to generate the stored file:
  // mkUnassignmentDataPv36.writeToFile("community/common/src/test/resources/UnassignmentData_pv=36.bs")
  private def mkUnassignmentDataPv36: UnassignmentData =
    UnassignmentData(
      submitterMetadata,
      ContractsReassignmentBatch(
        ExampleContractFactory.build(),
        Source(ExampleContractFactory.packageId),
        Target(ExampleContractFactory.packageId),
        reassignmentCounter,
      ),
      Set(DefaultTestIdentities.participant1, DefaultTestIdentities.participant2),
      Source(sourcePsid),
      Target(targetPsid),
      Target(targetTimestamp),
      unassignmentTs,
    )(UnassignmentData.protocolVersionRepresentativeFor(ProtoVersion(30)).value)

  "UnassignmentData" should {
    "read data stored for a source synchronizer on protocol version 36" in {
      val bytes = ByteString.copyFrom(
        getClass.getResourceAsStream("/UnassignmentData_pv=36.bs").readAllBytes()
      )

      val data = UnassignmentData.fromTrustedByteString(bytes).value

      data.protoVersion shouldBe ProtoVersion(30)
      // The contract changes at each generation of the file, so it is checked separately
      val expected = mkUnassignmentDataPv36
      data.copy(contractsBatch = expected.contractsBatch) shouldBe expected
      data.contractsBatch.contracts.map(_.counter) shouldBe Seq(reassignmentCounter)
      data.stakeholders.all shouldBe Set(
        ExampleContractFactory.signatory,
        ExampleContractFactory.observer,
        ExampleContractFactory.extra,
      )
    }
  }
}
