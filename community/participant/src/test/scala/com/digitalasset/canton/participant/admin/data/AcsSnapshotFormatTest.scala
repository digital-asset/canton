// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.admin.data

import com.daml.ledger.api.v2.event.{CreatedEvent, InterfaceView}
import com.daml.ledger.api.v2.state_service.ActiveContract as LapiActiveContract
import com.daml.ledger.api.v2.value.{Identifier, Record, RecordField, Value}
import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.protocol.ExampleContractFactory
import com.digitalasset.canton.topology.DefaultTestIdentities
import com.google.protobuf.ByteString
import com.google.protobuf.timestamp.Timestamp
import org.scalatest.wordspec.AnyWordSpec

class AcsSnapshotFormatTest extends AnyWordSpec with BaseTest {

  private val event = CreatedEvent(
    offset = 1L,
    nodeId = 2,
    contractId = "contract-id",
    templateId = Some(Identifier("package-id", "Module", "Template")),
    contractKey = Some(Value(Value.Sum.Text("key"))),
    contractKeyHash = ByteString.copyFromUtf8("key-hash"),
    createArguments = Some(
      Record(recordId = None, fields = Seq(RecordField("field", Some(Value(Value.Sum.Int64(1L))))))
    ),
    createdEventBlob = ByteString.copyFromUtf8("blob"),
    interfaceViews = Seq(
      InterfaceView.defaultInstance
        .copy(interfaceId = Some(Identifier("package-id", "Module", "Interface")))
    ),
    witnessParties = Seq("witness"),
    signatories = Seq("signatory"),
    observers = Seq("observer"),
    createdAt = Some(Timestamp(1L)),
    packageName = "package-name",
    acsDelta = true,
    representativePackageId = "representative-package-id",
  )

  private val contract = LapiActiveContract(
    createdEvent = Some(event),
    synchronizerId = "synchronizer-id",
    reassignmentCounter = 3L,
    recordTime = Some(Timestamp(2L)),
  )

  "AcsSnapshotFormat" should {
    "keep the contract unchanged in Expanded" in {
      AcsSnapshotFormat.Expanded.render(contract) shouldBe contract
    }

    "keep only contract_id, created_event_blob and representative_package_id in Compact" in {
      AcsSnapshotFormat.Compact.render(contract) shouldBe contract.copy(createdEvent =
        Some(
          CreatedEvent.defaultInstance.copy(
            contractId = event.contractId,
            createdEventBlob = event.createdEventBlob,
            representativePackageId = event.representativePackageId,
          )
        )
      )
    }

    // The fixture's other fields contradict the blob, so the test also shows that the import
    // ignores them.
    "not change what the ACS import reads in Compact" in {
      val instance = ExampleContractFactory.build(
        keyOpt = Some(ExampleContractFactory.buildKeyWithMaintainers())
      )
      val expanded = contract.copy(
        createdEvent = Some(event.copy(createdEventBlob = instance.encoded)),
        synchronizerId = DefaultTestIdentities.synchronizerId.toProtoPrimitive,
      )

      val fromCompact =
        RepairContract.fromLapiActiveContract(AcsSnapshotFormat.Compact.render(expanded)).value
      fromCompact shouldBe RepairContract.fromLapiActiveContract(expanded).value
      fromCompact.representativePackageId shouldBe event.representativePackageId
    }
  }
}
