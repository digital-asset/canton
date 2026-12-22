// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.admin.data

import com.daml.ledger.api.v2.event.CreatedEvent
import com.daml.ledger.api.v2.state_service.ActiveContract as LapiActiveContract

/** Which fields of the Ledger API `CreatedEvent` the contracts of an ACS snapshot carry.
  *
  * `created_event_blob` is the authoritative contract. ACS import reads only it and
  * `representative_package_id` from the `CreatedEvent` (see
  * `RepairContract.fromLapiActiveContract`).
  */
sealed trait AcsSnapshotFormat extends Product with Serializable {
  def render(contract: LapiActiveContract): LapiActiveContract
}

object AcsSnapshotFormat {

  /** The `CreatedEvent` as rendered by the Ledger API.
    *
    * Format of the released ACS export endpoints (ExportAcs, ExportPartyAcs). Keep it for their
    * backward compatibility: consumers may read `create_arguments` from exported files.
    */
  case object Expanded extends AcsSnapshotFormat {
    override def render(contract: LapiActiveContract): LapiActiveContract = contract
  }

  /** The `CreatedEvent` with only what Canton reads from it: `created_event_blob` and
    * `representative_package_id` (ACS import) and `contract_id` (ACS digest of the source
    * participant). The other fields either duplicate the blob, and nothing validates them against
    * it, or are specific to the read (witness parties, offset, node id, ACS delta).
    */
  case object Compact extends AcsSnapshotFormat {
    override def render(contract: LapiActiveContract): LapiActiveContract =
      contract.copy(createdEvent =
        contract.createdEvent.map(event =>
          CreatedEvent.defaultInstance.copy(
            contractId = event.contractId,
            createdEventBlob = event.createdEventBlob,
            representativePackageId = event.representativePackageId,
          )
        )
      )
  }
}
