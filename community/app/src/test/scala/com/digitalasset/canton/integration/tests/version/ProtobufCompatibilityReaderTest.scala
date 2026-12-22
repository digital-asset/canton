// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.version

import better.files.File
import com.digitalasset.canton.console.BufferedProcessLogger
import com.digitalasset.canton.integration.tests.ProtobufCompatibilityTest
import com.digitalasset.canton.integration.tests.ProtobufCompatibilityTest.{
  protobufImageFileName,
  runCommandWithLogger,
}
import com.digitalasset.canton.integration.util.S3Synchronization
import com.digitalasset.canton.version.ReleaseVersion
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.{Inside, LoneElement}

final class ProtobufCompatibilityReaderTest
    extends AnyWordSpec
    with Matchers
    with Inside
    with LoneElement
    with S3Synchronization {

  // when adding an exception, replace `:<LINE>:<COLUMN>:` with `:` in the error message. For example:
  //
  // original buf error messages:
  // my.proto:17:5:Field "3" with name "bar" on message "Foo" changed type from "bytes" to "string".
  //
  // modified message:
  // my.proto:Field "3" with name "bar" on message "Foo" changed type from "bytes" to "string".
  //         ^ notice the removed line and column numbers
  private val acceptedBreakingChangesByVersion: Map[(Int, Int), Seq[String]] = Map(
    (3, 4) -> Seq(
      // Contract id recomputation had to be removed
      """com/digitalasset/canton/admin/participant/v30/acs_import.proto:Previously present enum value "3" on enum "ContractImportMode" was deleted.""",
      """com/digitalasset/canton/admin/participant/v30/participant_repair_service.proto:Previously present field "1" with name "contract_id_mappings" on message "ImportAcsResponse" was deleted.""",
      // Internal classes that should have been marked as alpha/unstable
      """com/digitalasset/canton/synchronizer/sequencing/sequencer/bftordering/v30/bft_ordering_service.proto:Field "3" with name "message_id" on message "OrderingRequest" changed type from "bytes" to "string".""",
      """com/digitalasset/canton/synchronizer/sequencing/sequencer/bftordering/v30/bft_ordering_service.proto:Field "4" with name "payload" on message "OrderingRequest" changed cardinality from "optional with explicit presence" to "optional with implicit presence".""",
      """com/digitalasset/canton/synchronizer/sequencing/sequencer/bftordering/v30/bft_ordering_service.proto:Field "4" with name "payload" on message "OrderingRequest" changed type from "message" to "bytes".""",
      // LastErrorsAppender was removed, along with the corresponding Admin API endpoints
      """com/digitalasset/canton/admin/health/v30/status_service.proto:Previously present RPC "GetLastErrorTrace" on service "StatusService" was deleted.""",
      """com/digitalasset/canton/admin/health/v30/status_service.proto:Previously present RPC "GetLastErrors" on service "StatusService" was deleted.""",
      // Reviewed, expected breaking changes w.r.t. to 3.4.11
      """com/digitalasset/canton/admin/participant/v30/participant_repair_service.proto:Previously present RPC "ExportAcsOld" on service "ParticipantRepairService" was deleted.""",
      """com/digitalasset/canton/admin/participant/v30/participant_repair_service.proto:Previously present RPC "ImportAcsOld" on service "ParticipantRepairService" was deleted.""",
      """com/digitalasset/canton/admin/participant/v30/participant_repair_service.proto:Field "2" with name "workflow_id_prefix" on message "ImportAcsRequest" changed cardinality from "optional with implicit presence" to "optional with explicit presence".""",
      """com/digitalasset/canton/admin/participant/v30/participant_repair_service.proto:Field "3" with name "contract_import_mode" on message "ImportAcsRequest" changed cardinality from "optional with implicit presence" to "optional with explicit presence".""",
      """com/digitalasset/canton/admin/participant/v30/party_management_service.proto:Field "2" with name "synchronizer_id" on message "ImportPartyAcsRequest" changed cardinality from "optional with implicit presence" to "optional with explicit presence".""",
      """com/digitalasset/canton/admin/participant/v30/party_management_service.proto:Field "3" with name "workflow_id_prefix" on message "ImportPartyAcsRequest" changed cardinality from "optional with implicit presence" to "optional with explicit presence".""",
      """com/digitalasset/canton/admin/participant/v30/party_management_service.proto:Field "3" with name "workflow_id_prefix" on message "ImportPartyAcsRequest" changed type from "enum" to "string".""",
      """com/digitalasset/canton/admin/participant/v30/party_management_service.proto:Field "4" with name "contract_import_mode" on message "ImportPartyAcsRequest" changed type from "message" to "enum".""",
      """com/digitalasset/canton/mediator/admin/v30/mediator_inspection_service.proto:Field "1" with name "verdict" on message "VerdictsResponse" moved from outside to inside a oneof.""",
      """com/digitalasset/canton/protocol/v30/topology.proto:Field "17" with name "synchronizer_upgrade_announcement" on message "TopologyMapping" changed type from "com.digitalasset.canton.protocol.v30.SynchronizerUpgradeAnnouncement" to "com.digitalasset.canton.protocol.v30.LsuAnnouncement".""",
      """com/digitalasset/canton/protocol/v30/topology.proto:Field "18" with name "sequencer_connection_successor" on message "TopologyMapping" changed type from "com.digitalasset.canton.protocol.v30.SequencerConnectionSuccessor" to "com.digitalasset.canton.protocol.v30.LsuSequencerConnectionSuccessor".""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present RPC "InitializeSequencerFromPredecessor" on service "SequencerInitializationService" was deleted.""",
      """com/digitalasset/canton/sequencer/api/v30/sequencer_connect_service.proto:Previously present field "3" with name "failure" on message "HandshakeResponse" was deleted.""",
      """com/digitalasset/canton/sequencer/api/v30/sequencer_connect_service.proto:Previously present field "2" with name "failure" on message "VerifyActiveResponse" was deleted.""",
      """com/digitalasset/canton/topology/admin/v30/topology_manager_read_service.proto:Previously present RPC "ListSequencerConnectionSuccessor" on service "TopologyManagerReadService" was deleted.""",
      """com/digitalasset/canton/topology/admin/v30/topology_manager_read_service.proto:Previously present RPC "ListSynchronizerUpgradeAnnouncement" on service "TopologyManagerReadService" was deleted.""",
      """com/digitalasset/canton/topology/admin/v30/topology_manager_read_service.proto:Previously present RPC "LogicalUpgradeState" on service "TopologyManagerReadService" was deleted.""",
      // transaction_hash added to TransactionSubmissionTrackingData in 3.6; older nodes simply ignore the new field
      """com/digitalasset/canton/participant/protocol/v30/submission_tracking.proto:Previously present field "4" with name "transaction_hash" on message "TransactionSubmissionTrackingData" was deleted.""",

      /// Backward compatibility
      """com/digitalasset/canton/admin/sequencer/v30/sequencer_connection.proto:Previously present field "3" with name "confirmation_response_factor" on message "SubmissionRequestAmplification" was deleted.""",
      """com/digitalasset/canton/admin/sequencer/v30/sequencer_connection.proto:Previously present field "4" with name "confirmation_response_patience" on message "SubmissionRequestAmplification" was deleted.""",
      """com/digitalasset/canton/crypto/v30/crypto.proto:Previously present enum value "5" on enum "SigningKeySpec" was deleted.""",
      """com/digitalasset/canton/crypto/v30/crypto.proto:Previously present enum value "4" on enum "SigningAlgorithmSpec" was deleted.""",
      """com/digitalasset/canton/mediator/admin/v30/mediator_inspection_service.proto:Previously present field "2" with name "complete" on message "VerdictsResponse" was deleted.""",
      """com/digitalasset/canton/mediator/admin/v30/mediator_inspection_service.proto:Previously present oneof "payload" on message "VerdictsResponse" was deleted.""",
      """com/digitalasset/canton/mediator/admin/v30/mediator_inspection_service.proto:Field "1" with name "verdict" on message "VerdictsResponse" moved from inside to outside a oneof.""",
      """com/digitalasset/canton/mediator/admin/v30/mediator_inspection_service.proto:Previously present field "4" with name "view_hash" on message "TransactionView" was deleted.""",
      """com/digitalasset/canton/participant/protocol/v30/submission_tracking.proto:Previously present field "6" with name "paid_traffic_cost" on message "CompletionInfo" was deleted.""",
      """com/digitalasset/canton/protocol/v30/topology.proto:Previously present enum value "2" on enum "ParticipantFeatureFlag" was deleted.""",
      """com/digitalasset/canton/protocol/v30/topology.proto:Field "17" with name "synchronizer_upgrade_announcement" on message "TopologyMapping" changed type from "com.digitalasset.canton.protocol.v30.LsuAnnouncement" to "com.digitalasset.canton.protocol.v30.SynchronizerUpgradeAnnouncement".""",
      """com/digitalasset/canton/protocol/v30/topology.proto:Field "18" with name "sequencer_connection_successor" on message "TopologyMapping" changed type from "com.digitalasset.canton.protocol.v30.LsuSequencerConnectionSuccessor" to "com.digitalasset.canton.protocol.v30.SequencerConnectionSuccessor".""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_bft_administration_service.proto:Previously present field "4" with name "dynamic_sequencing_parameters_payload31" on message "GetOrderingTopologyResponse" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_bft_administration_service.proto:Previously present oneof "dynamic_sequencing_parameters" on message "GetOrderingTopologyResponse" was deleted.""",
      """com/digitalasset/canton/sequencer/api/v30/sequencer_authentication_service.proto:Previously present field "3" with name "client_version" on message "ChallengeRequest" was deleted.""",
      """com/digitalasset/canton/sequencer/api/v30/sequencer_connect_service.proto:Previously present field "3" with name "client_version" on message "HandshakeRequest" was deleted.""",
      """com/digitalasset/canton/sequencer/api/v30/sequencer_connect_service.proto:Previously present reserved name "failure" on message "HandshakeResponse" was deleted.""",
      """com/digitalasset/canton/sequencer/api/v30/sequencer_connect_service.proto:Previously present reserved range "[3]" on message "HandshakeResponse" is missing values: [3] were removed.""",
      """com/digitalasset/canton/sequencer/api/v30/sequencer_connect_service.proto:Previously present reserved name "failure" on message "VerifyActiveResponse" was deleted.""",
      """com/digitalasset/canton/sequencer/api/v30/sequencer_connect_service.proto:Previously present reserved range "[2]" on message "VerifyActiveResponse" is missing values: [2] were removed.""",
      """com/digitalasset/canton/synchronizer/sequencing/sequencer/bftordering/v30/bft_ordering_service.proto:Previously present field "5" with name "ordering_start_instant" on message "OrderingRequest" was deleted.""",
      """com/digitalasset/canton/synchronizer/sequencing/sequencer/bftordering/v30/bft_ordering_service.proto:Field "3" with name "payload" on message "OrderingRequest" changed type from "string" to "bytes".""",
      """com/digitalasset/canton/synchronizer/sequencing/sequencer/bftordering/v30/bft_ordering_service.proto:Field "4" with name "ordering_start_instant" on message "OrderingRequest" changed cardinality from "optional with implicit presence" to "optional with explicit presence".""",
      """com/digitalasset/canton/synchronizer/sequencing/sequencer/bftordering/v30/bft_ordering_service.proto:Field "4" with name "ordering_start_instant" on message "OrderingRequest" changed type from "bytes" to "message".""",
      """com/digitalasset/canton/synchronizer/v30/synchronizer.proto:Previously present field "3" with name "is_late_upgrade" on message "SynchronizerPredecessor" was deleted.""",
      """com/digitalasset/canton/admin/health/v30/status_service.proto:Previously present field "3" with name "version" on message "NotInitialized" was deleted.""",
      """com/digitalasset/canton/synchronizer/sequencing/sequencer/bftordering/v30/bft_ordering_service.proto:Previously present field "2" with name "epoch_number" on message "BatchRequest" was deleted.""",
      // Added DABFT leaders and blacklisted nodes to `get_ordering_topology` console admin function's output
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_bft_administration_service.proto:Previously present field "5" with name "leader_sequencer_ids" on message "GetOrderingTopologyResponse" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_bft_administration_service.proto:Previously present field "6" with name "blacklisted_sequencer_ids" on message "GetOrderingTopologyResponse" was deleted.""",
      // Removal of LookupByKeyActionDescription
      """com/digitalasset/canton/protocol/v30/participant_transaction.proto:Previously present field "4" with name "lookup_by_key" on message "ActionDescription" was deleted.""",
      // Added `subscription_liveness_limits` to `SequencerConnections` for silent subscription detection
      """com/digitalasset/canton/admin/sequencer/v30/sequencer_connection.proto:Previously present field "6" with name "subscription_liveness_limits" on message "SequencerConnections" was deleted.""",
      // Changes relating to the v31 proto version bump regarding signing key usage and topology transactions, manually reviewed to be compatible
      """com/digitalasset/canton/crypto/admin/v30/vault_service.proto:Field "1" with name "v30" on message "PrivateKeyMetadata" moved from outside to inside a oneof.""",
      """com/digitalasset/canton/crypto/admin/v30/vault_service.proto:Field "1" with name "v30" on message "GenerateSigningKeyResponse" moved from outside to inside a oneof.""",
      """com/digitalasset/canton/crypto/admin/v30/vault_service.proto:Field "1" with name "v30" on message "RegisterKmsSigningKeyResponse" moved from outside to inside a oneof.""",
      """com/digitalasset/canton/topology/admin/v30/topology_manager_read_service.proto:Field "2" with name "v30" on message "Result" moved from outside to inside a oneof.""",
      """com/digitalasset/canton/topology/admin/v30/topology_manager_read_service.proto:Field "2" with name "v30" on message "Result" moved from outside to inside a oneof.""",
      """com/digitalasset/canton/topology/admin/v30/topology_manager_read_service.proto:Field "2" with name "v30" on message "Result" moved from outside to inside a oneof.""",
      """com/digitalasset/canton/topology/admin/v30/topology_manager_read_service.proto:Field "2" with name "v30" on message "Result" moved from outside to inside a oneof.""",
      """com/digitalasset/canton/topology/admin/v30/topology_manager_write_service.proto:Field "3" with name "v30" on message "Proposal" moved from outside to inside a oneof.""",
      """com/digitalasset/canton/topology/admin/v30/topology_manager_write_service.proto:Field "3" with name "v30" on message "Proposal" moved from outside to inside a oneof.""",
      """com/digitalasset/canton/crypto/admin/v30/vault_service.proto:Previously present field "2" with name "base_request" on message "ListMyKeysRequest" was deleted.""",
      """com/digitalasset/canton/crypto/admin/v30/vault_service.proto:Previously present field "2" with name "base_request" on message "ListPublicKeysRequest" was deleted.""",
      """com/digitalasset/canton/crypto/admin/v30/vault_service.proto:Previously present oneof "public_key_with_name" on message "PrivateKeyMetadata" was deleted.""",
      """com/digitalasset/canton/crypto/admin/v30/vault_service.proto:Field "1" with name "public_key_with_name" on message "PrivateKeyMetadata" moved from inside to outside a oneof.""",
      """com/digitalasset/canton/crypto/admin/v30/vault_service.proto:Previously present field "4" with name "base_request" on message "GenerateSigningKeyRequest" was deleted.""",
      """com/digitalasset/canton/crypto/admin/v30/vault_service.proto:Previously present oneof "public_key" on message "GenerateSigningKeyResponse" was deleted.""",
      """com/digitalasset/canton/crypto/admin/v30/vault_service.proto:Field "1" with name "public_key" on message "GenerateSigningKeyResponse" moved from inside to outside a oneof.""",
      """com/digitalasset/canton/crypto/admin/v30/vault_service.proto:Previously present field "4" with name "base_request" on message "RegisterKmsSigningKeyRequest" was deleted.""",
      """com/digitalasset/canton/crypto/admin/v30/vault_service.proto:Previously present oneof "public_key" on message "RegisterKmsSigningKeyResponse" was deleted.""",
      """com/digitalasset/canton/crypto/admin/v30/vault_service.proto:Field "1" with name "public_key" on message "RegisterKmsSigningKeyResponse" moved from inside to outside a oneof.""",
      """com/daml/ledger/api/v2/interactive/interactive_submission_service.proto:Previously present RPC "GetPreferredPackageVersion" on service "InteractiveSubmissionService" was deleted.""",
      """com/daml/ledger/api/v2/interactive/interactive_submission_service.proto:Previously present message "GetPreferredPackageVersionRequest" was deleted from file.""",
      """com/daml/ledger/api/v2/interactive/interactive_submission_service.proto:Previously present message "GetPreferredPackageVersionResponse" was deleted from file.""",
      """com/daml/ledger/api/v2/interactive/interactive_submission_service.proto:Previously present message "PackagePreference" was deleted from file.""",
      """com/daml/ledger/api/v2/interactive/interactive_submission_service.proto:Previously present RPC "GetPreferredPackageVersion" on service "InteractiveSubmissionService" was deleted.""",
      // CantonBFT blacklisting
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_bft_administration_service.proto:Previously present field "5" with name "sequencer_id" on message "PeerEndpoint" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "3" with name "v31" on message "InitializeSequencerFromGenesisStateRequest" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present oneof "parameters" on message "InitializeSequencerFromGenesisStateRequest" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "3" with name "synchronizer_parameters_v31" on message "InitializeSequencerFromGenesisStateV2Request" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present oneof "parameters" on message "InitializeSequencerFromGenesisStateV2Request" was deleted.""",
      """com/digitalasset/canton/sequencer/api/v30/sequencer_connect_service.proto:Previously present field "3" with name "v31" on message "GetSynchronizerParametersResponse" was deleted.""",
      // Adding of new StaticSynchronizerParameters v32 in other messages
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "4" with name "v32" on message "InitializeSequencerFromGenesisStateRequest" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "4" with name "synchronizer_parameters_v32" on message "InitializeSequencerFromGenesisStateV2Request" was deleted.""",
      """com/digitalasset/canton/sequencer/api/v30/sequencer_connect_service.proto:Previously present field "4" with name "v32" on message "GetSynchronizerParametersResponse" was deleted.""",
      // Added request time out to time proof requests with 3.6.1
      """com/digitalasset/canton/admin/time/v30/time_tracker_config.proto:Previously present field "4" with name "request_timeout" on message "TimeProofRequestConfig" was deleted.""",
      // labels added to ComponentStatus in 3.6 (per-synchronizer health reporting); older nodes/consoles simply ignore the new field
      """com/digitalasset/canton/admin/health/v30/status_service.proto:Previously present field "6" with name "labels" on message "ComponentStatus" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_administration_service.proto:Previously present RPC "OnboardingState" on service "SequencerAdministrationService" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present RPC "InitializeSequencerFromOnboardingState" on service "SequencerInitializationService" was deleted.""",
      // Removal of pv=35
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "2" with name "synchronizer_parameters" on message "InitializeSequencerFromGenesisStateRequest" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "2" with name "synchronizer_parameters" on message "InitializeSequencerFromGenesisStateV2Request" was deleted.""",
      """com/digitalasset/canton/sequencer/api/v30/sequencer_connect_service.proto:Previously present field "2" with name "parameters_v1" on message "GetSynchronizerParametersResponse" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present reserved range "[2]" on message "InitializeSequencerFromGenesisStateRequest" is missing values: [2] were removed.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present reserved range "[2]" on message "InitializeSequencerFromGenesisStateV2Request" is missing values: [2] were removed.""",
      """com/digitalasset/canton/sequencer/api/v30/sequencer_connect_service.proto:Previously present reserved range "[2]" on message "GetSynchronizerParametersResponse" is missing values: [2] were removed.""",
      // Added `include_onboarding_members` to `TrafficControlStateRequest`; older nodes simply ignore the new field
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_administration_service.proto:Previously present field "4" with name "include_onboarding_members" on message "TrafficControlStateRequest" was deleted.""",
      // Added new StaticSynchronizerParameters in v33
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "5" with name "v33" on message "InitializeSequencerFromGenesisStateRequest" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "5" with name "v33" on message "InitializeSequencerFromGenesisStateV2Request" was deleted.""",
      """com/digitalasset/canton/sequencer/api/v30/sequencer_connect_service.proto:Previously present field "5" with name "v33" on message "GetSynchronizerParametersResponse" was deleted.""",
      // Added `sequencer_connection_penalty_config` to `SequencerConnections` for sequencer connections penalty mechanism configuration
      """com/digitalasset/canton/admin/sequencer/v30/sequencer_connection.proto:Previously present field "7" with name "sequencer_connection_penalty_config" on message "SequencerConnections" was deleted.""",
      // Fields added to the opaque, participant-internal ListKnownParties page token; older nodes simply ignore the new fields
      """daml/platform/v1/page_tokens.proto:Previously present field "2" with name "valid_at_event_seq_id" on message "ListPartiesPageTokenPayload" was deleted.""",
      """daml/platform/v1/page_tokens.proto:Previously present field "3" with name "version" on message "ListPartiesPageTokenPayload" was deleted.""",
      """daml/platform/v1/page_tokens.proto:Previously present field "4" with name "participant_id_checksum" on message "ListPartiesPageTokenPayload" was deleted.""",
      // Added `min_stable_duration` field to `SequencerConnectionPoolDelays` for connection stability configuration
      """com/digitalasset/canton/admin/sequencer/v30/sequencer_connection.proto:Previously present field "5" with name "min_stable_duration" on message "SequencerConnectionPoolDelays" was deleted.""",
    ),
    (3, 5) -> Seq(
      // Added LF-Value(s)
      """com/digitalasset/daml/lf/value.proto:Previously present field "17" with name "uint256" on message "Value" was deleted.""",
      // Added ML-DSA support to 3.6, crypto handshake handles missing schemes with 3.5
      """com/digitalasset/canton/crypto/v30/crypto.proto:Previously present enum value "5" on enum "SigningKeySpec" was deleted.""",
      """com/digitalasset/canton/crypto/v30/crypto.proto:Previously present enum value "4" on enum "SigningAlgorithmSpec" was deleted.""",
      // transaction_hash added to TransactionSubmissionTrackingData in 3.6; older nodes simply ignore the new field
      """com/digitalasset/canton/participant/protocol/v30/submission_tracking.proto:Previously present field "4" with name "transaction_hash" on message "TransactionSubmissionTrackingData" was deleted.""",
      // Daml-LF archive backward compatibility is checked separately; the transaction snapshot has no compatibility guarantees
      """<input>:1:1:Previously present file "com/digitalasset/daml/lf/snapshot.proto" was deleted.""",
      """<input>:1:1:Previously present file "com/digitalasset/daml/lf/archive/daml_lf.proto" was deleted.""",
      """<input>:1:1:Previously present file "com/digitalasset/daml/lf/archive/daml_lf1.proto" was deleted.""",
      """<input>:1:1:Previously present file "com/digitalasset/daml/lf/archive/daml_lf2.proto" was deleted.""",
      // Removal of LookupByKeyActionDescription
      """com/digitalasset/canton/protocol/v30/participant_transaction.proto:Previously present field "4" with name "lookup_by_key" on message "ActionDescription" was deleted.""",
      // Added `subscription_liveness_limits` to `SequencerConnections` for silent subscription detection
      """com/digitalasset/canton/admin/sequencer/v30/sequencer_connection.proto:Previously present field "6" with name "subscription_liveness_limits" on message "SequencerConnections" was deleted.""",
      // Changes relating to the v31 proto version bump regarding signing key usage and topology transactions, manually reviewed to be compatible
      """com/digitalasset/canton/crypto/admin/v30/vault_service.proto:Field "1" with name "v30" on message "PrivateKeyMetadata" moved from outside to inside a oneof.""",
      """com/digitalasset/canton/crypto/admin/v30/vault_service.proto:Field "1" with name "v30" on message "GenerateSigningKeyResponse" moved from outside to inside a oneof.""",
      """com/digitalasset/canton/crypto/admin/v30/vault_service.proto:Field "1" with name "v30" on message "RegisterKmsSigningKeyResponse" moved from outside to inside a oneof.""",
      """com/digitalasset/canton/topology/admin/v30/topology_manager_read_service.proto:Field "2" with name "v30" on message "Result" moved from outside to inside a oneof.""",
      """com/digitalasset/canton/topology/admin/v30/topology_manager_read_service.proto:Field "2" with name "v30" on message "Result" moved from outside to inside a oneof.""",
      """com/digitalasset/canton/topology/admin/v30/topology_manager_read_service.proto:Field "2" with name "v30" on message "Result" moved from outside to inside a oneof.""",
      """com/digitalasset/canton/topology/admin/v30/topology_manager_read_service.proto:Field "2" with name "v30" on message "Result" moved from outside to inside a oneof.""",
      """com/digitalasset/canton/topology/admin/v30/topology_manager_write_service.proto:Field "3" with name "v30" on message "Proposal" moved from outside to inside a oneof.""",
      """com/digitalasset/canton/topology/admin/v30/topology_manager_write_service.proto:Field "3" with name "v30" on message "Proposal" moved from outside to inside a oneof.""",
      """com/digitalasset/canton/crypto/admin/v30/vault_service.proto:Previously present field "2" with name "base_request" on message "ListMyKeysRequest" was deleted.""",
      """com/digitalasset/canton/crypto/admin/v30/vault_service.proto:Previously present field "2" with name "base_request" on message "ListPublicKeysRequest" was deleted.""",
      """com/digitalasset/canton/crypto/admin/v30/vault_service.proto:Previously present oneof "public_key_with_name" on message "PrivateKeyMetadata" was deleted.""",
      """com/digitalasset/canton/crypto/admin/v30/vault_service.proto:Field "1" with name "public_key_with_name" on message "PrivateKeyMetadata" moved from inside to outside a oneof.""",
      """com/digitalasset/canton/crypto/admin/v30/vault_service.proto:Previously present field "4" with name "base_request" on message "GenerateSigningKeyRequest" was deleted.""",
      """com/digitalasset/canton/crypto/admin/v30/vault_service.proto:Previously present oneof "public_key" on message "GenerateSigningKeyResponse" was deleted.""",
      """com/digitalasset/canton/crypto/admin/v30/vault_service.proto:Field "1" with name "public_key" on message "GenerateSigningKeyResponse" moved from inside to outside a oneof.""",
      """com/digitalasset/canton/crypto/admin/v30/vault_service.proto:Previously present field "4" with name "base_request" on message "RegisterKmsSigningKeyRequest" was deleted.""",
      """com/digitalasset/canton/crypto/admin/v30/vault_service.proto:Previously present oneof "public_key" on message "RegisterKmsSigningKeyResponse" was deleted.""",
      """com/digitalasset/canton/crypto/admin/v30/vault_service.proto:Field "1" with name "public_key" on message "RegisterKmsSigningKeyResponse" moved from inside to outside a oneof.""",
      """com/daml/ledger/api/v2/interactive/interactive_submission_service.proto:Previously present RPC "GetPreferredPackageVersion" on service "InteractiveSubmissionService" was deleted.""",
      """com/daml/ledger/api/v2/interactive/interactive_submission_service.proto:Previously present message "GetPreferredPackageVersionRequest" was deleted from file.""",
      """com/daml/ledger/api/v2/interactive/interactive_submission_service.proto:Previously present message "GetPreferredPackageVersionResponse" was deleted from file.""",
      """com/daml/ledger/api/v2/interactive/interactive_submission_service.proto:Previously present message "PackagePreference" was deleted from file.""",
      """com/daml/ledger/api/v2/interactive/interactive_submission_service.proto:Previously present RPC "GetPreferredPackageVersion" on service "InteractiveSubmissionService" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "3" with name "v31" on message "InitializeSequencerFromGenesisStateRequest" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present oneof "parameters" on message "InitializeSequencerFromGenesisStateRequest" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "4" with name "v31" on message "InitializeSequencerFromLsuPredecessorRequest" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "5" with name "synchronizer_id" on message "InitializeSequencerFromLsuPredecessorRequest" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present oneof "parameters" on message "InitializeSequencerFromLsuPredecessorRequest" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "3" with name "synchronizer_parameters_v31" on message "InitializeSequencerFromGenesisStateV2Request" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present oneof "parameters" on message "InitializeSequencerFromGenesisStateV2Request" was deleted.""",
      """com/digitalasset/canton/sequencer/api/v30/sequencer_connect_service.proto:Previously present field "3" with name "v31" on message "GetSynchronizerParametersResponse" was deleted.""",
      // Removal of pv=34
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_bft_administration_service.proto:Previously present field "3" with name "dynamic_sequencing_parameters_payload" on message "GetOrderingTopologyResponse" was deleted.""",
      // Removal of pv=35
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "2" with name "synchronizer_parameters" on message "InitializeSequencerFromGenesisStateRequest" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "2" with name "synchronizer_parameters" on message "InitializeSequencerFromLsuPredecessorRequest" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "2" with name "synchronizer_parameters" on message "InitializeSequencerFromGenesisStateV2Request" was deleted.""",
      """com/digitalasset/canton/sequencer/api/v30/sequencer_connect_service.proto:Previously present field "2" with name "parameters_v1" on message "GetSynchronizerParametersResponse" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present reserved range "[2]" on message "InitializeSequencerFromGenesisStateRequest" is missing values: [2] were removed.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present reserved range "[2]" on message "InitializeSequencerFromLsuPredecessorRequest" is missing values: [2] were removed.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present reserved range "[2]" on message "InitializeSequencerFromGenesisStateV2Request" is missing values: [2] were removed.""",
      """com/digitalasset/canton/sequencer/api/v30/sequencer_connect_service.proto:Previously present reserved range "[2]" on message "GetSynchronizerParametersResponse" is missing values: [2] were removed.""",
      // Adding of new StaticSynchronizerParameters v32 in other messages
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "6" with name "v32" on message "InitializeSequencerFromLsuPredecessorRequest" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "4" with name "v32" on message "InitializeSequencerFromGenesisStateRequest" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "4" with name "synchronizer_parameters_v32" on message "InitializeSequencerFromGenesisStateV2Request" was deleted.""",
      """com/digitalasset/canton/sequencer/api/v30/sequencer_connect_service.proto:Previously present field "4" with name "v32" on message "GetSynchronizerParametersResponse" was deleted.""",
      // Added request time out to time proof requests with 3.6.1
      """com/digitalasset/canton/admin/time/v30/time_tracker_config.proto:Previously present field "4" with name "request_timeout" on message "TimeProofRequestConfig" was deleted.""",
      // labels added to ComponentStatus in 3.6 (per-synchronizer health reporting); older nodes/consoles simply ignore the new field
      """com/digitalasset/canton/admin/health/v30/status_service.proto:Previously present field "6" with name "labels" on message "ComponentStatus" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_administration_service.proto:Previously present RPC "OnboardingState" on service "SequencerAdministrationService" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present RPC "InitializeSequencerFromOnboardingState" on service "SequencerInitializationService" was deleted.""",
      // Added `include_onboarding_members` to `TrafficControlStateRequest`; older nodes simply ignore the new field
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_administration_service.proto:Previously present field "4" with name "include_onboarding_members" on message "TrafficControlStateRequest" was deleted.""",
      // Added new StaticSynchronizerParameters in v33
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "5" with name "v33" on message "InitializeSequencerFromGenesisStateRequest" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "7" with name "v33" on message "InitializeSequencerFromLsuPredecessorRequest" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "5" with name "v33" on message "InitializeSequencerFromGenesisStateV2Request" was deleted.""",
      """com/digitalasset/canton/sequencer/api/v30/sequencer_connect_service.proto:Previously present field "5" with name "v33" on message "GetSynchronizerParametersResponse" was deleted.""",
      // Added `sequencer_connection_penalty_config` to `SequencerConnections` for sequencer connections penalty mechanism configuration
      """com/digitalasset/canton/admin/sequencer/v30/sequencer_connection.proto:Previously present field "7" with name "sequencer_connection_penalty_config" on message "SequencerConnections" was deleted.""",
      // Fields added to the opaque, participant-internal ListKnownParties page token; older nodes simply ignore the new fields
      """daml/platform/v1/page_tokens.proto:Previously present field "2" with name "valid_at_event_seq_id" on message "ListPartiesPageTokenPayload" was deleted.""",
      """daml/platform/v1/page_tokens.proto:Previously present field "3" with name "version" on message "ListPartiesPageTokenPayload" was deleted.""",
      """daml/platform/v1/page_tokens.proto:Previously present field "4" with name "participant_id_checksum" on message "ListPartiesPageTokenPayload" was deleted.""",
      // Added `min_stable_duration` field to `SequencerConnectionPoolDelays` for connection stability configuration
      """com/digitalasset/canton/admin/sequencer/v30/sequencer_connection.proto:Previously present field "5" with name "min_stable_duration" on message "SequencerConnectionPoolDelays" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_administration_service.proto:Previously present field "5" with name "observation_period_seconds" on message "IndividualThroughputCapConfig" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_administration_service.proto:Previously present field "6" with name "request_type" on message "IndividualThroughputCapConfig" was deleted.""",
    ),
    (3, 6) -> Seq(
      // Added LF-Vlue(s)
      """com/digitalasset/daml/lf/value.proto:Previously present field "17" with name "uint256" on message "Value" was deleted.""",
      // Daml-LF archive backward compatibility is checked separately
      """<input>:1:1:Previously present file "com/digitalasset/daml/lf/archive/daml_lf.proto" was deleted.""",
      """<input>:1:1:Previously present file "com/digitalasset/daml/lf/archive/daml_lf1.proto" was deleted.""",
      """<input>:1:1:Previously present file "com/digitalasset/daml/lf/archive/daml_lf2.proto" was deleted.""",
      """com/daml/ledger/api/v2/interactive/interactive_submission_service.proto:Previously present RPC "GetPreferredPackageVersion" on service "InteractiveSubmissionService" was deleted.""",
      """com/daml/ledger/api/v2/interactive/interactive_submission_service.proto:Previously present message "GetPreferredPackageVersionRequest" was deleted from file.""",
      """com/daml/ledger/api/v2/interactive/interactive_submission_service.proto:Previously present message "GetPreferredPackageVersionResponse" was deleted from file.""",
      """com/daml/ledger/api/v2/interactive/interactive_submission_service.proto:Previously present message "PackagePreference" was deleted from file.""",
      // Removal of pv=34
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_bft_administration_service.proto:Previously present field "3" with name "dynamic_sequencing_parameters_payload" on message "GetOrderingTopologyResponse" was deleted.""",
      """com/digitalasset/canton/protocol/v30/participant_transaction.proto:Previously present reserved name "lookup_by_key" on message "ActionDescription" was deleted.""",
      """com/digitalasset/canton/protocol/v30/participant_transaction.proto:Previously present reserved range "[4]" on message "ActionDescription" is missing values: [4] were removed.""",
      // Removal of pv=35
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "2" with name "v30" on message "InitializeSequencerFromGenesisStateRequest" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "2" with name "v30" on message "InitializeSequencerFromLsuPredecessorRequest" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "2" with name "synchronizer_parameters_v30" on message "InitializeSequencerFromGenesisStateV2Request" was deleted.""",
      """com/digitalasset/canton/sequencer/api/v30/sequencer_connect_service.proto:Previously present field "2" with name "v30" on message "GetSynchronizerParametersResponse" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present reserved range "[2]" on message "InitializeSequencerFromGenesisStateRequest" is missing values: [2] were removed.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present reserved range "[2]" on message "InitializeSequencerFromLsuPredecessorRequest" is missing values: [2] were removed.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present reserved range "[2]" on message "InitializeSequencerFromGenesisStateV2Request" is missing values: [2] were removed.""",
      """com/digitalasset/canton/sequencer/api/v30/sequencer_connect_service.proto:Previously present reserved range "[2]" on message "GetSynchronizerParametersResponse" is missing values: [2] were removed.""",
      // Adding of new StaticSynchronizerParameters v32 in other messages
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "6" with name "v32" on message "InitializeSequencerFromLsuPredecessorRequest" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "4" with name "v32" on message "InitializeSequencerFromGenesisStateRequest" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "4" with name "synchronizer_parameters_v32" on message "InitializeSequencerFromGenesisStateV2Request" was deleted.""",
      """com/digitalasset/canton/sequencer/api/v30/sequencer_connect_service.proto:Previously present field "4" with name "v32" on message "GetSynchronizerParametersResponse" was deleted.""",
      // labels added to ComponentStatus in 3.6 (per-synchronizer health reporting); older nodes/consoles simply ignore the new field
      """com/digitalasset/canton/admin/health/v30/status_service.proto:Previously present field "6" with name "labels" on message "ComponentStatus" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_administration_service.proto:Previously present RPC "OnboardingState" on service "SequencerAdministrationService" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present RPC "InitializeSequencerFromOnboardingState" on service "SequencerInitializationService" was deleted.""",
      // Added new StaticSynchronizerParameters in v33
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "5" with name "v33" on message "InitializeSequencerFromGenesisStateRequest" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "7" with name "v33" on message "InitializeSequencerFromLsuPredecessorRequest" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "5" with name "v33" on message "InitializeSequencerFromGenesisStateV2Request" was deleted.""",
      """com/digitalasset/canton/sequencer/api/v30/sequencer_connect_service.proto:Previously present field "5" with name "v33" on message "GetSynchronizerParametersResponse" was deleted.""",
      // Added `sequencer_connection_penalty_config` to `SequencerConnections` for sequencer connections penalty mechanism configuration
      """com/digitalasset/canton/admin/sequencer/v30/sequencer_connection.proto:Previously present field "7" with name "sequencer_connection_penalty_config" on message "SequencerConnections" was deleted.""",
      // Fields added to the opaque, participant-internal ListKnownParties page token; older nodes simply ignore the new fields
      """daml/platform/v1/page_tokens.proto:Previously present field "2" with name "valid_at_event_seq_id" on message "ListPartiesPageTokenPayload" was deleted.""",
      """daml/platform/v1/page_tokens.proto:Previously present field "3" with name "version" on message "ListPartiesPageTokenPayload" was deleted.""",
      """daml/platform/v1/page_tokens.proto:Previously present field "4" with name "participant_id_checksum" on message "ListPartiesPageTokenPayload" was deleted.""",
      // Added `min_stable_duration` field to `SequencerConnectionPoolDelays` for connection stability configuration
      """com/digitalasset/canton/admin/sequencer/v30/sequencer_connection.proto:Previously present field "5" with name "min_stable_duration" on message "SequencerConnectionPoolDelays" was deleted.""",
      // Added `include_onboarding_members` to `TrafficControlStateRequest`; older nodes simply ignore the new field
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_administration_service.proto:Previously present field "4" with name "include_onboarding_members" on message "TrafficControlStateRequest" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_administration_service.proto:Previously present field "5" with name "observation_period_seconds" on message "IndividualThroughputCapConfig" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_administration_service.proto:Previously present field "6" with name "request_type" on message "IndividualThroughputCapConfig" was deleted.""",
    ),
    (3, 7) -> Seq(
      // Added LF-Value(s)
      """com/digitalasset/daml/lf/value.proto:Previously present field "17" with name "uint256" on message "Value" was deleted.""",
      // Added `sequencer_connection_penalty_config` to `SequencerConnections` for sequencer connections penalty mechanism configuration
      """com/digitalasset/canton/admin/sequencer/v30/sequencer_connection.proto:Previously present field "7" with name "sequencer_connection_penalty_config" on message "SequencerConnections" was deleted.""",
      // Added new StaticSynchronizerParameters in v33
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "5" with name "v33" on message "InitializeSequencerFromGenesisStateRequest" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "7" with name "v33" on message "InitializeSequencerFromLsuPredecessorRequest" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_initialization_service.proto:Previously present field "5" with name "v33" on message "InitializeSequencerFromGenesisStateV2Request" was deleted.""",
      """com/digitalasset/canton/sequencer/api/v30/sequencer_connect_service.proto:Previously present field "5" with name "v33" on message "GetSynchronizerParametersResponse" was deleted.""",
      // Daml-LF archive backward compatibility is checked separately
      """<input>:1:1:Previously present file "com/digitalasset/daml/lf/archive/daml_lf.proto" was deleted.""",
      """<input>:1:1:Previously present file "com/digitalasset/daml/lf/archive/daml_lf1.proto" was deleted.""",
      """<input>:1:1:Previously present file "com/digitalasset/daml/lf/archive/daml_lf2.proto" was deleted.""",
      // Fields added to the opaque, participant-internal ListKnownParties page token; older nodes simply ignore the new fields
      """daml/platform/v1/page_tokens.proto:Previously present field "2" with name "valid_at_event_seq_id" on message "ListPartiesPageTokenPayload" was deleted.""",
      """daml/platform/v1/page_tokens.proto:Previously present field "3" with name "version" on message "ListPartiesPageTokenPayload" was deleted.""",
      """daml/platform/v1/page_tokens.proto:Previously present field "4" with name "participant_id_checksum" on message "ListPartiesPageTokenPayload" was deleted.""",
      // Added `synchronizer_id` to allow streaming initialization of sequencers during onboarding or LSUs.
      """com/digitalasset/canton/sequencer/admin/v31/sequencer_administration_service.proto:Previously present field "4" with name "synchronizer_id" on message "OnboardingStateForSequencerV2" was deleted.""",
      // Added `min_stable_duration` field to `SequencerConnectionPoolDelays` for connection stability configuration
      """com/digitalasset/canton/admin/sequencer/v30/sequencer_connection.proto:Previously present field "5" with name "min_stable_duration" on message "SequencerConnectionPoolDelays" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_administration_service.proto:Previously present field "5" with name "observation_period_seconds" on message "IndividualThroughputCapConfig" was deleted.""",
      """com/digitalasset/canton/sequencer/admin/v30/sequencer_administration_service.proto:Previously present field "6" with name "request_type" on message "IndividualThroughputCapConfig" was deleted.""",
    ),
    (3, 8) -> Seq(
    ),
  )

  // Transaction and Node are only used for internal profiling (snapshot.proto), not in production
  private val transactionProtoMovedToSnapshotChanges = Seq(
    """com/digitalasset/daml/lf/transaction.proto:File option "java_outer_classname" changed from "" to "TransactionOuterClass".""",
    """com/digitalasset/daml/lf/transaction.proto:Previously present message "Node" was deleted from file.""",
    """com/digitalasset/daml/lf/transaction.proto:Previously present message "Node.Exercise" was deleted from file.""",
    """com/digitalasset/daml/lf/transaction.proto:Previously present message "Node.Fetch" was deleted from file.""",
    """com/digitalasset/daml/lf/transaction.proto:Previously present message "Node.QueryByKey" was deleted from file.""",
    """com/digitalasset/daml/lf/transaction.proto:Previously present message "Node.Rollback" was deleted from file.""",
    """com/digitalasset/daml/lf/transaction.proto:Previously present message "ThinContractInstance" was deleted from file.""",
    """com/digitalasset/daml/lf/transaction.proto:Previously present message "Transaction" was deleted from file.""",
  )

  // The 3.4 image does not contain these messages
  private def transactionProtoMovedToSnapshot(majorMinor: (Int, Int)): Seq[String] =
    if (Ordering[(Int, Int)].lt(majorMinor, (3, 5))) Seq.empty
    else if (Ordering[(Int, Int)].gteq(majorMinor, (3, 8))) Seq.empty
    else transactionProtoMovedToSnapshotChanges

  // 3.6 and later releases already ship the current google protobuf files
  private def googleProtobufBreakingChanges(majorMinor: (Int, Int)): Seq[String] =
    if (Ordering[(Int, Int)].lt(majorMinor, (3, 6))) breakingChangesInGoogleProtobuf else Seq.empty

  val breakingChangesInGoogleProtobuf = Seq(
    """google/protobuf/descriptor.proto:Previously present field "42" with name "php_generic_services" on message "FileOptions" was deleted.""",
    """google/protobuf/descriptor.proto:Previously present enum value "1" on enum "Utf8Validation" was deleted.""",
    """google/protobuf/descriptor.proto:Previously present field "2" with name "features" on message "FeatureSetEditionDefault" was deleted.""",
    """google/protobuf/api.proto:Previously present field "8" with name "edition" on message "Api" was deleted.""",
    """google/protobuf/api.proto:Previously present field "8" with name "edition" on message "Method" was deleted.""",
    """google/protobuf/descriptor.proto:Previously present enum value "1001" on enum "Edition" was deleted.""",
    """google/protobuf/descriptor.proto:Previously present enum value "1002" on enum "Edition" was deleted.""",
    """google/protobuf/descriptor.proto:Previously present enum value "2147483647" on enum "Edition" was deleted.""",
    """google/protobuf/descriptor.proto:Previously present enum value "900" on enum "Edition" was deleted.""",
    """google/protobuf/descriptor.proto:Previously present enum value "9999" on enum "Edition" was deleted.""",
    """google/protobuf/descriptor.proto:Previously present field "15" with name "option_dependency" on message "FileDescriptorProto" was deleted.""",
    """google/protobuf/descriptor.proto:Previously present field "11" with name "visibility" on message "DescriptorProto" was deleted.""",
    """google/protobuf/descriptor.proto:Previously present field "6" with name "visibility" on message "EnumDescriptorProto" was deleted.""",
    """google/protobuf/descriptor.proto:Previously present reserved name "stream" on message "ServiceDescriptorProto" was deleted.""",
    """google/protobuf/descriptor.proto:Previously present reserved range "[4]" on message "ServiceDescriptorProto" is missing values: [4] were removed.""",
    """google/protobuf/descriptor.proto:Previously present reserved name "php_generic_services" on message "FileOptions" was deleted.""",
    """google/protobuf/descriptor.proto:Previously present reserved range "[42]" on message "FileOptions" is missing values: [42] were removed.""",
    """google/protobuf/descriptor.proto:Previously present field "22" with name "feature_support" on message "FieldOptions" was deleted.""",
    """google/protobuf/descriptor.proto:Previously present field "4" with name "feature_support" on message "EnumValueOptions" was deleted.""",
    """google/protobuf/descriptor.proto:Previously present field "7" with name "enforce_naming_style" on message "FeatureSet" was deleted.""",
    """google/protobuf/descriptor.proto:Previously present field "8" with name "default_symbol_visibility" on message "FeatureSet" was deleted.""",
    """google/protobuf/descriptor.proto:Previously present enum value "3" on enum "Utf8Validation" was deleted.""",
    """google/protobuf/descriptor.proto:Previously present reserved range "[1]" on enum "Utf8Validation" is missing values: [1] were removed.""",
    """google/protobuf/descriptor.proto:Previously present field "4" with name "overridable_features" on message "FeatureSetEditionDefault" was deleted.""",
    """google/protobuf/descriptor.proto:Previously present field "5" with name "fixed_features" on message "FeatureSetEditionDefault" was deleted.""",
    """google/protobuf/descriptor.proto:Previously present reserved name "features" on message "FeatureSetEditionDefault" was deleted.""",
    """google/protobuf/descriptor.proto:Previously present reserved range "[1]" on message "FeatureSetEditionDefault" is missing values: [1] were removed.""",
    """google/protobuf/descriptor.proto:Previously present reserved range "[2]" on message "FeatureSetEditionDefault" is missing values: [2] were removed.""",
    """google/protobuf/descriptor.proto:Previously present field "42" with name "php_generic_services" on message "FileOptions" was deleted.""",
    """google/protobuf/descriptor.proto:Previously present enum value "1" on enum "Utf8Validation" was deleted.""",
    """google/protobuf/descriptor.proto:Previously present field "2" with name "features" on message "FeatureSetEditionDefault" was deleted.""",
  )

  val removalOfPv34Changes = Seq(
    """com/digitalasset/canton/protocol/v30/participant_transaction.proto:Previously present field "1" with name "create" on message "ActionDescription" was deleted.""",
    """com/digitalasset/canton/protocol/v30/participant_transaction.proto:Previously present field "2" with name "exercise" on message "ActionDescription" was deleted.""",
    """com/digitalasset/canton/protocol/v30/participant_transaction.proto:Previously present field "3" with name "fetch" on message "ActionDescription" was deleted.""",
    """com/digitalasset/canton/protocol/v30/participant_transaction.proto:Previously present oneof "description" on message "ActionDescription" was deleted.""",
    """com/digitalasset/canton/protocol/v30/participant_transaction.proto:Previously present field "1" with name "salt" on message "ViewParticipantData" was deleted.""",
    """com/digitalasset/canton/protocol/v30/participant_transaction.proto:Previously present field "2" with name "core_inputs" on message "ViewParticipantData" was deleted.""",
    """com/digitalasset/canton/protocol/v30/participant_transaction.proto:Previously present field "3" with name "created_core" on message "ViewParticipantData" was deleted.""",
    """com/digitalasset/canton/protocol/v30/participant_transaction.proto:Previously present field "4" with name "created_in_subview_archived_in_core" on message "ViewParticipantData" was deleted.""",
    """com/digitalasset/canton/protocol/v30/participant_transaction.proto:Previously present field "5" with name "resolved_keys" on message "ViewParticipantData" was deleted.""",
    """com/digitalasset/canton/protocol/v30/participant_transaction.proto:Previously present field "6" with name "action_description" on message "ViewParticipantData" was deleted.""",
    """com/digitalasset/canton/protocol/v30/participant_transaction.proto:Previously present field "7" with name "rollback_context" on message "ViewParticipantData" was deleted.""",
  )

  // 3.7 and later releases no longer contain the pv=34 messages
  private def removalOfPv34(majorMinor: (Int, Int)): Seq[String] =
    if (Ordering[(Int, Int)].lt(majorMinor, (3, 7))) removalOfPv34Changes else Seq.empty

  private val reassignmentSubmissionTrackingChanges = Seq(
    // reassignment added to the SubmissionTrackingData oneof in 3.8; participant-local storage, older binaries cannot read reassignment entries
    """com/digitalasset/canton/participant/protocol/v30/submission_tracking.proto:Previously present field "2" with name "reassignment" on message "SubmissionTrackingData" was deleted.""",
    // RejectionCause moved to a top-level message shared by transactions and reassignments; the wire format is unchanged
    """com/digitalasset/canton/participant/protocol/v30/submission_tracking.proto:Field "2" with name "rejection_cause" on message "TransactionSubmissionTrackingData" changed type from "com.digitalasset.canton.participant.protocol.v30.TransactionSubmissionTrackingData.RejectionCause" to "com.digitalasset.canton.participant.protocol.v30.RejectionCause".""",
    """com/digitalasset/canton/participant/protocol/v30/submission_tracking.proto:Field "2" with name "rejection_cause" on message "TransactionSubmissionTrackingData" changed type from "com.digitalasset.canton.participant.protocol.v30.RejectionCause" to "com.digitalasset.canton.participant.protocol.v30.TransactionSubmissionTrackingData.RejectionCause".""",
  )

  // Reassignment submission tracking data is added in 3.8
  private def reassignmentSubmissionTracking(majorMinor: (Int, Int)): Seq[String] =
    if (Ordering[(Int, Int)].lt(majorMinor, (3, 8))) reassignmentSubmissionTrackingChanges
    else Seq.empty

  private val maxSequencingTimeTrackingChanges = Seq(
    // Versions before 3.8 do not know max_sequencing_time and ignore it; participant-local storage
    """com/digitalasset/canton/participant/protocol/v30/submission_tracking.proto:Previously present field "5" with name "max_sequencing_time" on message "TransactionSubmissionTrackingData" was deleted."""
  )

  private def maxSequencingTimeTracking(majorMinor: (Int, Int)): Seq[String] =
    if (Ordering[(Int, Int)].lt(majorMinor, (3, 8))) maxSequencingTimeTrackingChanges
    else Seq.empty

  "protobuf" should {

    val current = ReleaseVersion.current

    // Supported versions are >= 3.4.
    // For 3.6.x, this results in List((3, 4), (3, 5))
    val previousSupportedMinors = (4 until current.minor).map(m => (current.major, m)).toList

    // Test against previous patch versions of the current release AND all previously supported minors
    val versionsToTest =
      Option(current)
        .filter(_.patch > 0)
        .map(_.majorMinor)
        .toList ::: previousSupportedMinors

    versionsToTest.foreach { majorMinor =>
      S3Dump.getDumpBaseDirectoriesForVersion(Some(majorMinor), applyVersionCap = true).foreach {
        case (dumpRef, version) =>
          s"be compatible with $version" in {
            val protoImageFile = dumpRef.localDownloadPath / protobufImageFileName

            File.temporaryFile(suffix = protobufImageFileName) {
              protoImageFileWithoutAlphaMessages =>
                ProtobufCompatibilityTest.removeAlphaProtoVersionMessagesFromImage(
                  source = protoImageFile,
                  target = protoImageFileWithoutAlphaMessages,
                )
                // run the compatibility test against the buf image that doesn't contain alpha messages
                val processLogger = new BufferedProcessLogger()
                val _ = runCommandWithLogger(
                  processLogger,
                  "scripts/ci/buf-checks.sh",
                  protoImageFileWithoutAlphaMessages.toJava.getAbsolutePath,
                )
                val errorOutput =
                  processLogger.outputLines().map(_.replaceAll(raw".proto:\d+:\d+:", ".proto:"))

                val acceptedBreakingChanges =
                  acceptedBreakingChangesByVersion.getOrElse(
                    majorMinor,
                    Nil,
                  ) ++ googleProtobufBreakingChanges(majorMinor) ++ removalOfPv34(majorMinor) ++
                    transactionProtoMovedToSnapshot(majorMinor) ++
                    reassignmentSubmissionTracking(majorMinor) ++ maxSequencingTimeTracking(
                      majorMinor
                    )

                val unacceptableBreakages = errorOutput.filter(!acceptedBreakingChanges.contains(_))
                if (unacceptableBreakages.nonEmpty) {
                  fail(
                    s"""Detected a backwards breaking change in a protobuf file.
                   |Check with release owners whether this breaking change is acceptable or not.
                   |If it IS acceptable, add the entire line (removing the line number + column) to `acceptedBreaking` in this test.
                   |
                   |Breaking changes:
                   |${unacceptableBreakages.mkString("\n")}
                   |""".stripMargin
                  )
                }

                val superfluousExceptions = acceptedBreakingChanges.filter(!errorOutput.contains(_))
                if (superfluousExceptions.nonEmpty) {
                  fail(
                    s"""Some exceptions in `acceptedBreakingChanges` are not valid anymore. Remove them from the list.
                   |
                   |${superfluousExceptions.mkString("\n")}""".stripMargin
                  )
                }
            }
            succeed
          }
      }
    }
  }
}
