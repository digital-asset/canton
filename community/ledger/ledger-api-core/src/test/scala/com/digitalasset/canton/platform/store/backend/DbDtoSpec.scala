// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.store.backend

import com.digitalasset.canton.data.Offset
import com.digitalasset.canton.platform.Party
import com.digitalasset.canton.platform.store.backend.DbDto.IdFilter
import com.digitalasset.canton.platform.store.interning.{
  InternalIdLookup,
  MockStringInterning,
  StringInternalizingBuilderDomainForIndexing,
  StringInternalizingBuilderForIndexing,
}
import com.digitalasset.canton.protocol.TestUpdateId
import com.digitalasset.canton.topology.SynchronizerId
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.daml.lf.data.Ref
import com.digitalasset.daml.lf.data.Ref.{
  ChoiceName,
  Identifier,
  NameTypeConRef,
  PackageId,
  ParticipantId,
  UserId,
}
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import scala.collection.mutable
import scala.concurrent.Future
import scala.util.chaining.scalaUtilChainingOps

class DbDtoSpec extends AnyWordSpec with Matchers {

  import StorageBackendTestValues.*

  implicit private val DbDtoEqual: org.scalactic.Equality[DbDto] = ScalatestEqualityHelpers.DbDtoEq
  implicit val noOpBuilder: StringInternalizingBuilderForIndexing =
    new MockStringInterning().internalizingBuilderForIndexing

  val updateId = TestUpdateId("mock_hash")
  val updateIdByteArray = updateId.toProtoPrimitive.toByteArray

  "DbDto.createDbDtos" should {
    "populate correct DbDtos" in {
      DbDto
        .createDbDtos(
          event_offset = 1,
          update_id = updateIdByteArray,
          workflow_id = Some("w"),
          command_id = Some("c"),
          submitters = Some(Set(someParty)),
          record_time = 2,
          synchronizer_id = someSynchronizerId,
          trace_context = serializableTraceContext,
          external_transaction_hash = Some(someExternalTransactionHashBinary),
          traffic_cost = Some(1513L),
          event_sequential_id = 3,
          node_id = 4,
          additional_witnesses = Set(someParty2),
          representative_package_id = someRepresentativePackageId,
          notPersistedContractId = hashCid("1"),
          internal_contract_id = 3,
          create_key_hash = Some("hash"),
          notPersistedContractKey = Some(someContractKey),
        )(
          stakeholders = Set(someParty3, someParty4),
          template_id = someTemplateId,
        )
        .toList should contain theSameElementsInOrderAs List(
        DbDto.EventActivate(
          event_offset = 1,
          update_id = updateIdByteArray,
          workflow_id = Some("w"),
          command_id = Some("c"),
          submitters = Some(Set(someParty)),
          record_time = 2,
          synchronizer_id = someSynchronizerId,
          trace_context = serializableTraceContext,
          external_transaction_hash = Some(someExternalTransactionHashBinary),
          traffic_cost = Some(1513L),
          event_type = PersistentEventType.Create.asInt,
          event_sequential_id = 3,
          node_id = 4,
          additional_witnesses = Some(Set(someParty2)),
          source_synchronizer_id = None,
          reassignment_counter = None,
          reassignment_id = None,
          representative_package_id = someRepresentativePackageId,
          participant_event_category = None,
          notPersistedContractId = hashCid("1"),
          internal_contract_id = 3,
          create_key_hash = Some("hash"),
          notPersistedContractKey = Some(someContractKey),
          builder = noOpBuilder,
        ),
        DbDto.IdFilterActivateStakeholder(
          IdFilter(
            event_sequential_id = 3,
            template_id = someTemplateId,
            party_id = someParty3,
            first_per_sequential_id = true,
            builder = noOpBuilder,
          )
        ),
        DbDto.IdFilterActivateStakeholder(
          IdFilter(
            event_sequential_id = 3,
            template_id = someTemplateId,
            party_id = someParty4,
            first_per_sequential_id = false,
            builder = noOpBuilder,
          )
        ),
        DbDto.IdFilterActivateWitness(
          IdFilter(
            event_sequential_id = 3,
            template_id = someTemplateId,
            party_id = someParty2,
            first_per_sequential_id = true,
            builder = noOpBuilder,
          )
        ),
      )
    }
  }

  "DbDto.assignDbDtos" should {
    "populate correct DbDtos" in {
      DbDto
        .assignDbDtos(
          event_offset = 1,
          update_id = updateIdByteArray,
          workflow_id = Some("w"),
          command_id = Some("c"),
          submitter = Some(someParty),
          record_time = 2,
          synchronizer_id = someSynchronizerId,
          trace_context = serializableTraceContext,
          traffic_cost = Some(1513L),
          event_sequential_id = 3,
          node_id = 4,
          source_synchronizer_id = someSynchronizerId2,
          reassignment_counter = 19,
          reassignment_id = Array(1, 2),
          representative_package_id = someRepresentativePackageId,
          notPersistedContractId = hashCid("1"),
          internal_contract_id = 3,
          create_key_hash = Some("abc"),
          notPersistedContractKey = Some(someContractKey),
        )(
          stakeholders = someParties("party3", "party4"),
          template_id = someTemplateId,
        )
        .toList should contain theSameElementsInOrderAs List(
        DbDto.EventActivate(
          event_offset = 1,
          update_id = updateIdByteArray,
          workflow_id = Some("w"),
          command_id = Some("c"),
          submitters = Some(Set(someParty)),
          record_time = 2,
          synchronizer_id = someSynchronizerId,
          trace_context = serializableTraceContext,
          external_transaction_hash = None,
          traffic_cost = Some(1513L),
          event_type = PersistentEventType.Assign.asInt,
          event_sequential_id = 3,
          node_id = 4,
          additional_witnesses = None,
          source_synchronizer_id = Some(someSynchronizerId2),
          reassignment_counter = Some(19),
          reassignment_id = Some(Array(1, 2)),
          representative_package_id = someRepresentativePackageId,
          participant_event_category = None,
          notPersistedContractId = hashCid("1"),
          internal_contract_id = 3,
          create_key_hash = Some("abc"),
          notPersistedContractKey = Some(someContractKey),
          builder = noOpBuilder,
        ),
        DbDto.IdFilterActivateStakeholder(
          IdFilter(
            event_sequential_id = 3,
            template_id = someTemplateId,
            party_id = someParty3,
            first_per_sequential_id = true,
            builder = noOpBuilder,
          )
        ),
        DbDto.IdFilterActivateStakeholder(
          IdFilter(
            event_sequential_id = 3,
            template_id = someTemplateId,
            party_id = someParty4,
            first_per_sequential_id = false,
            builder = noOpBuilder,
          )
        ),
      )
    }
  }

  "DbDto.addedEventDbDtos" should {
    "populate correct DbDtos" in {
      DbDto
        .addedEventDbDtos(
          event_offset = 1,
          update_id = updateIdByteArray,
          workflow_id = Some("w"),
          record_time = 2,
          synchronizer_id = someSynchronizerId,
          trace_context = serializableTraceContext,
          event_sequential_id = 3,
          node_id = 4,
          reassignment_counter = 19,
          representative_package_id = someRepresentativePackageId,
          participant_event_category = 2,
          notPersistedContractId = hashCid("1"),
          internal_contract_id = 3,
          create_key_hash = Some("abc"),
          notPersistedContractKey = Some(someContractKey),
        )(
          party_ids = someParties("party3", "party4"),
          template_id = someTemplateId,
        )
        .toList should contain theSameElementsInOrderAs List(
        DbDto.EventActivate(
          event_offset = 1,
          update_id = updateIdByteArray,
          workflow_id = Some("w"),
          command_id = None,
          submitters = None,
          record_time = 2,
          synchronizer_id = someSynchronizerId,
          trace_context = serializableTraceContext,
          external_transaction_hash = None,
          traffic_cost = None,
          event_type = PersistentEventType.Add.asInt,
          event_sequential_id = 3,
          node_id = 4,
          additional_witnesses = None,
          source_synchronizer_id = None,
          reassignment_counter = Some(19),
          reassignment_id = None,
          representative_package_id = someRepresentativePackageId,
          participant_event_category = Some(2),
          notPersistedContractId = hashCid("1"),
          internal_contract_id = 3,
          create_key_hash = Some("abc"),
          notPersistedContractKey = Some(someContractKey),
          builder = noOpBuilder,
        ),
        DbDto.IdFilterActivateStakeholder(
          IdFilter(
            event_sequential_id = 3,
            template_id = someTemplateId,
            party_id = someParty3,
            first_per_sequential_id = true,
            builder = noOpBuilder,
          )
        ),
        DbDto.IdFilterActivateStakeholder(
          IdFilter(
            event_sequential_id = 3,
            template_id = someTemplateId,
            party_id = someParty4,
            first_per_sequential_id = false,
            builder = noOpBuilder,
          )
        ),
      )
    }
  }

  "DbDto.consumingExerciseDbDtos" should {
    "populate correct DbDtos" in {
      DbDto
        .consumingExerciseDbDtos(
          event_offset = 1,
          update_id = updateIdByteArray,
          workflow_id = Some("w"),
          command_id = Some("c"),
          submitters = Some(Set(someParty)),
          record_time = 2,
          synchronizer_id = someSynchronizerId,
          trace_context = serializableTraceContext,
          external_transaction_hash = Some(someExternalTransactionHashBinary),
          traffic_cost = Some(1513L),
          event_sequential_id = 3,
          node_id = 4,
          deactivated_event_sequential_id = Some(10),
          additional_witnesses = Set(someParty2),
          exercise_choice = someChoice,
          exercise_choice_interface_id = Some(someInterfaceId),
          exercise_argument = Array(1, 2, 3),
          exercise_result = Some(Array(1, 2, 3, 4)),
          exercise_actors = Set(someParty5),
          exercise_last_descendant_node_id = 10,
          exercise_argument_compression = Some(1),
          exercise_result_compression = Some(2),
          contract_id = hashCid("23"),
          internal_contract_id = Some(3),
          template_id = someTemplateId,
          package_id = somePackageId,
          stakeholders = someParties("1", "2", "3"),
          ledger_effective_time = 13,
          notPersistedContractKey = Some(someContractKey),
        )
        .toList should contain theSameElementsInOrderAs List(
        DbDto.EventDeactivate(
          event_offset = 1,
          update_id = updateIdByteArray,
          workflow_id = Some("w"),
          command_id = Some("c"),
          submitters = Some(Set(someParty)),
          record_time = 2,
          synchronizer_id = someSynchronizerId,
          trace_context = serializableTraceContext,
          external_transaction_hash = Some(someExternalTransactionHashBinary),
          traffic_cost = Some(1513L),
          event_type = PersistentEventType.ConsumingExercise.asInt,
          event_sequential_id = 3,
          node_id = 4,
          deactivated_event_sequential_id = Some(10),
          additional_witnesses = Some(Set(someParty2)),
          exercise_choice = Some(someChoice),
          exercise_choice_interface_id = Some(someInterfaceId),
          exercise_argument = Some(Array(1, 2, 3)),
          exercise_result = Some(Array(1, 2, 3, 4)),
          exercise_actors = Some(Set(someParty5)),
          exercise_last_descendant_node_id = Some(10),
          exercise_argument_compression = Some(1),
          exercise_result_compression = Some(2),
          reassignment_id = None,
          assignment_exclusivity = None,
          target_synchronizer_id = None,
          reassignment_counter = None,
          participant_event_category = None,
          contract_id = hashCid("23"),
          internal_contract_id = Some(3),
          template_id = someTemplateId,
          package_id = somePackageId,
          stakeholders = someParties("1", "2", "3"),
          ledger_effective_time = Some(13),
          notPersistedContractKey = Some(someContractKey),
          builder = noOpBuilder,
        ),
        DbDto.IdFilterDeactivateStakeholder(
          IdFilter(
            event_sequential_id = 3,
            template_id = someTemplateId,
            party_id = Ref.Party.assertFromString("1"),
            first_per_sequential_id = true,
            builder = noOpBuilder,
          )
        ),
        DbDto.IdFilterDeactivateStakeholder(
          IdFilter(
            event_sequential_id = 3,
            template_id = someTemplateId,
            party_id = Ref.Party.assertFromString("2"),
            first_per_sequential_id = false,
            builder = noOpBuilder,
          )
        ),
        DbDto.IdFilterDeactivateStakeholder(
          IdFilter(
            event_sequential_id = 3,
            template_id = someTemplateId,
            party_id = Ref.Party.assertFromString("3"),
            first_per_sequential_id = false,
            builder = noOpBuilder,
          )
        ),
        DbDto.IdFilterDeactivateWitness(
          IdFilter(
            event_sequential_id = 3,
            template_id = someTemplateId,
            party_id = someParty2,
            first_per_sequential_id = true,
            builder = noOpBuilder,
          )
        ),
      )
    }
  }

  "DbDto.unassignDbDtos" should {
    "populate correct DbDtos" in {
      DbDto
        .unassignDbDtos(
          event_offset = 1,
          update_id = updateIdByteArray,
          workflow_id = Some("w"),
          command_id = Some("c"),
          submitter = Some(someParty),
          record_time = 2,
          synchronizer_id = someSynchronizerId,
          trace_context = serializableTraceContext,
          traffic_cost = Some(1513L),
          event_sequential_id = 3,
          node_id = 4,
          deactivated_event_sequential_id = Some(10),
          reassignment_id = Array(2, 3, 4),
          assignment_exclusivity = Some(10),
          target_synchronizer_id = someSynchronizerId2,
          reassignment_counter = 234,
          contract_id = hashCid("23"),
          internal_contract_id = Some(3),
          template_id = someTemplateId,
          package_id = somePackageId,
          stakeholders = someParties("1", "2", "3"),
          notPersistedContractKey = Some(someContractKey),
        )
        .toList should contain theSameElementsInOrderAs List(
        DbDto.EventDeactivate(
          event_offset = 1,
          update_id = updateIdByteArray,
          workflow_id = Some("w"),
          command_id = Some("c"),
          submitters = Some(Set(someParty)),
          record_time = 2,
          synchronizer_id = someSynchronizerId,
          trace_context = serializableTraceContext,
          external_transaction_hash = None,
          traffic_cost = Some(1513L),
          event_type = PersistentEventType.Unassign.asInt,
          event_sequential_id = 3,
          node_id = 4,
          deactivated_event_sequential_id = Some(10),
          additional_witnesses = None,
          exercise_choice = None,
          exercise_choice_interface_id = None,
          exercise_argument = None,
          exercise_result = None,
          exercise_actors = None,
          exercise_last_descendant_node_id = None,
          exercise_argument_compression = None,
          exercise_result_compression = None,
          reassignment_id = Some(Array(2, 3, 4)),
          assignment_exclusivity = Some(10),
          target_synchronizer_id = Some(someSynchronizerId2),
          reassignment_counter = Some(234),
          participant_event_category = None,
          contract_id = hashCid("23"),
          internal_contract_id = Some(3),
          template_id = someTemplateId,
          package_id = somePackageId,
          stakeholders = someParties("1", "2", "3"),
          ledger_effective_time = None,
          notPersistedContractKey = Some(someContractKey),
          builder = noOpBuilder,
        ),
        DbDto.IdFilterDeactivateStakeholder(
          IdFilter(
            event_sequential_id = 3,
            template_id = someTemplateId,
            party_id = Ref.Party.assertFromString("1"),
            first_per_sequential_id = true,
            builder = noOpBuilder,
          )
        ),
        DbDto.IdFilterDeactivateStakeholder(
          IdFilter(
            event_sequential_id = 3,
            template_id = someTemplateId,
            party_id = Ref.Party.assertFromString("2"),
            first_per_sequential_id = false,
            builder = noOpBuilder,
          )
        ),
        DbDto.IdFilterDeactivateStakeholder(
          IdFilter(
            event_sequential_id = 3,
            template_id = someTemplateId,
            party_id = Ref.Party.assertFromString("3"),
            first_per_sequential_id = false,
            builder = noOpBuilder,
          )
        ),
      )
    }
  }

  "DbDto.removedEventDbDtos" should {
    "populate correct DbDtos" in {
      DbDto
        .removedEventDbDtos(
          event_offset = 1,
          update_id = updateIdByteArray,
          workflow_id = Some("w"),
          record_time = 2,
          synchronizer_id = someSynchronizerId,
          trace_context = serializableTraceContext,
          event_sequential_id = 3,
          node_id = 4,
          deactivated_event_sequential_id = Some(10),
          exercise_actors = Some(someParties("1", "2")),
          reassignment_counter = 234,
          participant_event_category = 3,
          contract_id = hashCid("23"),
          internal_contract_id = Some(3),
          template_id = someTemplateId,
          package_id = somePackageId,
          stakeholders = someParties("1", "2", "3"),
          notPersistedContractKey = Some(someContractKey),
        )
        .toList should contain theSameElementsInOrderAs List(
        DbDto.EventDeactivate(
          event_offset = 1,
          update_id = updateIdByteArray,
          workflow_id = Some("w"),
          command_id = None,
          submitters = None,
          record_time = 2,
          synchronizer_id = someSynchronizerId,
          trace_context = serializableTraceContext,
          external_transaction_hash = None,
          traffic_cost = None,
          event_type = PersistentEventType.Remove.asInt,
          event_sequential_id = 3,
          node_id = 4,
          deactivated_event_sequential_id = Some(10),
          additional_witnesses = None,
          exercise_choice = None,
          exercise_choice_interface_id = None,
          exercise_argument = None,
          exercise_result = None,
          exercise_actors = Some(someParties("1", "2")),
          exercise_last_descendant_node_id = None,
          exercise_argument_compression = None,
          exercise_result_compression = None,
          reassignment_id = None,
          assignment_exclusivity = None,
          target_synchronizer_id = None,
          reassignment_counter = Some(234),
          participant_event_category = Some(3),
          contract_id = hashCid("23"),
          internal_contract_id = Some(3),
          template_id = someTemplateId,
          package_id = somePackageId,
          stakeholders = someParties("1", "2", "3"),
          ledger_effective_time = None,
          notPersistedContractKey = Some(someContractKey),
          builder = noOpBuilder,
        ),
        DbDto.IdFilterDeactivateStakeholder(
          IdFilter(
            event_sequential_id = 3,
            template_id = someTemplateId,
            party_id = Ref.Party.assertFromString("1"),
            first_per_sequential_id = true,
            builder = noOpBuilder,
          )
        ),
        DbDto.IdFilterDeactivateStakeholder(
          IdFilter(
            event_sequential_id = 3,
            template_id = someTemplateId,
            party_id = Ref.Party.assertFromString("2"),
            first_per_sequential_id = false,
            builder = noOpBuilder,
          )
        ),
        DbDto.IdFilterDeactivateStakeholder(
          IdFilter(
            event_sequential_id = 3,
            template_id = someTemplateId,
            party_id = Ref.Party.assertFromString("3"),
            first_per_sequential_id = false,
            builder = noOpBuilder,
          )
        ),
      )
    }
  }

  "DbDto.witnessedExercisedDbDtos" should {
    "populate correct DbDtos for witnessed consuming exercise" in {
      DbDto
        .witnessedExercisedDbDtos(
          event_offset = 1,
          update_id = updateIdByteArray,
          workflow_id = Some("w"),
          command_id = Some("c"),
          submitters = Some(Set(someParty)),
          record_time = 2,
          synchronizer_id = someSynchronizerId,
          trace_context = serializableTraceContext,
          external_transaction_hash = Some(someExternalTransactionHashBinary),
          event_sequential_id = 3,
          node_id = 4,
          additional_witnesses = Set(someParty2),
          consuming = true,
          exercise_choice = someChoice,
          exercise_choice_interface_id = Some(someInterfaceId),
          exercise_argument = Array(1, 2, 3),
          exercise_result = Some(Array(1, 2, 3, 4)),
          exercise_actors = Set(someParty5),
          exercise_last_descendant_node_id = 10,
          exercise_argument_compression = Some(1),
          exercise_result_compression = Some(2),
          contract_id = hashCid("23"),
          internal_contract_id = Some(3),
          template_id = someTemplateId,
          package_id = somePackageId,
          ledger_effective_time = 13,
          traffic_cost = Some(186L),
        )
        .toList should contain theSameElementsInOrderAs List(
        DbDto.EventVariousWitnessed(
          event_offset = 1,
          update_id = updateIdByteArray,
          workflow_id = Some("w"),
          command_id = Some("c"),
          submitters = Some(Set(someParty)),
          record_time = 2,
          synchronizer_id = someSynchronizerId,
          trace_context = serializableTraceContext,
          external_transaction_hash = Some(someExternalTransactionHashBinary),
          event_type = PersistentEventType.WitnessedConsumingExercise.asInt,
          event_sequential_id = 3,
          node_id = 4,
          additional_witnesses = Set(someParty2),
          consuming = Some(true),
          exercise_choice = Some(someChoice),
          exercise_choice_interface_id = Some(someInterfaceId),
          exercise_argument = Some(Array(1, 2, 3)),
          exercise_result = Some(Array(1, 2, 3, 4)),
          exercise_actors = Some(Set(someParty5)),
          exercise_last_descendant_node_id = Some(10),
          exercise_argument_compression = Some(1),
          exercise_result_compression = Some(2),
          representative_package_id = None,
          contract_id = Some(hashCid("23")),
          internal_contract_id = Some(3),
          template_id = Some(someTemplateId),
          package_id = Some(somePackageId),
          ledger_effective_time = Some(13),
          traffic_cost = Some(186L),
          builder = noOpBuilder,
        ),
        DbDto.IdFilterVariousWitness(
          IdFilter(
            event_sequential_id = 3,
            template_id = someTemplateId,
            party_id = someParty2,
            first_per_sequential_id = true,
            builder = noOpBuilder,
          )
        ),
      )
    }
  }

  "DbDto.witnessedExercisedDbDtos" should {
    "populate correct DbDtos for witnessed non consuming exercise" in {
      DbDto
        .witnessedExercisedDbDtos(
          event_offset = 1,
          update_id = updateIdByteArray,
          workflow_id = Some("w"),
          command_id = Some("c"),
          submitters = Some(Set(someParty)),
          record_time = 2,
          synchronizer_id = someSynchronizerId,
          trace_context = serializableTraceContext,
          external_transaction_hash = Some(someExternalTransactionHashBinary),
          event_sequential_id = 3,
          node_id = 4,
          additional_witnesses = Set(someParty2),
          consuming = false,
          exercise_choice = someChoice,
          exercise_choice_interface_id = Some(someInterfaceId),
          exercise_argument = Array(1, 2, 3),
          exercise_result = Some(Array(1, 2, 3, 4)),
          exercise_actors = Set(someParty5),
          exercise_last_descendant_node_id = 10,
          exercise_argument_compression = Some(1),
          exercise_result_compression = Some(2),
          contract_id = hashCid("23"),
          internal_contract_id = Some(3),
          template_id = someTemplateId,
          package_id = somePackageId,
          ledger_effective_time = 13,
          traffic_cost = Some(186L),
        )
        .toList should contain theSameElementsInOrderAs List(
        DbDto.EventVariousWitnessed(
          event_offset = 1,
          update_id = updateIdByteArray,
          workflow_id = Some("w"),
          command_id = Some("c"),
          submitters = Some(Set(someParty)),
          record_time = 2,
          synchronizer_id = someSynchronizerId,
          trace_context = serializableTraceContext,
          external_transaction_hash = Some(someExternalTransactionHashBinary),
          event_type = PersistentEventType.NonConsumingExercise.asInt,
          event_sequential_id = 3,
          node_id = 4,
          additional_witnesses = Set(someParty2),
          consuming = Some(false),
          exercise_choice = Some(someChoice),
          exercise_choice_interface_id = Some(someInterfaceId),
          exercise_argument = Some(Array(1, 2, 3)),
          exercise_result = Some(Array(1, 2, 3, 4)),
          exercise_actors = Some(Set(someParty5)),
          exercise_last_descendant_node_id = Some(10),
          exercise_argument_compression = Some(1),
          exercise_result_compression = Some(2),
          representative_package_id = None,
          contract_id = Some(hashCid("23")),
          internal_contract_id = Some(3),
          template_id = Some(someTemplateId),
          package_id = Some(somePackageId),
          ledger_effective_time = Some(13),
          traffic_cost = Some(186L),
          builder = noOpBuilder,
        ),
        DbDto.IdFilterVariousWitness(
          IdFilter(
            event_sequential_id = 3,
            template_id = someTemplateId,
            party_id = someParty2,
            first_per_sequential_id = true,
            builder = noOpBuilder,
          )
        ),
      )
    }
  }

  "DbDto.witnessedCreateDbDtos" should {
    "populate correct DbDtos" in {
      DbDto
        .witnessedCreateDbDtos(
          event_offset = 1,
          update_id = updateIdByteArray,
          workflow_id = Some("w"),
          command_id = Some("c"),
          submitters = Some(Set(someParty)),
          record_time = 2,
          synchronizer_id = someSynchronizerId,
          trace_context = serializableTraceContext,
          external_transaction_hash = Some(someExternalTransactionHashBinary),
          event_sequential_id = 3,
          node_id = 4,
          additional_witnesses = Set(someParty2),
          representative_package_id = someRepresentativePackageId,
          internal_contract_id = 3,
          traffic_cost = Some(186L),
        )(template_id = someTemplateId)
        .toList should contain theSameElementsInOrderAs List(
        DbDto.EventVariousWitnessed(
          event_offset = 1,
          update_id = updateIdByteArray,
          workflow_id = Some("w"),
          command_id = Some("c"),
          submitters = Some(Set(someParty)),
          record_time = 2,
          synchronizer_id = someSynchronizerId,
          trace_context = serializableTraceContext,
          external_transaction_hash = Some(someExternalTransactionHashBinary),
          event_type = PersistentEventType.WitnessedCreate.asInt,
          event_sequential_id = 3,
          node_id = 4,
          additional_witnesses = Set(someParty2),
          consuming = None,
          exercise_choice = None,
          exercise_choice_interface_id = None,
          exercise_argument = None,
          exercise_result = None,
          exercise_actors = None,
          exercise_last_descendant_node_id = None,
          exercise_argument_compression = None,
          exercise_result_compression = None,
          representative_package_id = Some(someRepresentativePackageId),
          contract_id = None,
          internal_contract_id = Some(3),
          template_id = None,
          package_id = None,
          ledger_effective_time = None,
          traffic_cost = Some(186L),
          builder = noOpBuilder,
        ),
        DbDto.IdFilterVariousWitness(
          IdFilter(
            event_sequential_id = 3,
            template_id = someTemplateId,
            party_id = someParty2,
            first_per_sequential_id = true,
            builder = noOpBuilder,
          )
        ),
      )
    }
  }

  "DbDto.provideStrings" should {
    import StorageBackendTestValues.*

    class TestBuilder extends StringInternalizingBuilderForIndexing {
      val templates: mutable.Builder[String, List[String]] = List.newBuilder[String]
      override def templateId: StringInternalizingBuilderDomainForIndexing[NameTypeConRef] =
        TestStringInternalizingBuilderDomain(_.toString.pipe(templates.addOne))

      val packages: mutable.Builder[String, List[String]] = List.newBuilder[String]
      override def packageId: StringInternalizingBuilderDomainForIndexing[PackageId] =
        TestStringInternalizingBuilderDomain(_.toString.pipe(packages.addOne))

      val parties: mutable.Builder[String, List[String]] = List.newBuilder[String]
      override def party: StringInternalizingBuilderDomainForIndexing[Party] =
        TestStringInternalizingBuilderDomain(_.toString.pipe(parties.addOne))

      val syncs: mutable.Builder[String, List[String]] = List.newBuilder[String]
      override def synchronizerId: StringInternalizingBuilderDomainForIndexing[SynchronizerId] =
        TestStringInternalizingBuilderDomain(_.toProtoPrimitive.pipe(syncs.addOne))

      val users: mutable.Builder[String, List[String]] = List.newBuilder[String]
      override def userId: StringInternalizingBuilderDomainForIndexing[UserId] =
        TestStringInternalizingBuilderDomain(_.toString.pipe(users.addOne))

      val ps: mutable.Builder[String, List[String]] = List.newBuilder[String]
      override def participantId: StringInternalizingBuilderDomainForIndexing[ParticipantId] =
        TestStringInternalizingBuilderDomain(_.toString.pipe(ps.addOne))

      val choices: mutable.Builder[String, List[String]] = List.newBuilder[String]
      override def choiceName: StringInternalizingBuilderDomainForIndexing[ChoiceName] =
        TestStringInternalizingBuilderDomain(_.toString.pipe(choices.addOne))

      val interfaces: mutable.Builder[String, List[String]] = List.newBuilder[String]
      override def interfaceId: StringInternalizingBuilderDomainForIndexing[Identifier] =
        TestStringInternalizingBuilderDomain(_.toString.pipe(interfaces.addOne))

      override def internNewRawStringsForIndexing(
          recentlyInternedNewRawStrings: collection.Map[String, Int]
      ): (Iterable[(Int, String)], Int) =
        throw new UnsupportedOperationException()

      override def resolve(implicit
          traceContext: TraceContext
      ): Future[InternalIdLookup] =
        throw new UnsupportedOperationException()
    }

    case class TestStringInternalizingBuilderDomain[T](f: T => Unit)
        extends StringInternalizingBuilderDomainForIndexing[T] {
      override def add(t: T): Unit = f(t)
      override def lookup(t: T): Int = 0
    }

    "provide correct strings for interning for create" in {
      val testBuilder = new TestBuilder
      dtosCreate()()(testBuilder).headOption.value.provideStrings()
      testBuilder.parties.result().toSet shouldBe Set(
        "submitter1",
        "submitter2",
        "witness1",
        "witness2",
      )
      testBuilder.templates.result().toSet shouldBe Set()
      testBuilder.packages.result().toSet shouldBe Set("representativepackage")
      testBuilder.syncs.result().toSet shouldBe Set("x::sourcesynchronizer")
      testBuilder.users.result().toSet shouldBe Set()
      testBuilder.ps.result().toSet shouldBe Set()
      testBuilder.choices.result().toSet shouldBe Set()
      testBuilder.interfaces.result().toSet shouldBe Set()
    }

    "provide correct strings for interning for assign" in {
      val testBuilder = new TestBuilder
      dtosAssign()()(testBuilder).headOption.value.provideStrings()
      testBuilder.parties.result().toSet shouldBe Set("submitter1")
      testBuilder.templates.result().toSet shouldBe Set()
      testBuilder.packages.result().toSet shouldBe Set("representativepackage")
      testBuilder.syncs.result().toSet shouldBe Set(
        "x::sourcesynchronizer",
        "x::targetsynchronizer",
      )
      testBuilder.users.result().toSet shouldBe Set()
      testBuilder.ps.result().toSet shouldBe Set()
      testBuilder.choices.result().toSet shouldBe Set()
      testBuilder.interfaces.result().toSet shouldBe Set()
    }

    "provide correct strings for interning for consuming exercise" in {
      val testBuilder = new TestBuilder
      dtosConsumingExercise()(testBuilder).headOption.value.provideStrings()
      testBuilder.parties.result().toSet shouldBe Set(
        "submitter1",
        "submitter2",
        "witness1",
        "witness2",
        "actor1",
        "actor2",
        "stakeholder1",
        "stakeholder2",
      )
      testBuilder.templates.result().toSet shouldBe Set("#tem:pl:ate")
      testBuilder.packages.result().toSet shouldBe Set("package")
      testBuilder.syncs.result().toSet shouldBe Set("x::sourcesynchronizer")
      testBuilder.users.result().toSet shouldBe Set()
      testBuilder.ps.result().toSet shouldBe Set()
      testBuilder.choices.result().toSet shouldBe Set("choice")
      testBuilder.interfaces.result().toSet shouldBe Set("in:ter:face")
    }

    "provide correct strings for interning for unassign" in {
      val testBuilder = new TestBuilder
      dtosUnassign()(testBuilder).headOption.value.provideStrings()
      testBuilder.parties.result().toSet shouldBe Set("submitter1", "stakeholder1", "stakeholder2")
      testBuilder.templates.result().toSet shouldBe Set("#tem:pl:ate")
      testBuilder.packages.result().toSet shouldBe Set("package")
      testBuilder.syncs.result().toSet shouldBe Set(
        "x::sourcesynchronizer",
        "x::targetsynchronizer",
      )
      testBuilder.users.result().toSet shouldBe Set()
      testBuilder.ps.result().toSet shouldBe Set()
      testBuilder.choices.result().toSet shouldBe Set()
      testBuilder.interfaces.result().toSet shouldBe Set()
    }

    "provide correct strings for interning for added participant event" in {
      val testBuilder = new TestBuilder
      dtosAdd()()(testBuilder).headOption.value.provideStrings()
      testBuilder.parties.result().toSet shouldBe Set()
      testBuilder.templates.result().toSet shouldBe Set()
      testBuilder.packages.result().toSet shouldBe Set("representativepackage")
      testBuilder.syncs.result().toSet shouldBe Set("x::sourcesynchronizer")
      testBuilder.users.result().toSet shouldBe Set()
      testBuilder.ps.result().toSet shouldBe Set()
      testBuilder.choices.result().toSet shouldBe Set()
      testBuilder.interfaces.result().toSet shouldBe Set()
    }

    "provide correct strings for interning for removed participant event" in {
      val testBuilder = new TestBuilder
      dtosRemove()(testBuilder).headOption.value.provideStrings()
      testBuilder.parties.result().toSet shouldBe Set("stakeholder1", "stakeholder2")
      testBuilder.templates.result().toSet shouldBe Set("#tem:pl:ate")
      testBuilder.packages.result().toSet shouldBe Set("package")
      testBuilder.syncs.result().toSet shouldBe Set("x::sourcesynchronizer")
      testBuilder.users.result().toSet shouldBe Set()
      testBuilder.ps.result().toSet shouldBe Set()
      testBuilder.choices.result().toSet shouldBe Set()
      testBuilder.interfaces.result().toSet shouldBe Set()
    }

    "provide correct strings for interning for witnessed create" in {
      val testBuilder = new TestBuilder
      dtosWitnessedCreate()()(testBuilder).headOption.value.provideStrings()
      testBuilder.parties.result().toSet shouldBe Set(
        "submitter1",
        "submitter2",
        "witness1",
        "witness2",
      )
      testBuilder.templates.result().toSet shouldBe Set()
      testBuilder.packages.result().toSet shouldBe Set("representativepackage")
      testBuilder.syncs.result().toSet shouldBe Set("x::sourcesynchronizer")
      testBuilder.users.result().toSet shouldBe Set()
      testBuilder.ps.result().toSet shouldBe Set()
      testBuilder.choices.result().toSet shouldBe Set()
      testBuilder.interfaces.result().toSet shouldBe Set()
    }

    "provide correct strings for interning for witnessed exercised" in {
      val testBuilder = new TestBuilder
      dtosWitnessedExercised()(testBuilder).headOption.value.provideStrings()
      testBuilder.parties.result().toSet shouldBe Set(
        "submitter1",
        "submitter2",
        "witness1",
        "witness2",
        "actor1",
        "actor2",
      )
      testBuilder.templates.result().toSet shouldBe Set("#tem:pl:ate")
      testBuilder.packages.result().toSet shouldBe Set("package")
      testBuilder.syncs.result().toSet shouldBe Set("x::sourcesynchronizer")
      testBuilder.users.result().toSet shouldBe Set()
      testBuilder.ps.result().toSet shouldBe Set()
      testBuilder.choices.result().toSet shouldBe Set("choice")
      testBuilder.interfaces.result().toSet shouldBe Set("in:ter:face")
    }

    "provide correct strings for interning for PTP" in {
      val testBuilder = new TestBuilder
      dtoPartyToParticipant(Offset.tryFromLong(1L), 10)(testBuilder).provideStrings()
      testBuilder.parties.result().toSet shouldBe Set("party")
      testBuilder.templates.result().toSet shouldBe Set()
      testBuilder.packages.result().toSet shouldBe Set()
      testBuilder.syncs.result().toSet shouldBe Set("x::sourcesynchronizer")
      testBuilder.users.result().toSet shouldBe Set()
      testBuilder.ps.result().toSet shouldBe Set("participant")
      testBuilder.choices.result().toSet shouldBe Set()
      testBuilder.interfaces.result().toSet shouldBe Set()
    }

    "provide correct strings for interning for completion" in {
      val testBuilder = new TestBuilder
      dtoCompletion(Offset.tryFromLong(1L))(testBuilder).provideStrings()
      testBuilder.parties.result().toSet shouldBe Set("signatory")
      testBuilder.templates.result().toSet shouldBe Set()
      testBuilder.packages.result().toSet shouldBe Set()
      testBuilder.syncs.result().toSet shouldBe Set("x::sourcesynchronizer")
      testBuilder.users.result().toSet shouldBe Set("user_id")
      testBuilder.ps.result().toSet shouldBe Set()
      testBuilder.choices.result().toSet shouldBe Set()
      testBuilder.interfaces.result().toSet shouldBe Set()
    }

    "provide correct strings for interning for transaction meta" in {
      val testBuilder = new TestBuilder
      dtoTransactionMeta(Offset.tryFromLong(1L), 1, 1)(testBuilder).provideStrings()
      testBuilder.parties.result().toSet shouldBe Set()
      testBuilder.templates.result().toSet shouldBe Set()
      testBuilder.packages.result().toSet shouldBe Set()
      testBuilder.syncs.result().toSet shouldBe Set("x::sourcesynchronizer")
      testBuilder.users.result().toSet shouldBe Set()
      testBuilder.ps.result().toSet shouldBe Set()
      testBuilder.choices.result().toSet shouldBe Set()
      testBuilder.interfaces.result().toSet shouldBe Set()
    }

    "provide correct strings for interning for sequencer index moved" in {
      val testBuilder = new TestBuilder
      DbDto.SequencerIndexMoved(someSynchronizerId, testBuilder).provideStrings()
      testBuilder.parties.result().toSet shouldBe Set()
      testBuilder.templates.result().toSet shouldBe Set()
      testBuilder.packages.result().toSet shouldBe Set()
      testBuilder.syncs.result().toSet shouldBe Set("x::sourcesynchronizer")
      testBuilder.users.result().toSet shouldBe Set()
      testBuilder.ps.result().toSet shouldBe Set()
      testBuilder.choices.result().toSet shouldBe Set()
      testBuilder.interfaces.result().toSet shouldBe Set()
    }

    "provide correct strings for interning for generic topology event" in {
      val testBuilder = new TestBuilder
      dtoGenericTopologyEvent(Offset.tryFromLong(1L), 1L)(testBuilder).provideStrings()
      testBuilder.parties.result().toSet shouldBe Set()
      testBuilder.templates.result().toSet shouldBe Set()
      testBuilder.packages.result().toSet shouldBe Set()
      testBuilder.syncs.result().toSet shouldBe Set("x::sourcesynchronizer")
      testBuilder.users.result().toSet shouldBe Set()
      testBuilder.ps.result().toSet shouldBe Set()
      testBuilder.choices.result().toSet shouldBe Set()
      testBuilder.interfaces.result().toSet shouldBe Set()
    }

    "provide correct strings for interning for acs commitment" in {
      val testBuilder = new TestBuilder
      dtoAcsCommitment(Offset.tryFromLong(1L), 1L)(testBuilder).provideStrings()
      testBuilder.parties.result().toSet shouldBe Set()
      testBuilder.templates.result().toSet shouldBe Set()
      testBuilder.packages.result().toSet shouldBe Set()
      testBuilder.syncs.result().toSet shouldBe Set("x::sourcesynchronizer")
      testBuilder.users.result().toSet shouldBe Set()
      testBuilder.ps.result().toSet shouldBe Set()
      testBuilder.choices.result().toSet shouldBe Set()
      testBuilder.interfaces.result().toSet shouldBe Set()
    }

    "provide correct strings for interning for sequencer IdFilter" in {
      val testBuilder = new TestBuilder
      DbDto
        .IdFilterVariousWitness(
          IdFilter(
            1L,
            someTemplateId,
            someParty,
            first_per_sequential_id = false,
            builder = testBuilder,
          )
        )
        .provideStrings()
      testBuilder.parties.result().toSet shouldBe Set("party")
      testBuilder.templates.result().toSet shouldBe Set("#pkg-name:Mod:Template")
      testBuilder.packages.result().toSet shouldBe Set()
      testBuilder.syncs.result().toSet shouldBe Set()
      testBuilder.users.result().toSet shouldBe Set()
      testBuilder.ps.result().toSet shouldBe Set()
      testBuilder.choices.result().toSet shouldBe Set()
      testBuilder.interfaces.result().toSet shouldBe Set()
    }
  }
}
