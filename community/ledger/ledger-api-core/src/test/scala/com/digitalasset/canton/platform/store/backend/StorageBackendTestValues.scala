// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.store.backend

import com.daml.metrics.api.noop.NoOpTimer
import com.daml.metrics.api.{MetricInfo, MetricName, MetricQualification}
import com.digitalasset.canton.crypto.HashAlgorithm.Sha256
import com.digitalasset.canton.crypto.{HashPurpose, Hash as CantonHash}
import com.digitalasset.canton.data.{CantonTimestamp, Offset}
import com.digitalasset.canton.ledger.api.ParticipantId
import com.digitalasset.canton.ledger.participant.state.Update.TopologyTransactionEffective.AuthorizationEvent.Added
import com.digitalasset.canton.ledger.participant.state.Update.TopologyTransactionEffective.{
  AuthorizationEvent,
  AuthorizationLevel,
}
import com.digitalasset.canton.platform.store.backend.Conversions.{
  authorizationEventInt,
  participantPermissionInt,
}
import com.digitalasset.canton.platform.store.backend.common.QueryStrategy.DbLockMeta
import com.digitalasset.canton.platform.store.interning.StringInternalizingBuilderForIndexing
import com.digitalasset.canton.protocol.{ReassignmentId, TestUpdateId, UpdateId}
import com.digitalasset.canton.topology.SynchronizerId
import com.digitalasset.canton.tracing.SerializableTraceContextConverter.SerializableTraceContextExtension
import com.digitalasset.canton.tracing.{SerializableTraceContext, TraceContext}
import com.digitalasset.canton.version.ProtocolVersionValidation
import com.digitalasset.daml.lf.archive.DamlLf
import com.digitalasset.daml.lf.crypto.Hash
import com.digitalasset.daml.lf.data.Ref.{
  ChoiceName,
  Identifier,
  NameTypeConRef,
  NameTypeConRefConverter,
  PackageId,
  Party,
  UserId,
}
import com.digitalasset.daml.lf.data.Time.Timestamp
import com.digitalasset.daml.lf.data.{Bytes, Ref}
import com.digitalasset.daml.lf.transaction.GlobalKey
import com.digitalasset.daml.lf.value.Value
import com.digitalasset.daml.lf.value.Value.ContractId
import com.google.protobuf.ByteString
import org.scalatest.OptionValues

import java.time.Instant
import java.util.UUID

/** Except where specified, values should be treated as opaque
  */
@SuppressWarnings(Array("org.wartremover.warts.OptionPartial"))
private[store] object StorageBackendTestValues extends OptionValues {

  def hashCid(key: String): ContractId = ContractId.V1(Hash.hashPrivateKey(key))

  /** Produces offsets that are ordered the same as the input value */
  def offset(x: Long): Offset = Offset.tryFromLong(x)
  def ledgerEnd(o: Long, e: Long, lastStringInterningId: Int = 0): LedgerEnd =
    LedgerEnd(offset(o), e, lastStringInterningId, CantonTimestamp.now(), Map())
  def updateIdFromOffset(x: Offset): UpdateId = TestUpdateId(x.toDecimalString)
  def updateIdArrayFromOffset(x: Offset): Array[Byte] = updateIdFromOffset(
    x
  ).toProtoPrimitive.toByteArray

  def timestampFromInstant(i: Instant): Timestamp = Timestamp.assertFromInstant(i)
  val someTime: Timestamp = timestampFromInstant(Instant.now())

  val someParticipantId: ParticipantId = ParticipantId(
    Ref.ParticipantId.assertFromString("participant")
  )
  val somePackageId: Ref.PackageId = Ref.PackageId.assertFromString("pkg")
  val someTemplateId: NameTypeConRef = NameTypeConRef.assertFromString("#pkg-name:Mod:Template")
  val someInterfaceId: Identifier = Identifier.assertFromString("0abc:Mod:Template")
  val someTemplateIdFull: Ref.FullIdentifier = someTemplateId.toFullIdentifier(somePackageId)
  val someRepresentativePackageId: Ref.PackageId =
    Ref.PackageId.assertFromString("representative-pkg")
  val someTemplateId2: NameTypeConRef = NameTypeConRef.assertFromString("#pkg-name:Mod:Template2")
  val someContractKey: GlobalKey = GlobalKey(
    templateId = someTemplateIdFull.toIdentifier,
    packageName = Ref.PackageName.assertFromString("pkg-name"),
    key = Value.ValueUnit,
    hash = Hash.hashPrivateKey("someKey"),
  )
  val someIdentityParams: ParameterStorageBackend.IdentityParams =
    ParameterStorageBackend.IdentityParams(someParticipantId)
  val someChoice: Ref.ChoiceName = Ref.ChoiceName.assertFromString("choice")
  val someParty: Ref.Party = Ref.Party.assertFromString("party")
  val someParty2: Ref.Party = Ref.Party.assertFromString("party2")
  val someParty3: Ref.Party = Ref.Party.assertFromString("party3")
  val someParty4: Ref.Party = Ref.Party.assertFromString("party4")
  val someParty5: Ref.Party = Ref.Party.assertFromString("party5")
  def someParties(names: String*): Set[Ref.Party] = Set(names.map(Ref.Party.assertFromString)*)
  val someParticipant: Ref.ParticipantId = Ref.ParticipantId.assertFromString("participant1")
  val someUserId: Ref.UserId = Ref.UserId.assertFromString("user_id")
  val someSubmissionId: Ref.SubmissionId = Ref.SubmissionId.assertFromString("submission_id")
  val someAuthenticationData: Bytes = Bytes.assertFromString("00abcd")
  val someAuthenticationDataBytes: Array[Byte] = someAuthenticationData.toByteArray

  val someArchive: DamlLf.Archive = DamlLf.Archive.newBuilder
    .setHash("00001")
    .setHashFunction(DamlLf.HashFunction.SHA256)
    .setPayload(ByteString.copyFromUtf8("payload 1"))
    .build

  val someSerializedDamlLfValue: Array[Byte] = Array.empty[Byte]
  val someSynchronizerId: SynchronizerId = SynchronizerId.tryFromString("x::sourcesynchronizer")
  val someSynchronizerId2: SynchronizerId = SynchronizerId.tryFromString("x::targetsynchronizer")

  val testTraceContext = TraceContext.withNewTraceContext("test trace context")(identity)
  val serializableTraceContext: Array[Byte] =
    SerializableTraceContext(testTraceContext).toSerializedDamlProto
  val someExternalTransactionHash: CantonHash =
    CantonHash
      .digest(HashPurpose.PreparedSubmission, ByteString.copyFromUtf8("mock_hash"), Sha256)
  val someExternalTransactionHashBinaryByteString: ByteString =
    someExternalTransactionHash.getCryptographicEvidence
  val someExternalTransactionHashBinary: Array[Byte] =
    someExternalTransactionHashBinaryByteString.toByteArray
  val reassignmentId: Array[Byte] =
    ReassignmentId
      .fromProtoPrimitive(str = "0012345678", pvv = ProtocolVersionValidation.AlwaysValidation)
      .toOption
      .get
      .toBytes
      .toByteArray

  def dtosCreate(
      // update related columns
      event_offset: Long = 10L,
      update_id: Array[Byte] = TestUpdateId("update").toProtoPrimitive.toByteArray,
      workflow_id: Option[String] = Some("workflow-id"),
      command_id: Option[String] = Some("command-id"),
      submitters: Option[Set[Party]] = Some(
        Set("submitter1", "submitter2").map(Party.assertFromString)
      ),
      record_time: Long = 100L,
      synchronizer_id: SynchronizerId = someSynchronizerId,
      trace_context: Array[Byte] = serializableTraceContext,
      external_transaction_hash: Option[Array[Byte]] = Some(someExternalTransactionHashBinary),
      traffic_cost: Option[Long] = Some(8465L),

      // event related columns
      event_sequential_id: Long = 500L,
      node_id: Int = 15,
      additional_witnesses: Set[Party] = Set("witness1", "witness2").map(Party.assertFromString),
      representative_package_id: PackageId = PackageId.assertFromString("representativepackage"),

      // contract related columns
      notPersistedContractId: ContractId = hashCid("c1"),
      internal_contract_id: Long = 10,
      create_key_hash: Option[String] = Some(someContractKey.hash.toHexString),
      notPersistedContractKey: Option[GlobalKey] = Some(someContractKey),
  )(
      stakeholders: Set[Party] = Set("stakeholder1", "stakeholder2").map(Party.assertFromString),
      template_id: NameTypeConRef = NameTypeConRef.assertFromString("#tem:pl:ate"),
  )(implicit builder: StringInternalizingBuilderForIndexing): Seq[DbDto] = DbDto
    .createDbDtos(
      event_offset = event_offset,
      update_id = update_id,
      workflow_id = workflow_id,
      command_id = command_id,
      submitters = submitters,
      record_time = record_time,
      synchronizer_id = synchronizer_id,
      trace_context = trace_context,
      external_transaction_hash = external_transaction_hash,
      traffic_cost = traffic_cost,
      event_sequential_id = event_sequential_id,
      node_id = node_id,
      additional_witnesses = additional_witnesses,
      representative_package_id = representative_package_id,
      notPersistedContractId = notPersistedContractId,
      internal_contract_id = internal_contract_id,
      create_key_hash = create_key_hash,
      notPersistedContractKey = notPersistedContractKey,
    )(
      stakeholders = stakeholders,
      template_id = template_id,
    )
    .toSeq

  def dtosAssign(
      // update related columns
      event_offset: Long = 10L,
      update_id: Array[Byte] = TestUpdateId("update").toProtoPrimitive.toByteArray,
      workflow_id: Option[String] = Some("workflow-id"),
      command_id: Option[String] = Some("command-id"),
      submitter: Option[Party] = Some(Party.assertFromString("submitter1")),
      record_time: Long = 100L,
      synchronizer_id: SynchronizerId = someSynchronizerId,
      trace_context: Array[Byte] = serializableTraceContext,
      traffic_cost: Option[Long] = Some(8465L),

      // event related columns
      event_sequential_id: Long = 500L,
      node_id: Int = 15,
      source_synchronizer_id: SynchronizerId = someSynchronizerId2,
      reassignment_counter: Long = 345,
      reassignment_id: Array[Byte] = reassignmentId,
      representative_package_id: PackageId = PackageId.assertFromString("representativepackage"),

      // contract related columns
      notPersistedContractId: ContractId = hashCid("c1"),
      internal_contract_id: Long = 10,
      create_key_hash: Option[String] = Some(someContractKey.hash.toHexString),
      notPersistedContractKey: Option[GlobalKey] = Some(someContractKey),
  )(
      stakeholders: Set[Party] = Set("stakeholder1", "stakeholder2").map(Party.assertFromString),
      template_id: NameTypeConRef = NameTypeConRef.assertFromString("#tem:pl:ate"),
  )(implicit builder: StringInternalizingBuilderForIndexing): Seq[DbDto] = DbDto
    .assignDbDtos(
      event_offset = event_offset,
      update_id = update_id,
      workflow_id = workflow_id,
      command_id = command_id,
      submitter = submitter,
      record_time = record_time,
      synchronizer_id = synchronizer_id,
      trace_context = trace_context,
      traffic_cost = traffic_cost,
      event_sequential_id = event_sequential_id,
      node_id = node_id,
      source_synchronizer_id = source_synchronizer_id,
      reassignment_counter = reassignment_counter,
      reassignment_id = reassignment_id,
      representative_package_id = representative_package_id,
      notPersistedContractId = notPersistedContractId,
      internal_contract_id = internal_contract_id,
      create_key_hash = create_key_hash,
      notPersistedContractKey = notPersistedContractKey,
    )(
      stakeholders = stakeholders,
      template_id = template_id,
    )
    .toSeq

  def dtosAdd(
      // update related columns
      event_offset: Long = 10L,
      update_id: Array[Byte] = TestUpdateId("update").toProtoPrimitive.toByteArray,
      workflow_id: Option[String] = Some("workflow-id"),
      record_time: Long = 100L,
      synchronizer_id: SynchronizerId = someSynchronizerId,
      trace_context: Array[Byte] = serializableTraceContext,

      // event related columns
      event_sequential_id: Long = 500L,
      node_id: Int = 15,
      reassignment_counter: Long = 345,
      representative_package_id: PackageId = PackageId.assertFromString("representativepackage"),

      // contract related columns
      notPersistedContractId: ContractId = hashCid("c1"),
      internal_contract_id: Long = 10,
      create_key_hash: Option[String] = Some(someContractKey.hash.toHexString),
      notPersistedContractKey: Option[GlobalKey] = Some(someContractKey),
  )(
      party_ids: Set[Party] = Set("stakeholder1", "stakeholder2").map(Party.assertFromString),
      template_id: NameTypeConRef = NameTypeConRef.assertFromString("#tem:pl:ate"),
  )(implicit builder: StringInternalizingBuilderForIndexing): Seq[DbDto] =
    DbDto
      .addedEventDbDtos(
        event_sequential_id = event_sequential_id,
        node_id = node_id,
        reassignment_counter = reassignment_counter,
        representative_package_id = representative_package_id,
        notPersistedContractId = notPersistedContractId,
        internal_contract_id = internal_contract_id,
        create_key_hash = create_key_hash,
        notPersistedContractKey = notPersistedContractKey,
        event_offset = event_offset,
        update_id = update_id,
        workflow_id = workflow_id,
        record_time = record_time,
        synchronizer_id = synchronizer_id,
        trace_context = trace_context,
        participant_event_category =
          if (reassignment_counter > 0) PersistentParticipantEventUpdateCategory.AcsImport.asInt
          else PersistentParticipantEventUpdateCategory.AcsImportTxStyle.asInt,
      )(party_ids = party_ids, template_id = template_id)
      .toSeq

  def dtosConsumingExercise(
      // update related columns
      event_offset: Long = 10L,
      update_id: Array[Byte] = TestUpdateId("update").toProtoPrimitive.toByteArray,
      workflow_id: Option[String] = Some("workflow-id"),
      command_id: Option[String] = Some("command-id"),
      submitters: Option[Set[Party]] = Some(
        Set("submitter1", "submitter2").map(Party.assertFromString)
      ),
      record_time: Long = 100L,
      synchronizer_id: SynchronizerId = someSynchronizerId,
      trace_context: Array[Byte] = serializableTraceContext,
      external_transaction_hash: Option[Array[Byte]] = Some(someExternalTransactionHashBinary),
      traffic_cost: Option[Long] = Some(8465L),

      // event related columns
      event_sequential_id: Long = 500L,
      node_id: Int = 15,
      deactivated_event_sequential_id: Option[Long] = Some(2L),
      additional_witnesses: Set[Party] = Set("witness1", "witness2").map(Party.assertFromString),
      exercise_choice: ChoiceName = ChoiceName.assertFromString("choice"),
      exercise_choice_interface_id: Option[Identifier] = Some(
        Identifier.assertFromString("in:ter:face")
      ),
      exercise_argument: Array[Byte] = Array(1, 2, 3),
      exercise_result: Option[Array[Byte]] = Some(Array(2, 3, 4)),
      exercise_actors: Set[Party] = Set("actor1", "actor2").map(Party.assertFromString),
      exercise_last_descendant_node_id: Int = 3,
      exercise_argument_compression: Option[Int] = Some(1),
      exercise_result_compression: Option[Int] = Some(2),

      // contract related columns
      contract_id: ContractId = hashCid("c1"),
      internal_contract_id: Option[Long] = Some(10),
      template_id: NameTypeConRef = NameTypeConRef.assertFromString("#tem:pl:ate"),
      package_id: PackageId = PackageId.assertFromString("package"),
      stakeholders: Set[Party] = Set("stakeholder1", "stakeholder2").map(Party.assertFromString),
      ledger_effective_time: Long = 123456,
      notPersistedContractKey: Option[GlobalKey] = Some(someContractKey),
  )(implicit builder: StringInternalizingBuilderForIndexing): Seq[DbDto] = DbDto
    .consumingExerciseDbDtos(
      event_offset = event_offset,
      update_id = update_id,
      workflow_id = workflow_id,
      command_id = command_id,
      submitters = submitters,
      record_time = record_time,
      synchronizer_id = synchronizer_id,
      trace_context = trace_context,
      external_transaction_hash = external_transaction_hash,
      traffic_cost = traffic_cost,
      event_sequential_id = event_sequential_id,
      node_id = node_id,
      deactivated_event_sequential_id = deactivated_event_sequential_id,
      additional_witnesses = additional_witnesses,
      exercise_choice = exercise_choice,
      exercise_choice_interface_id = exercise_choice_interface_id,
      exercise_argument = exercise_argument,
      exercise_result = exercise_result,
      exercise_actors = exercise_actors,
      exercise_last_descendant_node_id = exercise_last_descendant_node_id,
      exercise_argument_compression = exercise_argument_compression,
      exercise_result_compression = exercise_result_compression,
      contract_id = contract_id,
      internal_contract_id = internal_contract_id,
      template_id = template_id,
      package_id = package_id,
      stakeholders = stakeholders,
      ledger_effective_time = ledger_effective_time,
      notPersistedContractKey = notPersistedContractKey,
    )
    .toSeq

  def dtosUnassign(
      // update related columns
      event_offset: Long = 10L,
      update_id: Array[Byte] = TestUpdateId("update").toProtoPrimitive.toByteArray,
      workflow_id: Option[String] = Some("workflow-id"),
      command_id: Option[String] = Some("command-id"),
      submitter: Option[Party] = Some(Party.assertFromString("submitter1")),
      record_time: Long = 100L,
      synchronizer_id: SynchronizerId = someSynchronizerId,
      trace_context: Array[Byte] = serializableTraceContext,
      traffic_cost: Option[Long] = Some(8465L),

      // event related columns
      event_sequential_id: Long = 500L,
      node_id: Int = 15,
      deactivated_event_sequential_id: Option[Long] = Some(67),
      reassignment_id: Array[Byte] = reassignmentId,
      assignment_exclusivity: Option[Long] = Some(111333),
      target_synchronizer_id: SynchronizerId = someSynchronizerId2,
      reassignment_counter: Long = 345,

      // contract related columns
      contract_id: ContractId = hashCid("c1"),
      internal_contract_id: Option[Long] = Some(10),
      template_id: NameTypeConRef = NameTypeConRef.assertFromString("#tem:pl:ate"),
      package_id: PackageId = PackageId.assertFromString("package"),
      stakeholders: Set[Party] = Set("stakeholder1", "stakeholder2").map(Party.assertFromString),
      notPersistedContractKey: Option[GlobalKey] = Some(someContractKey),
  )(implicit builder: StringInternalizingBuilderForIndexing): Seq[DbDto] = DbDto
    .unassignDbDtos(
      event_offset = event_offset,
      update_id = update_id,
      workflow_id = workflow_id,
      command_id = command_id,
      submitter = submitter,
      record_time = record_time,
      synchronizer_id = synchronizer_id,
      trace_context = trace_context,
      traffic_cost = traffic_cost,
      event_sequential_id = event_sequential_id,
      node_id = node_id,
      deactivated_event_sequential_id = deactivated_event_sequential_id,
      reassignment_id = reassignment_id,
      assignment_exclusivity = assignment_exclusivity,
      target_synchronizer_id = target_synchronizer_id,
      reassignment_counter = reassignment_counter,
      contract_id = contract_id,
      internal_contract_id = internal_contract_id,
      template_id = template_id,
      package_id = package_id,
      stakeholders = stakeholders,
      notPersistedContractKey = notPersistedContractKey,
    )
    .toSeq

  /** A Remove event as the write path is expected to produce it: like an unassign, but without the
    * reassignment-only columns.
    */
  def dtosRemove(
      // update related columns
      event_offset: Long = 10L,
      update_id: Array[Byte] = TestUpdateId("update").toProtoPrimitive.toByteArray,
      workflow_id: Option[String] = Some("workflow-id"),
      record_time: Long = 100L,
      synchronizer_id: SynchronizerId = someSynchronizerId,
      trace_context: Array[Byte] = serializableTraceContext,

      // event related columns
      event_sequential_id: Long = 500L,
      node_id: Int = 15,
      deactivated_event_sequential_id: Option[Long] = Some(67),
      reassignment_counter: Long = 345,

      // contract related columns
      contract_id: ContractId = hashCid("c1"),
      internal_contract_id: Option[Long] = Some(10),
      template_id: NameTypeConRef = NameTypeConRef.assertFromString("#tem:pl:ate"),
      package_id: PackageId = PackageId.assertFromString("package"),
      stakeholders: Set[Party] = Set("stakeholder1", "stakeholder2").map(Party.assertFromString),
      notPersistedContractKey: Option[GlobalKey] = Some(someContractKey),
      exercise_actors: Option[Set[Party]] = None,
  )(implicit builder: StringInternalizingBuilderForIndexing): Seq[DbDto] =
    DbDto
      .removedEventDbDtos(
        event_sequential_id = event_sequential_id,
        deactivated_event_sequential_id = deactivated_event_sequential_id,
        internal_contract_id = internal_contract_id,
        node_id = node_id,
        reassignment_counter = reassignment_counter,
        contract_id = contract_id,
        template_id = template_id,
        package_id = package_id,
        stakeholders = stakeholders,
        notPersistedContractKey = notPersistedContractKey,
        exercise_actors = exercise_actors,
        event_offset = event_offset,
        update_id = update_id,
        workflow_id = workflow_id,
        record_time = record_time,
        synchronizer_id = synchronizer_id,
        trace_context = trace_context,
        participant_event_category =
          if (reassignment_counter > 0) PersistentParticipantEventUpdateCategory.Purge.asInt
          else PersistentParticipantEventUpdateCategory.PurgeTxStyle.asInt,
      )
      .toSeq

  def dtosWitnessedCreate(
      // update related columns
      event_offset: Long = 10L,
      update_id: Array[Byte] = TestUpdateId("update").toProtoPrimitive.toByteArray,
      workflow_id: Option[String] = Some("workflow-id"),
      command_id: Option[String] = Some("command-id"),
      submitters: Option[Set[Party]] = Some(
        Set("submitter1", "submitter2").map(Party.assertFromString)
      ),
      record_time: Long = 100L,
      synchronizer_id: SynchronizerId = someSynchronizerId,
      trace_context: Array[Byte] = serializableTraceContext,
      external_transaction_hash: Option[Array[Byte]] = Some(someExternalTransactionHashBinary),
      traffic_cost: Option[Long] = Some(8465L),

      // event related columns
      event_sequential_id: Long = 500L,
      node_id: Int = 15,
      additional_witnesses: Set[Party] = Set("witness1", "witness2").map(Party.assertFromString),
      representative_package_id: PackageId = PackageId.assertFromString("representativepackage"),

      // contract related columns
      internal_contract_id: Long = 10,
  )(
      template_id: NameTypeConRef = NameTypeConRef.assertFromString("#tem:pl:ate")
  )(implicit builder: StringInternalizingBuilderForIndexing): Seq[DbDto] =
    DbDto
      .witnessedCreateDbDtos(
        event_offset = event_offset,
        update_id = update_id,
        workflow_id = workflow_id,
        command_id = command_id,
        submitters = submitters,
        record_time = record_time,
        synchronizer_id = synchronizer_id,
        trace_context = trace_context,
        external_transaction_hash = external_transaction_hash,
        event_sequential_id = event_sequential_id,
        node_id = node_id,
        additional_witnesses = additional_witnesses,
        representative_package_id = representative_package_id,
        internal_contract_id = internal_contract_id,
        traffic_cost = traffic_cost,
      )(
        template_id = template_id
      )
      .toSeq

  def dtosWitnessedExercised(
      // update related columns
      event_offset: Long = 10L,
      update_id: Array[Byte] = TestUpdateId("update").toProtoPrimitive.toByteArray,
      workflow_id: Option[String] = Some("workflow-id"),
      command_id: Option[String] = Some("command-id"),
      submitters: Option[Set[Party]] = Some(
        Set("submitter1", "submitter2").map(Party.assertFromString)
      ),
      record_time: Long = 100L,
      synchronizer_id: SynchronizerId = someSynchronizerId,
      trace_context: Array[Byte] = serializableTraceContext,
      external_transaction_hash: Option[Array[Byte]] = Some(someExternalTransactionHashBinary),
      traffic_cost: Option[Long] = Some(8465L),

      // event related columns
      event_sequential_id: Long = 500L,
      node_id: Int = 15,
      additional_witnesses: Set[Party] = Set("witness1", "witness2").map(Party.assertFromString),
      consuming: Boolean = true,
      exercise_choice: ChoiceName = someChoice,
      exercise_choice_interface_id: Option[Identifier] = Some(
        Identifier.assertFromString("in:ter:face")
      ),
      exercise_argument: Array[Byte] = Array(1, 2, 3),
      exercise_result: Option[Array[Byte]] = Some(Array(2, 3, 4)),
      exercise_actors: Set[Party] = Set("actor1", "actor2").map(Party.assertFromString),
      exercise_last_descendant_node_id: Int = 3,
      exercise_argument_compression: Option[Int] = Some(1),
      exercise_result_compression: Option[Int] = Some(2),

      // contract related columns
      contract_id: ContractId = hashCid("c1"),
      internal_contract_id: Option[Long] = Some(10),
      template_id: NameTypeConRef = NameTypeConRef.assertFromString("#tem:pl:ate"),
      package_id: PackageId = PackageId.assertFromString("package"),
      ledger_effective_time: Long = 123456,
  )(implicit builder: StringInternalizingBuilderForIndexing): Seq[DbDto] = DbDto
    .witnessedExercisedDbDtos(
      event_offset = event_offset,
      update_id = update_id,
      workflow_id = workflow_id,
      command_id = command_id,
      submitters = submitters,
      record_time = record_time,
      synchronizer_id = synchronizer_id,
      trace_context = trace_context,
      external_transaction_hash = external_transaction_hash,
      event_sequential_id = event_sequential_id,
      node_id = node_id,
      additional_witnesses = additional_witnesses,
      consuming = consuming,
      exercise_choice = exercise_choice,
      exercise_choice_interface_id = exercise_choice_interface_id,
      exercise_argument = exercise_argument,
      exercise_result = exercise_result,
      exercise_actors = exercise_actors,
      exercise_last_descendant_node_id = exercise_last_descendant_node_id,
      exercise_argument_compression = exercise_argument_compression,
      exercise_result_compression = exercise_result_compression,
      contract_id = contract_id,
      internal_contract_id = internal_contract_id,
      template_id = template_id,
      package_id = package_id,
      ledger_effective_time = ledger_effective_time,
      traffic_cost = traffic_cost,
    )
    .toSeq

  def dtoPartyToParticipant(
      offset: Offset,
      eventSequentialId: Long,
      party: Party = someParty,
      participant: ParticipantId = someParticipantId,
      authorizationEvent: AuthorizationEvent = Added(AuthorizationLevel.Submission),
      synchronizerId: SynchronizerId = someSynchronizerId,
      recordTime: Timestamp = someTime,
      traceContext: Array[Byte] = serializableTraceContext,
  )(implicit builder: StringInternalizingBuilderForIndexing): DbDto.EventPartyToParticipant = {
    val updateId = updateIdArrayFromOffset(offset)
    DbDto.EventPartyToParticipant(
      event_sequential_id = eventSequentialId,
      event_offset = offset.unwrap,
      update_id = updateId,
      party_id = party,
      participant_id = participant.unwrap,
      participant_permission = participantPermissionInt(authorizationEvent),
      participant_authorization_event = authorizationEventInt(authorizationEvent),
      synchronizer_id = synchronizerId,
      record_time = recordTime.micros,
      trace_context = traceContext,
      builder = builder,
    )
  }

  def dtoGenericTopologyEvent(
      offset: Offset,
      eventSequentialId: Long,
      synchronizerId: SynchronizerId = someSynchronizerId,
      recordTime: Timestamp = someTime,
      payload: ByteString = ByteString.copyFromUtf8("some-dynamic-synchronizer-parameters-payload"),
      traceContext: Array[Byte] = serializableTraceContext,
  )(implicit builder: StringInternalizingBuilderForIndexing): DbDto.GenericTopologyEvent =
    DbDto.GenericTopologyEvent(
      event_sequential_id = eventSequentialId,
      event_offset = offset.unwrap,
      update_id = updateIdArrayFromOffset(offset),
      synchronizer_id = synchronizerId,
      record_time = recordTime.micros,
      event_type = PersistentEventType.SynchronizerParameters.asInt,
      payload = payload.toByteArray,
      trace_context = traceContext,
      builder = builder,
    )

  def dtoAcsCommitment(
      offset: Offset,
      eventSequentialId: Long,
      synchronizerId: SynchronizerId = someSynchronizerId,
      recordTime: Timestamp = someTime,
      payload: ByteString = ByteString.copyFromUtf8("some-acs-commitment-payload"),
      traceContext: Array[Byte] = serializableTraceContext,
  )(implicit builder: StringInternalizingBuilderForIndexing): DbDto.AcsCommitment =
    DbDto.AcsCommitment(
      event_sequential_id = eventSequentialId,
      event_offset = offset.unwrap,
      update_id = updateIdArrayFromOffset(offset),
      synchronizer_id = synchronizerId,
      record_time = recordTime.micros,
      payload = payload.toByteArray,
      trace_context = traceContext,
      builder = builder,
    )

  def dtoCompletion(
      offset: Offset,
      submitters: Set[Party] = Set(Party.assertFromString("signatory")),
      commandId: String = UUID.randomUUID().toString,
      userId: UserId = someUserId,
      submissionId: Option[String] = Some(UUID.randomUUID().toString),
      deduplicationOffset: Option[Long] = None,
      deduplicationDurationSeconds: Option[Long] = None,
      deduplicationDurationNanos: Option[Int] = None,
      synchronizerId: SynchronizerId = someSynchronizerId,
      traceContext: Array[Byte] = serializableTraceContext,
      recordTime: Timestamp = someTime,
      messageUuid: Option[String] = None,
      updateId: Option[Array[Byte]] = Some(new Array[Byte](0)),
      publicationTime: Timestamp = someTime,
      isTransaction: Boolean = true,
      trafficCost: Long = 0L,
      transactionHash: Option[Array[Byte]] = None,
      rejectionStatusCode: Option[Int] = None,
      rejectionStatusMessage: Option[String] = None,
      rejectionStatusDetails: Option[Array[Byte]] = None,
  )(implicit builder: StringInternalizingBuilderForIndexing): DbDto.CommandCompletion =
    DbDto.CommandCompletion(
      completion_offset = offset.unwrap,
      record_time = recordTime.micros,
      publication_time = publicationTime.micros,
      user_id = userId,
      submitters = submitters,
      command_id = commandId,
      update_id = updateId.filter(_.isEmpty).map(_ => updateIdArrayFromOffset(offset)),
      rejection_status_code = rejectionStatusCode,
      rejection_status_message = rejectionStatusMessage,
      rejection_status_details = rejectionStatusDetails,
      submission_id = submissionId,
      deduplication_offset = deduplicationOffset,
      deduplication_duration_seconds = deduplicationDurationSeconds,
      deduplication_duration_nanos = deduplicationDurationNanos,
      synchronizer_id = synchronizerId,
      message_uuid = messageUuid,
      is_transaction = isTransaction,
      trace_context = traceContext,
      traffic_cost = trafficCost,
      transaction_hash = transactionHash,
      builder = builder,
    )

  def dtoTransactionMeta(
      offset: Offset,
      event_sequential_id_first: Long,
      event_sequential_id_last: Long,
      recordTime: Timestamp = someTime,
      udpateId: Option[Array[Byte]] = None,
      synchronizerId: SynchronizerId = someSynchronizerId,
      publicationTime: Timestamp = someTime,
      transactionHash: Option[Array[Byte]] = None,
  )(implicit builder: StringInternalizingBuilderForIndexing): DbDto.TransactionMeta =
    DbDto.TransactionMeta(
      update_id = udpateId.getOrElse(updateIdArrayFromOffset(offset)),
      event_offset = offset.unwrap,
      publication_time = publicationTime.micros,
      record_time = recordTime.micros,
      synchronizer_id = synchronizerId,
      event_sequential_id_first = event_sequential_id_first,
      event_sequential_id_last = event_sequential_id_last,
      transaction_hash = transactionHash,
      builder = builder,
    )

  def dtoInterning(
      internal: Int,
      external: String,
  ): DbDto.StringInterningDto = DbDto.StringInterningDto(
    internalId = internal,
    externalString = external,
  )

  def dtoUpdateId(dto: DbDto): UpdateId =
    dto match {
      case _ => sys.error(s"$dto does not have a transaction id")
    }

  def dtoEventSeqId(dto: DbDto): Long =
    dto match {
      case e: DbDto.EventActivate => e.event_sequential_id
      case e: DbDto.EventDeactivate => e.event_sequential_id
      case e: DbDto.EventVariousWitnessed => e.event_sequential_id
      case e: DbDto.IdFilterDbDto => e.idFilter.event_sequential_id
      case _ => sys.error(s"$dto does not have a event sequential id")
    }

  def dtoOffset(dto: DbDto): Long =
    dto match {
      case _ => sys.error(s"$dto does not have a offset id")
    }

  def dtoUserId(dto: DbDto): Ref.UserId =
    dto match {
      case e: DbDto.CommandCompletion => Ref.UserId.assertFromString(e.user_id)
      case _ => sys.error(s"$dto does not have an user id")
    }

  def metaFromSingle(dbDto: DbDto): DbDto.TransactionMeta = DbDto.TransactionMeta(
    update_id = dtoUpdateId(dbDto).toProtoPrimitive.toByteArray,
    event_offset = dtoOffset(dbDto),
    publication_time = someTime.micros,
    record_time = someTime.micros,
    synchronizer_id = someSynchronizerId,
    event_sequential_id_first = dtoEventSeqId(dbDto),
    event_sequential_id_last = dtoEventSeqId(dbDto),
    transaction_hash = None,
    builder = dbDto.builder,
  )

  def meta(
      // update related columns
      event_offset: Long = 10L,
      update_id: Array[Byte] = TestUpdateId("update").toProtoPrimitive.toByteArray,
      workflow_id: Option[String] = Some("workflow-id"),
      command_id: Option[String] = Some("command-id"),
      submitters: Option[Set[Party]] = Some(Set(Party.assertFromString("submitter1"))),
      record_time: Long = 100L,
      synchronizer_id: SynchronizerId = someSynchronizerId,
      trace_context: Array[Byte] = serializableTraceContext,
      external_transaction_hash: Option[Array[Byte]] = Some(someExternalTransactionHashBinary),
      // meta related columns
      publication_time: Long = 1000,
  )(
      dbDtosInOrder: Seq[DbDto]
  )(implicit builder: StringInternalizingBuilderForIndexing): Vector[DbDto] =
    dbDtosInOrder
      .map {
        case dto: DbDto.EventActivate =>
          dto.copy(
            event_offset = event_offset,
            update_id = update_id,
            workflow_id = workflow_id,
            command_id = command_id,
            submitters = submitters,
            record_time = record_time,
            synchronizer_id = synchronizer_id,
            trace_context = trace_context,
            external_transaction_hash = external_transaction_hash,
          )
        case dto: DbDto.EventDeactivate =>
          dto.copy(
            event_offset = event_offset,
            update_id = update_id,
            workflow_id = workflow_id,
            command_id = command_id,
            submitters = submitters,
            record_time = record_time,
            synchronizer_id = synchronizer_id,
            trace_context = trace_context,
            external_transaction_hash = external_transaction_hash,
          )
        case dto: DbDto.EventVariousWitnessed =>
          dto.copy(
            event_offset = event_offset,
            update_id = update_id,
            workflow_id = workflow_id,
            command_id = command_id,
            submitters = submitters,
            record_time = record_time,
            synchronizer_id = synchronizer_id,
            trace_context = trace_context,
            external_transaction_hash = external_transaction_hash,
          )
        case x => x
      }
      .toVector
      .appended(
        DbDto.TransactionMeta(
          event_offset = event_offset,
          update_id = update_id,
          record_time = record_time,
          synchronizer_id = synchronizer_id,
          publication_time = publication_time,
          event_sequential_id_first = dtoEventSeqId(dbDtosInOrder.headOption.value),
          event_sequential_id_last = dtoEventSeqId(dbDtosInOrder.lastOption.value),
          transaction_hash = None,
          builder = builder,
        )
      )

  val noOpTimer: NoOpTimer = NoOpTimer(
    MetricInfo(MetricName("test"), "test", MetricQualification.Debug)
  )
  val testDbLockMeta: DbLockMeta = DbLockMeta(
    lockDescription = "test",
    timeoutConfig = "test",
    timeoutMillis = 2000,
    timer = noOpTimer,
  )

}
