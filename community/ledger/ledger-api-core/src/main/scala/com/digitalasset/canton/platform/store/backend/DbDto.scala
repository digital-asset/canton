// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.store.backend

import com.daml.scalautil.NeverEqualsOverride
import com.digitalasset.canton.platform.store.interning.{
  StringInternalizingBuilderForIndexing,
  StringProviderForIndexing,
}
import com.digitalasset.canton.topology.SynchronizerId
import com.digitalasset.daml.lf.data.Ref.{
  ChoiceName,
  Identifier,
  NameTypeConRef,
  PackageId,
  ParticipantId,
  Party,
  UserId,
}
import com.digitalasset.daml.lf.transaction.GlobalKey
import com.digitalasset.daml.lf.value.Value.ContractId

sealed trait DbDto
    extends NeverEqualsOverride
    with StringProviderForIndexing
    with Product
    with Serializable // to aid type inference for case class implementors

object DbDto {

  final case class EventActivate(
      // update related columns
      event_offset: Long,
      update_id: Array[Byte],
      workflow_id: Option[String],
      command_id: Option[String],
      submitters: Option[Set[Party]],
      record_time: Long,
      synchronizer_id: SynchronizerId,
      trace_context: Array[Byte],
      external_transaction_hash: Option[Array[Byte]],
      traffic_cost: Option[Long],

      // event related columns
      event_type: Int,
      event_sequential_id: Long,
      node_id: Int,
      additional_witnesses: Option[Set[Party]],
      source_synchronizer_id: Option[SynchronizerId],
      reassignment_counter: Option[Long],
      reassignment_id: Option[Array[Byte]],
      representative_package_id: PackageId,
      participant_event_category: Option[Int],

      // contract related columns
      notPersistedContractId: ContractId, // just needed for processing
      internal_contract_id: Long,
      create_key_hash: Option[String],
      notPersistedContractKey: Option[GlobalKey], // just needed for processing
      builder: StringInternalizingBuilderForIndexing,
  ) extends DbDto {
    override def provideStrings(): Unit = {
      submitters.foreach(_.foreach(builder.party.add))
      builder.synchronizerId.add(synchronizer_id)
      additional_witnesses.foreach(_.foreach(builder.party.add))
      source_synchronizer_id.foreach(builder.synchronizerId.add)
      builder.packageId.add(representative_package_id)
    }
  }
  final case class IdFilterActivateStakeholder(idFilter: IdFilter) extends IdFilterDbDto
  final case class IdFilterActivateWitness(idFilter: IdFilter) extends IdFilterDbDto

  final case class EventDeactivate(
      // update related columns
      event_offset: Long,
      update_id: Array[Byte],
      workflow_id: Option[String],
      command_id: Option[String],
      submitters: Option[Set[Party]],
      record_time: Long,
      synchronizer_id: SynchronizerId,
      trace_context: Array[Byte],
      external_transaction_hash: Option[Array[Byte]],
      traffic_cost: Option[Long],

      // event related columns
      event_type: Int,
      event_sequential_id: Long,
      node_id: Int,
      deactivated_event_sequential_id: Option[Long],
      additional_witnesses: Option[Set[Party]],
      exercise_choice: Option[ChoiceName],
      exercise_choice_interface_id: Option[Identifier],
      exercise_argument: Option[Array[Byte]],
      exercise_result: Option[Array[Byte]],
      exercise_actors: Option[Set[Party]],
      exercise_last_descendant_node_id: Option[Int],
      exercise_argument_compression: Option[Int],
      exercise_result_compression: Option[Int],
      reassignment_id: Option[Array[Byte]],
      assignment_exclusivity: Option[Long],
      target_synchronizer_id: Option[SynchronizerId],
      reassignment_counter: Option[Long],
      participant_event_category: Option[Int],

      // contract related columns
      contract_id: ContractId,
      internal_contract_id: Option[Long],
      template_id: NameTypeConRef,
      package_id: PackageId,
      stakeholders: Set[Party],
      ledger_effective_time: Option[Long],
      notPersistedContractKey: Option[GlobalKey], // just needed for processing
      builder: StringInternalizingBuilderForIndexing,
  ) extends DbDto {
    override def provideStrings(): Unit = {
      submitters.foreach(_.foreach(builder.party.add))
      builder.synchronizerId.add(synchronizer_id)
      additional_witnesses.foreach(_.foreach(builder.party.add))
      exercise_choice.foreach(builder.choiceName.add)
      exercise_choice_interface_id.foreach(builder.interfaceId.add)
      exercise_actors.foreach(_.foreach(builder.party.add))
      target_synchronizer_id.foreach(builder.synchronizerId.add)
      builder.templateId.add(template_id)
      builder.packageId.add(package_id)
      stakeholders.foreach(builder.party.add)
    }
  }
  final case class IdFilterDeactivateStakeholder(idFilter: IdFilter) extends IdFilterDbDto
  final case class IdFilterDeactivateWitness(idFilter: IdFilter) extends IdFilterDbDto

  final case class EventVariousWitnessed(
      // update related columns
      event_offset: Long,
      update_id: Array[Byte],
      workflow_id: Option[String],
      command_id: Option[String],
      submitters: Option[Set[Party]],
      record_time: Long,
      synchronizer_id: SynchronizerId,
      trace_context: Array[Byte],
      external_transaction_hash: Option[Array[Byte]],
      traffic_cost: Option[Long],

      // event related columns
      event_type: Int,
      event_sequential_id: Long,
      node_id: Int,
      additional_witnesses: Set[Party],
      consuming: Option[Boolean],
      exercise_choice: Option[ChoiceName],
      exercise_choice_interface_id: Option[Identifier],
      exercise_argument: Option[Array[Byte]],
      exercise_result: Option[Array[Byte]],
      exercise_actors: Option[Set[Party]],
      exercise_last_descendant_node_id: Option[Int],
      exercise_argument_compression: Option[Int],
      exercise_result_compression: Option[Int],
      representative_package_id: Option[PackageId],

      // contract related columns
      contract_id: Option[ContractId],
      internal_contract_id: Option[Long],
      template_id: Option[NameTypeConRef],
      package_id: Option[PackageId],
      ledger_effective_time: Option[Long],
      builder: StringInternalizingBuilderForIndexing,
  ) extends DbDto {
    override def provideStrings(): Unit = {
      submitters.foreach(_.foreach(builder.party.add))
      builder.synchronizerId.add(synchronizer_id)
      additional_witnesses.foreach(builder.party.add)
      exercise_choice.foreach(builder.choiceName.add)
      exercise_choice_interface_id.foreach(builder.interfaceId.add)
      exercise_actors.foreach(_.foreach(builder.party.add))
      template_id.foreach(builder.templateId.add)
      representative_package_id.foreach(builder.packageId.add)
      package_id.foreach(builder.packageId.add)
    }
  }
  final case class IdFilterVariousWitness(idFilter: IdFilter) extends IdFilterDbDto

  sealed trait IdFilterDbDto extends DbDto {
    def idFilter: IdFilter
    def withEventSequentialId(id: Long): IdFilterDbDto = {
      def idFilterWithEventSequentialId(idFilter: IdFilter): IdFilter =
        idFilter.copy(event_sequential_id = id)
      this match {
        case IdFilterActivateStakeholder(idFilter) =>
          IdFilterActivateStakeholder(idFilterWithEventSequentialId(idFilter))
        case IdFilterActivateWitness(idFilter) =>
          IdFilterActivateWitness(idFilterWithEventSequentialId(idFilter))
        case IdFilterDeactivateStakeholder(idFilter) =>
          IdFilterDeactivateStakeholder(idFilterWithEventSequentialId(idFilter))
        case IdFilterDeactivateWitness(idFilter) =>
          IdFilterDeactivateWitness(idFilterWithEventSequentialId(idFilter))
        case IdFilterVariousWitness(idFilter) =>
          IdFilterVariousWitness(idFilterWithEventSequentialId(idFilter))
      }
    }

    override def builder: StringInternalizingBuilderForIndexing = idFilter.builder
    override def provideStrings(): Unit = idFilter.provideStrings()
  }
  final case class IdFilter(
      event_sequential_id: Long,
      template_id: NameTypeConRef,
      party_id: Party,
      first_per_sequential_id: Boolean,
      builder: StringInternalizingBuilderForIndexing,
  ) extends StringProviderForIndexing {
    def activateStakeholder: IdFilterActivateStakeholder = IdFilterActivateStakeholder(this)
    def activateWitness: IdFilterActivateWitness = IdFilterActivateWitness(this)
    def deactivateStakeholder: IdFilterDeactivateStakeholder = IdFilterDeactivateStakeholder(this)
    def deactivateWitness: IdFilterDeactivateWitness = IdFilterDeactivateWitness(this)
    def variousWitness: IdFilterVariousWitness = IdFilterVariousWitness(this)

    override def provideStrings(): Unit = {
      builder.templateId.add(template_id)
      builder.party.add(party_id)
    }
  }

  final case class EventPartyToParticipant(
      event_sequential_id: Long,
      event_offset: Long,
      update_id: Array[Byte],
      party_id: Party,
      participant_id: ParticipantId,
      participant_permission: Int,
      participant_authorization_event: Int,
      synchronizer_id: SynchronizerId,
      record_time: Long,
      trace_context: Array[Byte],
      builder: StringInternalizingBuilderForIndexing,
  ) extends DbDto {
    override def provideStrings(): Unit = {
      builder.party.add(party_id)
      builder.participantId.add(participant_id)
      builder.synchronizerId.add(synchronizer_id)
    }
  }

  final case class GenericTopologyEvent(
      event_sequential_id: Long,
      event_offset: Long,
      update_id: Array[Byte],
      synchronizer_id: SynchronizerId,
      record_time: Long,
      event_type: Int,
      payload: Array[Byte],
      trace_context: Array[Byte],
      builder: StringInternalizingBuilderForIndexing,
  ) extends DbDto {
    override def provideStrings(): Unit =
      builder.synchronizerId.add(synchronizer_id)
  }

  final case class CommandCompletion(
      completion_offset: Long,
      record_time: Long,
      publication_time: Long,
      user_id: UserId,
      submitters: Set[Party],
      command_id: String,
      update_id: Option[Array[Byte]],
      rejection_status_code: Option[Int],
      rejection_status_message: Option[String],
      rejection_status_details: Option[Array[Byte]],
      submission_id: Option[String],
      deduplication_offset: Option[Long],
      deduplication_duration_seconds: Option[Long],
      deduplication_duration_nanos: Option[Int],
      synchronizer_id: SynchronizerId,
      message_uuid: Option[String],
      is_transaction: Boolean,
      trace_context: Array[Byte],
      traffic_cost: Long,
      transaction_hash: Option[Array[Byte]] = None,
      builder: StringInternalizingBuilderForIndexing,
  ) extends DbDto {
    override def provideStrings(): Unit = {
      builder.userId.add(user_id)
      submitters.foreach(builder.party.add)
      builder.synchronizerId.add(synchronizer_id)
    }
  }

  final case class StringInterningDto(
      internalId: Int,
      externalString: String,
  ) extends DbDto {
    override def builder: StringInternalizingBuilderForIndexing =
      throw new UnsupportedOperationException()
    override def provideStrings(): Unit = ()
  }

  object StringInterningDto {
    def from(entry: (Int, String)): StringInterningDto =
      StringInterningDto(entry._1, entry._2)
  }

  final case class TransactionMeta(
      update_id: Array[Byte],
      event_offset: Long,
      publication_time: Long,
      record_time: Long,
      synchronizer_id: SynchronizerId,
      event_sequential_id_first: Long,
      event_sequential_id_last: Long,
      transaction_hash: Option[Array[Byte]],
      builder: StringInternalizingBuilderForIndexing,
  ) extends DbDto {
    override def provideStrings(): Unit =
      builder.synchronizerId.add(synchronizer_id)
  }

  final case class SequencerIndexMoved(
      synchronizerId: SynchronizerId,
      builder: StringInternalizingBuilderForIndexing,
  ) extends DbDto {
    override def provideStrings(): Unit =
      builder.synchronizerId.add(synchronizerId)
  }

  final case class AcsCommitment(
      event_sequential_id: Long,
      event_offset: Long,
      update_id: Array[Byte],
      synchronizer_id: SynchronizerId,
      record_time: Long,
      payload: Array[Byte],
      trace_context: Array[Byte],
      builder: StringInternalizingBuilderForIndexing,
  ) extends DbDto {
    override def provideStrings(): Unit =
      builder.synchronizerId.add(synchronizer_id)
  }

  def createDbDtos(
      // update related columns
      event_offset: Long,
      update_id: Array[Byte],
      workflow_id: Option[String],
      command_id: Option[String],
      submitters: Option[Set[Party]],
      record_time: Long,
      synchronizer_id: SynchronizerId,
      trace_context: Array[Byte],
      external_transaction_hash: Option[Array[Byte]],
      traffic_cost: Option[Long],

      // event related columns
      event_sequential_id: Long,
      node_id: Int,
      additional_witnesses: Set[Party],
      representative_package_id: PackageId,

      // contract related columns
      notPersistedContractId: ContractId,
      internal_contract_id: Long,
      create_key_hash: Option[String],
      notPersistedContractKey: Option[GlobalKey],
  )(
      stakeholders: Set[Party],
      template_id: NameTypeConRef,
  )(implicit builder: StringInternalizingBuilderForIndexing): Iterator[DbDto] =
    Iterator(
      EventActivate(
        // update related columns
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
        // event related columns
        event_type = PersistentEventType.Create.asInt,
        event_sequential_id = event_sequential_id,
        node_id = node_id,
        additional_witnesses = Some(additional_witnesses),
        source_synchronizer_id = None,
        reassignment_counter = None,
        reassignment_id = None,
        representative_package_id = representative_package_id,
        participant_event_category = None,
        // contract related columns
        notPersistedContractId = notPersistedContractId,
        internal_contract_id = internal_contract_id,
        create_key_hash = create_key_hash,
        notPersistedContractKey = notPersistedContractKey,
        builder = builder,
      )
    ) ++ idFilters(
      event_sequential_id = event_sequential_id,
      template_id = template_id,
      party_ids = stakeholders.iterator,
    )(_.activateStakeholder) ++ idFilters(
      event_sequential_id = event_sequential_id,
      template_id = template_id,
      party_ids = additional_witnesses.iterator,
    )(_.activateWitness)

  def assignDbDtos(
      // update related columns
      event_offset: Long,
      update_id: Array[Byte],
      workflow_id: Option[String],
      command_id: Option[String],
      submitter: Option[Party],
      record_time: Long,
      synchronizer_id: SynchronizerId,
      trace_context: Array[Byte],
      traffic_cost: Option[Long],

      // event related columns
      event_sequential_id: Long,
      node_id: Int,
      source_synchronizer_id: SynchronizerId,
      reassignment_counter: Long,
      reassignment_id: Array[Byte],
      representative_package_id: PackageId,

      // contract related columns
      notPersistedContractId: ContractId,
      internal_contract_id: Long,
      create_key_hash: Option[String],
      notPersistedContractKey: Option[GlobalKey],
  )(
      stakeholders: Set[Party],
      template_id: NameTypeConRef,
  )(implicit builder: StringInternalizingBuilderForIndexing): Iterator[DbDto] =
    Iterator(
      EventActivate(
        // update related columns
        event_offset = event_offset,
        update_id = update_id,
        workflow_id = workflow_id,
        command_id = command_id,
        submitters = submitter.map(Set(_)),
        record_time = record_time,
        synchronizer_id = synchronizer_id,
        trace_context = trace_context,
        external_transaction_hash = None,
        event_type = PersistentEventType.Assign.asInt,
        traffic_cost = traffic_cost,
        // event related columns
        event_sequential_id = event_sequential_id,
        node_id = node_id,
        additional_witnesses = None,
        source_synchronizer_id = Some(source_synchronizer_id),
        reassignment_counter = Some(reassignment_counter),
        reassignment_id = Some(reassignment_id),
        representative_package_id = representative_package_id,
        participant_event_category = None,
        // contract related columns
        notPersistedContractId = notPersistedContractId,
        internal_contract_id = internal_contract_id,
        create_key_hash = create_key_hash,
        notPersistedContractKey = notPersistedContractKey,
        builder = builder,
      )
    ) ++ idFilters(
      event_sequential_id = event_sequential_id,
      template_id = template_id,
      party_ids = stakeholders.iterator,
    )(_.activateStakeholder)

  def addedEventDbDtos(
      // update related columns
      event_offset: Long,
      update_id: Array[Byte],
      workflow_id: Option[String],
      record_time: Long,
      synchronizer_id: SynchronizerId,
      trace_context: Array[Byte],

      // event related columns
      event_sequential_id: Long,
      node_id: Int,
      reassignment_counter: Long,
      representative_package_id: PackageId,
      participant_event_category: Int,

      // contract related columns
      notPersistedContractId: ContractId,
      internal_contract_id: Long,
      create_key_hash: Option[String],
      notPersistedContractKey: Option[GlobalKey],
  )(party_ids: Set[Party], template_id: NameTypeConRef)(implicit
      builder: StringInternalizingBuilderForIndexing
  ): Iterator[DbDto] =
    Iterator(
      EventActivate(
        // update related columns
        event_offset = event_offset,
        update_id = update_id,
        workflow_id = workflow_id,
        command_id = None,
        submitters = None,
        record_time = record_time,
        synchronizer_id = synchronizer_id,
        trace_context = trace_context,
        external_transaction_hash = None,
        traffic_cost = None,
        // event related columns
        event_type = PersistentEventType.Add.asInt,
        event_sequential_id = event_sequential_id,
        node_id = node_id,
        additional_witnesses = None,
        source_synchronizer_id = None,
        reassignment_counter = Some(reassignment_counter),
        reassignment_id = None,
        representative_package_id = representative_package_id,
        participant_event_category = Some(participant_event_category),
        // contract related columns
        notPersistedContractId = notPersistedContractId,
        internal_contract_id = internal_contract_id,
        create_key_hash = create_key_hash,
        notPersistedContractKey = notPersistedContractKey,
        builder = builder,
      )
    ) ++ idFilters(
      event_sequential_id = event_sequential_id,
      template_id = template_id,
      party_ids = party_ids.iterator,
    )(_.activateStakeholder)

  def consumingExerciseDbDtos(
      // update related columns
      event_offset: Long,
      update_id: Array[Byte],
      workflow_id: Option[String],
      command_id: Option[String],
      submitters: Option[Set[Party]],
      record_time: Long,
      synchronizer_id: SynchronizerId,
      trace_context: Array[Byte],
      external_transaction_hash: Option[Array[Byte]],
      traffic_cost: Option[Long],

      // event related columns
      event_sequential_id: Long,
      node_id: Int,
      deactivated_event_sequential_id: Option[Long],
      additional_witnesses: Set[Party],
      exercise_choice: ChoiceName,
      exercise_choice_interface_id: Option[Identifier],
      exercise_argument: Array[Byte],
      exercise_result: Option[Array[Byte]],
      exercise_actors: Set[Party],
      exercise_last_descendant_node_id: Int,
      exercise_argument_compression: Option[Int],
      exercise_result_compression: Option[Int],

      // contract related columns
      contract_id: ContractId,
      internal_contract_id: Option[Long],
      template_id: NameTypeConRef,
      package_id: PackageId,
      stakeholders: Set[Party],
      ledger_effective_time: Long,
      notPersistedContractKey: Option[GlobalKey],
  )(implicit builder: StringInternalizingBuilderForIndexing): Iterator[DbDto] =
    Iterator(
      EventDeactivate(
        // update related columns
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
        // event related columns
        event_type = PersistentEventType.ConsumingExercise.asInt,
        event_sequential_id = event_sequential_id,
        node_id = node_id,
        deactivated_event_sequential_id = deactivated_event_sequential_id,
        additional_witnesses = Some(additional_witnesses),
        exercise_choice = Some(exercise_choice),
        exercise_choice_interface_id = exercise_choice_interface_id,
        exercise_argument = Some(exercise_argument),
        exercise_result = exercise_result,
        exercise_actors = Some(exercise_actors),
        exercise_last_descendant_node_id = Some(exercise_last_descendant_node_id),
        exercise_argument_compression = exercise_argument_compression,
        exercise_result_compression = exercise_result_compression,
        reassignment_id = None,
        assignment_exclusivity = None,
        target_synchronizer_id = None,
        reassignment_counter = None,
        participant_event_category = None,
        // contract related columns
        contract_id = contract_id,
        internal_contract_id = internal_contract_id,
        template_id = template_id,
        package_id = package_id,
        stakeholders = stakeholders,
        ledger_effective_time = Some(ledger_effective_time),
        notPersistedContractKey = notPersistedContractKey,
        builder = builder,
      )
    ) ++ idFilters(
      event_sequential_id = event_sequential_id,
      template_id = template_id,
      party_ids = stakeholders.iterator,
    )(_.deactivateStakeholder) ++ idFilters(
      event_sequential_id = event_sequential_id,
      template_id = template_id,
      party_ids = additional_witnesses.iterator,
    )(_.deactivateWitness)

  def unassignDbDtos(
      // update related columns
      event_offset: Long,
      update_id: Array[Byte],
      workflow_id: Option[String],
      command_id: Option[String],
      submitter: Option[Party],
      record_time: Long,
      synchronizer_id: SynchronizerId,
      trace_context: Array[Byte],
      traffic_cost: Option[Long],

      // event related columns
      event_sequential_id: Long,
      node_id: Int,
      deactivated_event_sequential_id: Option[Long],
      reassignment_id: Array[Byte],
      assignment_exclusivity: Option[Long],
      target_synchronizer_id: SynchronizerId,
      reassignment_counter: Long,

      // contract related columns
      contract_id: ContractId,
      internal_contract_id: Option[Long],
      template_id: NameTypeConRef,
      package_id: PackageId,
      stakeholders: Set[Party],
      notPersistedContractKey: Option[GlobalKey],
  )(implicit builder: StringInternalizingBuilderForIndexing): Iterator[DbDto] =
    Iterator(
      EventDeactivate(
        // update related columns
        event_offset = event_offset,
        update_id = update_id,
        workflow_id = workflow_id,
        command_id = command_id,
        submitters = submitter.map(Set(_)),
        record_time = record_time,
        synchronizer_id = synchronizer_id,
        trace_context = trace_context,
        external_transaction_hash = None,
        traffic_cost = traffic_cost,
        // event related columns
        event_type = PersistentEventType.Unassign.asInt,
        event_sequential_id = event_sequential_id,
        node_id = node_id,
        deactivated_event_sequential_id = deactivated_event_sequential_id,
        additional_witnesses = None,
        exercise_choice = None,
        exercise_choice_interface_id = None,
        exercise_argument = None,
        exercise_result = None,
        exercise_actors = None,
        exercise_last_descendant_node_id = None,
        exercise_argument_compression = None,
        exercise_result_compression = None,
        reassignment_id = Some(reassignment_id),
        assignment_exclusivity = assignment_exclusivity,
        target_synchronizer_id = Some(target_synchronizer_id),
        reassignment_counter = Some(reassignment_counter),
        participant_event_category = None,
        // contract related columns
        contract_id = contract_id,
        internal_contract_id = internal_contract_id,
        template_id = template_id,
        package_id = package_id,
        stakeholders = stakeholders,
        ledger_effective_time = None,
        notPersistedContractKey = notPersistedContractKey,
        builder = builder,
      )
    ) ++ idFilters(
      event_sequential_id = event_sequential_id,
      template_id = template_id,
      party_ids = stakeholders.iterator,
    )(_.deactivateStakeholder)

  def removedEventDbDtos(
      // update related columns
      event_offset: Long,
      update_id: Array[Byte],
      workflow_id: Option[String],
      record_time: Long,
      synchronizer_id: SynchronizerId,
      trace_context: Array[Byte],

      // event related columns
      event_sequential_id: Long,
      node_id: Int,
      deactivated_event_sequential_id: Option[Long],
      exercise_actors: Option[Set[Party]],
      reassignment_counter: Long,
      participant_event_category: Int,

      // contract related columns
      contract_id: ContractId,
      internal_contract_id: Option[Long],
      template_id: NameTypeConRef,
      package_id: PackageId,
      stakeholders: Set[Party],
      notPersistedContractKey: Option[GlobalKey],
  )(implicit builder: StringInternalizingBuilderForIndexing): Iterator[DbDto] =
    Iterator(
      EventDeactivate(
        // update related columns
        event_offset = event_offset,
        update_id = update_id,
        workflow_id = workflow_id,
        command_id = None,
        submitters = None,
        record_time = record_time,
        synchronizer_id = synchronizer_id,
        trace_context = trace_context,
        external_transaction_hash = None,
        traffic_cost = None,
        // event related columns
        event_type = PersistentEventType.Remove.asInt,
        event_sequential_id = event_sequential_id,
        node_id = node_id,
        deactivated_event_sequential_id = deactivated_event_sequential_id,
        additional_witnesses = None,
        exercise_choice = None,
        exercise_choice_interface_id = None,
        exercise_argument = None,
        exercise_result = None,
        exercise_actors = exercise_actors,
        exercise_last_descendant_node_id = None,
        exercise_argument_compression = None,
        exercise_result_compression = None,
        reassignment_id = None,
        assignment_exclusivity = None,
        target_synchronizer_id = None,
        reassignment_counter = Some(reassignment_counter),
        participant_event_category = Some(participant_event_category),
        // contract related columns
        contract_id = contract_id,
        internal_contract_id = internal_contract_id,
        template_id = template_id,
        package_id = package_id,
        stakeholders = stakeholders,
        ledger_effective_time = None,
        notPersistedContractKey = notPersistedContractKey,
        builder = builder,
      )
    ) ++ idFilters(
      event_sequential_id = event_sequential_id,
      template_id = template_id,
      party_ids = stakeholders.iterator,
    )(_.deactivateStakeholder)

  def witnessedCreateDbDtos(
      // update related columns
      event_offset: Long,
      update_id: Array[Byte],
      workflow_id: Option[String],
      command_id: Option[String],
      submitters: Option[Set[Party]],
      record_time: Long,
      synchronizer_id: SynchronizerId,
      trace_context: Array[Byte],
      external_transaction_hash: Option[Array[Byte]],
      traffic_cost: Option[Long],

      // event related columns
      event_sequential_id: Long,
      node_id: Int,
      additional_witnesses: Set[Party],
      representative_package_id: PackageId,

      // contract related columns
      internal_contract_id: Long,
  )(template_id: NameTypeConRef)(implicit
      builder: StringInternalizingBuilderForIndexing
  ): Iterator[DbDto] =
    Iterator(
      EventVariousWitnessed(
        // update related columns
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

        // event related columns
        event_type = PersistentEventType.WitnessedCreate.asInt,
        event_sequential_id = event_sequential_id,
        node_id = node_id,
        additional_witnesses = additional_witnesses,
        consuming = None,
        exercise_choice = None,
        exercise_choice_interface_id = None,
        exercise_argument = None,
        exercise_result = None,
        exercise_actors = None,
        exercise_last_descendant_node_id = None,
        exercise_argument_compression = None,
        exercise_result_compression = None,
        representative_package_id = Some(representative_package_id),

        // contract related columns
        contract_id = None,
        internal_contract_id = Some(internal_contract_id),
        template_id = None,
        package_id = None,
        ledger_effective_time = None,
        builder = builder,
      )
    ) ++ idFilters(
      event_sequential_id = event_sequential_id,
      template_id = template_id,
      party_ids = additional_witnesses.iterator,
    )(_.variousWitness)

  def witnessedExercisedDbDtos(
      // update related columns
      event_offset: Long,
      update_id: Array[Byte],
      workflow_id: Option[String],
      command_id: Option[String],
      submitters: Option[Set[Party]],
      record_time: Long,
      synchronizer_id: SynchronizerId,
      trace_context: Array[Byte],
      external_transaction_hash: Option[Array[Byte]],
      traffic_cost: Option[Long],

      // event related columns
      event_sequential_id: Long,
      node_id: Int,
      additional_witnesses: Set[Party],
      consuming: Boolean,
      exercise_choice: ChoiceName,
      exercise_choice_interface_id: Option[Identifier],
      exercise_argument: Array[Byte],
      exercise_result: Option[Array[Byte]],
      exercise_actors: Set[Party],
      exercise_last_descendant_node_id: Int,
      exercise_argument_compression: Option[Int],
      exercise_result_compression: Option[Int],

      // contract related columns
      contract_id: ContractId,
      internal_contract_id: Option[Long],
      template_id: NameTypeConRef,
      package_id: PackageId,
      ledger_effective_time: Long,
  )(implicit builder: StringInternalizingBuilderForIndexing): Iterator[DbDto] =
    Iterator(
      EventVariousWitnessed(
        // update related columns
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

        // event related columns
        event_type =
          if (consuming) PersistentEventType.WitnessedConsumingExercise.asInt
          else PersistentEventType.NonConsumingExercise.asInt,
        event_sequential_id = event_sequential_id,
        node_id = node_id,
        additional_witnesses = additional_witnesses,
        consuming = Some(consuming),
        exercise_choice = Some(exercise_choice),
        exercise_choice_interface_id = exercise_choice_interface_id,
        exercise_argument = Some(exercise_argument),
        exercise_result = exercise_result,
        exercise_actors = Some(exercise_actors),
        exercise_last_descendant_node_id = Some(exercise_last_descendant_node_id),
        exercise_argument_compression = exercise_argument_compression,
        exercise_result_compression = exercise_result_compression,
        representative_package_id = None,

        // contract related columns
        contract_id = Some(contract_id),
        internal_contract_id = internal_contract_id,
        template_id = Some(template_id),
        package_id = Some(package_id),
        ledger_effective_time = Some(ledger_effective_time),
        builder = builder,
      )
    ) ++ idFilters(
      event_sequential_id = event_sequential_id,
      template_id = template_id,
      party_ids = additional_witnesses.iterator,
    )(_.variousWitness)

  def idFilters(
      party_ids: Iterator[Party],
      template_id: NameTypeConRef,
      event_sequential_id: Long,
  )(
      toIdFilterDbDto: IdFilter => IdFilterDbDto
  )(implicit builder: StringInternalizingBuilderForIndexing): Iterator[IdFilterDbDto] =
    party_ids
      .take(1)
      .map(party_id =>
        IdFilter(
          event_sequential_id = event_sequential_id,
          template_id = template_id,
          party_id = party_id,
          first_per_sequential_id = true,
          builder = builder,
        )
      )
      .++(
        party_ids.map(party_id =>
          IdFilter(
            event_sequential_id = event_sequential_id,
            template_id = template_id,
            party_id = party_id,
            first_per_sequential_id = false,
            builder = builder,
          )
        )
      )
      .map(toIdFilterDbDto)
}
