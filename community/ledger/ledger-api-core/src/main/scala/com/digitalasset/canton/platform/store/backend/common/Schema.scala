// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.store.backend.common

import com.digitalasset.canton.platform.store.backend.Conversions.IntArrayDBSerialization.encodeToByteArray
import com.digitalasset.canton.platform.store.backend.DbDto
import com.digitalasset.canton.topology.SynchronizerId
import com.digitalasset.daml.lf.data.Ref
import com.digitalasset.daml.lf.data.Ref.{ChoiceName, Identifier, NameTypeConRef, Party}

import java.sql.Connection
import scala.reflect.ClassTag

private[backend] trait Schema[From] {
  def prepareData(in: Vector[From]): Array[Array[Array[?]]]
  def executeUpdate(data: Array[Array[Array[?]]], connection: Connection): Unit
}

private[backend] object AppendOnlySchema {

  type Batch = Array[Array[Array[?]]]

  private[backend] trait FieldStrategy {
    def string[From](extractor: From => String): Field[From, String, ?] =
      StringField(extractor)

    def stringOptional[From](
        extractor: From => Option[String]
    ): Field[From, Option[String], ?] =
      StringOptional(extractor)

    def stringArray[From](
        extractor: From => Iterable[String]
    ): Field[From, Iterable[String], ?] =
      StringArray(extractor)

    def bytea[From](
        extractor: From => Array[Byte]
    ): Field[From, Array[Byte], ?] =
      Bytea(extractor)

    def byteaOptional[From](
        extractor: From => Option[Array[Byte]]
    ): Field[From, Option[Array[Byte]], ?] =
      ByteaOptional(extractor)

    def party[From <: DbDto](extractor: From => Party): Field[From, Int, ?] =
      int[From](from => from.builder.party.lookup(extractor(from)))

    def partyOptional[From <: DbDto](
        extractor: From => Option[Party]
    ): Field[From, Option[Int], ?] =
      intOptional[From](from => extractor(from).map(from.builder.party.lookup))

    def parties[From <: DbDto](
        extractor: From => Set[Party]
    ): Field[From, Array[Byte], ?] =
      bytea(from =>
        encodeToByteArray(
          extractor(from).map(from.builder.party.lookup)
        )
      )

    def partiesOptional[From <: DbDto](
        extractor: From => Option[Set[Party]]
    ): Field[From, Option[Array[Byte]], ?] =
      byteaOptional(from =>
        extractor(from)
          .map(_.map(from.builder.party.lookup))
          .map(encodeToByteArray)
      )

    def template[From <: DbDto](extractor: From => NameTypeConRef): Field[From, Int, ?] =
      int[From](from => from.builder.templateId.lookup(extractor(from)))

    def templateOptional[From <: DbDto](
        extractor: From => Option[NameTypeConRef]
    ): Field[From, Option[Int], ?] =
      intOptional[From](from => extractor(from).map(from.builder.templateId.lookup))

    def interface[From <: DbDto](extractor: From => Identifier): Field[From, Int, ?] =
      int[From](from => from.builder.interfaceId.lookup(extractor(from)))

    def interfaceOptional[From <: DbDto](
        extractor: From => Option[Identifier]
    ): Field[From, Option[Int], ?] =
      intOptional[From](from => extractor(from).map(from.builder.interfaceId.lookup))

    def choice[From <: DbDto](extractor: From => ChoiceName): Field[From, Int, ?] =
      int[From](from => from.builder.choiceName.lookup(extractor(from)))

    def choiceOptional[From <: DbDto](
        extractor: From => Option[ChoiceName]
    ): Field[From, Option[Int], ?] =
      intOptional[From](from => extractor(from).map(from.builder.choiceName.lookup))

    def synchronizerIdOptional[From <: DbDto](
        extractor: From => Option[SynchronizerId]
    ): Field[From, Option[Int], ?] =
      intOptional[From](from => extractor(from).map(from.builder.synchronizerId.lookup))

    def synchronizerId[From <: DbDto](extractor: From => SynchronizerId): Field[From, Int, ?] =
      int[From](from => from.builder.synchronizerId.lookup(extractor(from)))

    def packageId[From <: DbDto](extractor: From => Ref.PackageId): Field[From, Int, ?] =
      int[From](from => from.builder.packageId.lookup(extractor(from)))

    def packageIdOptional[From <: DbDto](
        extractor: From => Option[Ref.PackageId]
    ): Field[From, Option[Int], ?] =
      intOptional[From](from => extractor(from).map(from.builder.packageId.lookup))

    def participantId[From <: DbDto](extractor: From => Ref.ParticipantId): Field[From, Int, ?] =
      int[From](from => from.builder.participantId.lookup(extractor(from)))

    def userId[From <: DbDto](extractor: From => Ref.UserId): Field[From, Int, ?] =
      int[From](from => from.builder.userId.lookup(extractor(from)))

    def bigint[From](extractor: From => Long): Field[From, Long, ?] =
      Bigint(extractor)

    def bigintOptional[From](
        extractor: From => Option[Long]
    ): Field[From, Option[Long], ?] =
      BigintOptional(extractor)

    def smallintOptional[From](
        extractor: From => Option[Int]
    ): Field[From, Option[Int], ?] =
      SmallintOptional(extractor)

    def smallint[From](
        extractor: From => Int
    ): Field[From, Int, ?] =
      Smallint(extractor)

    def int[From](extractor: From => Int): Field[From, Int, ?] =
      Integer(extractor)

    def intOptional[From](
        extractor: From => Option[Int]
    ): Field[From, Option[Int], ?] =
      IntOptional(extractor)

    def booleanOptional[From](
        extractor: From => Option[Boolean]
    ): Field[From, Option[Boolean], ?] =
      BooleanOptional(extractor)

    def boolean[From](
        extractor: From => Boolean
    ): Field[From, Boolean, ?] =
      BooleanMandatory(extractor)

    def insert[From](tableName: String)(fields: (String, Field[From, ?, ?])*): Table[From]
  }

  def apply(fieldStrategy: FieldStrategy): Schema[DbDto] = {
    def idFilter[T <: DbDto.IdFilterDbDto](tableName: String): Table[T] =
      fieldStrategy.insert(tableName)(
        "event_sequential_id" -> fieldStrategy.bigint(_.idFilter.event_sequential_id),
        "template_id" -> fieldStrategy.template(_.idFilter.template_id),
        "party_id" -> fieldStrategy.party(_.idFilter.party_id),
        "first_per_sequential_id" -> fieldStrategy.booleanOptional(dto =>
          Option.when(dto.idFilter.first_per_sequential_id)(true)
        ),
      )

    val eventActivate: Table[DbDto.EventActivate] =
      fieldStrategy.insert("lapi_events_activate_contract")(
        // update related columns
        "event_offset" -> fieldStrategy.bigint(_.event_offset),
        "update_id" -> fieldStrategy.bytea(_.update_id),
        "workflow_id" -> fieldStrategy.stringOptional(_.workflow_id),
        "command_id" -> fieldStrategy.stringOptional(_.command_id),
        "submitters" -> fieldStrategy.partiesOptional(_.submitters),
        "record_time" -> fieldStrategy.bigint(_.record_time),
        "synchronizer_id" -> fieldStrategy.synchronizerId(_.synchronizer_id),
        "trace_context" -> fieldStrategy.bytea(_.trace_context),
        "external_transaction_hash" -> fieldStrategy.byteaOptional(
          _.external_transaction_hash
        ),
        "traffic_cost" -> fieldStrategy.bigintOptional(_.traffic_cost),

        // event related columns
        "event_type" -> fieldStrategy.smallint(_.event_type),
        "event_sequential_id" -> fieldStrategy.bigint(_.event_sequential_id),
        "node_id" -> fieldStrategy.int(_.node_id),
        "additional_witnesses" -> fieldStrategy.partiesOptional(_.additional_witnesses),
        "source_synchronizer_id" -> fieldStrategy.synchronizerIdOptional(_.source_synchronizer_id),
        "reassignment_counter" -> fieldStrategy.bigintOptional(_.reassignment_counter),
        "reassignment_id" -> fieldStrategy.byteaOptional(_.reassignment_id),
        "representative_package_id" -> fieldStrategy.packageId(_.representative_package_id),
        "participant_event_category" -> fieldStrategy.smallintOptional(
          _.participant_event_category
        ),

        // contract related columns
        "internal_contract_id" -> fieldStrategy.bigint(_.internal_contract_id),
        "create_key_hash" -> fieldStrategy.stringOptional(_.create_key_hash),
      )
    val idFilterActivateStakeholder: Table[DbDto.IdFilterActivateStakeholder] =
      idFilter("lapi_filter_activate_stakeholder")
    val idFilterActivateWitness: Table[DbDto.IdFilterActivateWitness] =
      idFilter("lapi_filter_activate_witness")

    val eventDeactivate: Table[DbDto.EventDeactivate] =
      fieldStrategy.insert("lapi_events_deactivate_contract")(
        // update related columns
        "event_offset" -> fieldStrategy.bigint(_.event_offset),
        "update_id" -> fieldStrategy.bytea(_.update_id),
        "workflow_id" -> fieldStrategy.stringOptional(_.workflow_id),
        "command_id" -> fieldStrategy.stringOptional(_.command_id),
        "submitters" -> fieldStrategy.partiesOptional(_.submitters),
        "record_time" -> fieldStrategy.bigint(_.record_time),
        "synchronizer_id" -> fieldStrategy.synchronizerId(_.synchronizer_id),
        "trace_context" -> fieldStrategy.bytea(_.trace_context),
        "external_transaction_hash" -> fieldStrategy.byteaOptional(
          _.external_transaction_hash
        ),
        "traffic_cost" -> fieldStrategy.bigintOptional(_.traffic_cost),

        // event related columns
        "event_type" -> fieldStrategy.smallint(_.event_type),
        "event_sequential_id" -> fieldStrategy.bigint(_.event_sequential_id),
        "node_id" -> fieldStrategy.int(_.node_id),
        "deactivated_event_sequential_id" -> fieldStrategy.bigintOptional(
          _.deactivated_event_sequential_id
        ),
        "additional_witnesses" -> fieldStrategy.partiesOptional(_.additional_witnesses),
        "exercise_choice" -> fieldStrategy.choiceOptional(_.exercise_choice),
        "exercise_choice_interface" -> fieldStrategy.interfaceOptional(
          _.exercise_choice_interface_id
        ),
        "exercise_argument" -> fieldStrategy.byteaOptional(_.exercise_argument),
        "exercise_result" -> fieldStrategy.byteaOptional(_.exercise_result),
        "exercise_actors" -> fieldStrategy.partiesOptional(_.exercise_actors),
        "exercise_last_descendant_node_id" -> fieldStrategy.intOptional(
          _.exercise_last_descendant_node_id
        ),
        "exercise_argument_compression" -> fieldStrategy.smallintOptional(
          _.exercise_argument_compression
        ),
        "exercise_result_compression" -> fieldStrategy.smallintOptional(
          _.exercise_result_compression
        ),
        "reassignment_id" -> fieldStrategy.byteaOptional(_.reassignment_id),
        "assignment_exclusivity" -> fieldStrategy.bigintOptional(_.assignment_exclusivity),
        "target_synchronizer_id" -> fieldStrategy.synchronizerIdOptional(_.target_synchronizer_id),
        "reassignment_counter" -> fieldStrategy.bigintOptional(_.reassignment_counter),
        "participant_event_category" -> fieldStrategy.smallintOptional(
          _.participant_event_category
        ),

        // contract related columns
        "contract_id" -> fieldStrategy.bytea(_.contract_id.toBytes.toByteArray),
        "internal_contract_id" -> fieldStrategy.bigintOptional(_.internal_contract_id),
        "template_id" -> fieldStrategy.template(_.template_id),
        "package_id" -> fieldStrategy.packageId(_.package_id),
        "stakeholders" -> fieldStrategy.parties(_.stakeholders),
        "ledger_effective_time" -> fieldStrategy.bigintOptional(_.ledger_effective_time),
      )
    val idFilterDeactivateStakeholder: Table[DbDto.IdFilterDeactivateStakeholder] =
      idFilter("lapi_filter_deactivate_stakeholder")
    val idFilterDeactivateWitness: Table[DbDto.IdFilterDeactivateWitness] =
      idFilter("lapi_filter_deactivate_witness")

    val eventVariousWitnessed: Table[DbDto.EventVariousWitnessed] =
      fieldStrategy.insert("lapi_events_various_witnessed")(
        // update related columns
        "event_offset" -> fieldStrategy.bigint(_.event_offset),
        "update_id" -> fieldStrategy.bytea(_.update_id),
        "workflow_id" -> fieldStrategy.stringOptional(_.workflow_id),
        "command_id" -> fieldStrategy.stringOptional(_.command_id),
        "submitters" -> fieldStrategy.partiesOptional(_.submitters),
        "record_time" -> fieldStrategy.bigint(_.record_time),
        "synchronizer_id" -> fieldStrategy.synchronizerId(_.synchronizer_id),
        "trace_context" -> fieldStrategy.bytea(_.trace_context),
        "external_transaction_hash" -> fieldStrategy.byteaOptional(
          _.external_transaction_hash
        ),
        "traffic_cost" -> fieldStrategy.bigintOptional(_.traffic_cost),

        // event related columns
        "event_type" -> fieldStrategy.smallint(_.event_type),
        "event_sequential_id" -> fieldStrategy.bigint(_.event_sequential_id),
        "node_id" -> fieldStrategy.int(_.node_id),
        "additional_witnesses" -> fieldStrategy.parties(_.additional_witnesses),
        "consuming" -> fieldStrategy.booleanOptional(_.consuming),
        "exercise_choice" -> fieldStrategy.choiceOptional(_.exercise_choice),
        "exercise_choice_interface" -> fieldStrategy.interfaceOptional(
          _.exercise_choice_interface_id
        ),
        "exercise_argument" -> fieldStrategy.byteaOptional(_.exercise_argument),
        "exercise_result" -> fieldStrategy.byteaOptional(_.exercise_result),
        "exercise_actors" -> fieldStrategy.partiesOptional(_.exercise_actors),
        "exercise_last_descendant_node_id" -> fieldStrategy.intOptional(
          _.exercise_last_descendant_node_id
        ),
        "exercise_argument_compression" -> fieldStrategy.smallintOptional(
          _.exercise_argument_compression
        ),
        "exercise_result_compression" -> fieldStrategy.smallintOptional(
          _.exercise_result_compression
        ),
        "representative_package_id" -> fieldStrategy.packageIdOptional(_.representative_package_id),

        // contract related columns
        "contract_id" -> fieldStrategy.byteaOptional(_.contract_id.map(_.toBytes.toByteArray)),
        "internal_contract_id" -> fieldStrategy.bigintOptional(_.internal_contract_id),
        "template_id" -> fieldStrategy.templateOptional(_.template_id),
        "package_id" -> fieldStrategy.packageIdOptional(_.package_id),
        "ledger_effective_time" -> fieldStrategy.bigintOptional(_.ledger_effective_time),
      )
    val idFilterVariousWitness: Table[DbDto.IdFilterVariousWitness] =
      idFilter("lapi_filter_various_witness")

    val partyToParticipant: Table[DbDto.EventPartyToParticipant] =
      fieldStrategy.insert("lapi_events_party_to_participant")(
        "event_sequential_id" -> fieldStrategy.bigint(_.event_sequential_id),
        "event_offset" -> fieldStrategy.bigint(_.event_offset),
        "update_id" -> fieldStrategy.bytea(_.update_id),
        "party" -> fieldStrategy.string(_.party_id),
        "party_id" -> fieldStrategy.party(_.party_id),
        "participant_id" -> fieldStrategy.participantId(_.participant_id),
        "participant_permission" -> fieldStrategy.int(_.participant_permission),
        "participant_authorization_event" -> fieldStrategy.int(
          _.participant_authorization_event
        ),
        "synchronizer_id" -> fieldStrategy.synchronizerId(_.synchronizer_id),
        "record_time" -> fieldStrategy.bigint(_.record_time),
        "trace_context" -> fieldStrategy.bytea(_.trace_context),
      )

    val genericTopologyEvent: Table[DbDto.GenericTopologyEvent] =
      fieldStrategy.insert("lapi_events_generic_topology_events")(
        "event_sequential_id" -> fieldStrategy.bigint(_.event_sequential_id),
        "event_offset" -> fieldStrategy.bigint(_.event_offset),
        "update_id" -> fieldStrategy.bytea(_.update_id),
        "synchronizer_id" -> fieldStrategy.synchronizerId(_.synchronizer_id),
        "record_time" -> fieldStrategy.bigint(_.record_time),
        "event_type" -> fieldStrategy.smallint(_.event_type),
        "payload" -> fieldStrategy.bytea(_.payload),
        "trace_context" -> fieldStrategy.bytea(_.trace_context),
      )

    val commandCompletions: Table[DbDto.CommandCompletion] =
      fieldStrategy.insert("lapi_command_completions")(
        "completion_offset" -> fieldStrategy.bigint(_.completion_offset),
        "record_time" -> fieldStrategy.bigint(_.record_time),
        "publication_time" -> fieldStrategy.bigint(_.publication_time),
        "user_id" -> fieldStrategy.userId(_.user_id),
        "submitters" -> fieldStrategy.parties(_.submitters),
        "command_id" -> fieldStrategy.string(_.command_id),
        "update_id" -> fieldStrategy.byteaOptional(_.update_id),
        "rejection_status_code" -> fieldStrategy.intOptional(_.rejection_status_code),
        "rejection_status_message" -> fieldStrategy.stringOptional(_.rejection_status_message),
        "rejection_status_details" -> fieldStrategy.byteaOptional(_.rejection_status_details),
        "submission_id" -> fieldStrategy.stringOptional(_.submission_id),
        "deduplication_offset" -> fieldStrategy.bigintOptional(_.deduplication_offset),
        "deduplication_duration_seconds" -> fieldStrategy.bigintOptional(
          _.deduplication_duration_seconds
        ),
        "deduplication_duration_nanos" -> fieldStrategy.intOptional(
          _.deduplication_duration_nanos
        ),
        "synchronizer_id" -> fieldStrategy.synchronizerId(_.synchronizer_id),
        "message_uuid" -> fieldStrategy.stringOptional(_.message_uuid),
        "is_transaction" -> fieldStrategy.boolean(_.is_transaction),
        "trace_context" -> fieldStrategy.bytea(_.trace_context),
        "traffic_cost" -> fieldStrategy.bigint(_.traffic_cost),
        "transaction_hash" -> fieldStrategy.byteaOptional(_.transaction_hash),
      )

    val stringInterningTable: Table[DbDto.StringInterningDto] =
      fieldStrategy.insert("lapi_string_interning")(
        "internal_id" -> fieldStrategy.int(_.internalId),
        "external_string" -> fieldStrategy.string(_.externalString),
      )

    val transactionMeta: Table[DbDto.TransactionMeta] =
      fieldStrategy.insert("lapi_update_meta")(
        "update_id" -> fieldStrategy.bytea(_.update_id),
        "event_offset" -> fieldStrategy.bigint(_.event_offset),
        "publication_time" -> fieldStrategy.bigint(_.publication_time),
        "record_time" -> fieldStrategy.bigint(_.record_time),
        "synchronizer_id" -> fieldStrategy.synchronizerId(_.synchronizer_id),
        "event_sequential_id_first" -> fieldStrategy.bigint(_.event_sequential_id_first),
        "event_sequential_id_last" -> fieldStrategy.bigint(_.event_sequential_id_last),
        "transaction_hash" -> fieldStrategy.byteaOptional(_.transaction_hash),
      )

    val acsCommitments: Table[DbDto.AcsCommitment] =
      fieldStrategy.insert("lapi_events_acs_commitments")(
        "event_sequential_id" -> fieldStrategy.bigint(_.event_sequential_id),
        "event_offset" -> fieldStrategy.bigint(_.event_offset),
        "update_id" -> fieldStrategy.bytea(_.update_id),
        "synchronizer_id" -> fieldStrategy.synchronizerId(_.synchronizer_id),
        "record_time" -> fieldStrategy.bigint(_.record_time),
        "payload" -> fieldStrategy.bytea(_.payload),
        "trace_context" -> fieldStrategy.bytea(_.trace_context),
      )

    val executes: Seq[Array[Array[?]] => Connection => Unit] = List(
      eventActivate.executeUpdate,
      idFilterActivateStakeholder.executeUpdate,
      idFilterActivateWitness.executeUpdate,
      eventDeactivate.executeUpdate,
      idFilterDeactivateStakeholder.executeUpdate,
      idFilterDeactivateWitness.executeUpdate,
      eventVariousWitnessed.executeUpdate,
      idFilterVariousWitness.executeUpdate,
      partyToParticipant.executeUpdate,
      genericTopologyEvent.executeUpdate,
      commandCompletions.executeUpdate,
      stringInterningTable.executeUpdate,
      transactionMeta.executeUpdate,
      acsCommitments.executeUpdate,
    )

    new Schema[DbDto] {
      override def prepareData(in: Vector[DbDto]): Array[Array[Array[?]]] = {
        def collectWithFilter[T <: DbDto: ClassTag](filter: T => Boolean): Vector[T] =
          in.collect { case dbDto: T if filter(dbDto) => dbDto }
        def collect[T <: DbDto: ClassTag]: Vector[T] = collectWithFilter[T](_ => true)
        import DbDto.*
        Array(
          eventActivate.prepareData(collect[EventActivate]),
          idFilterActivateStakeholder.prepareData(collect[IdFilterActivateStakeholder]),
          idFilterActivateWitness.prepareData(collect[IdFilterActivateWitness]),
          eventDeactivate.prepareData(collect[EventDeactivate]),
          idFilterDeactivateStakeholder.prepareData(collect[IdFilterDeactivateStakeholder]),
          idFilterDeactivateWitness.prepareData(collect[IdFilterDeactivateWitness]),
          eventVariousWitnessed.prepareData(collect[EventVariousWitnessed]),
          idFilterVariousWitness.prepareData(collect[IdFilterVariousWitness]),
          partyToParticipant.prepareData(collect[EventPartyToParticipant]),
          genericTopologyEvent.prepareData(collect[GenericTopologyEvent]),
          commandCompletions.prepareData(collect[CommandCompletion]),
          stringInterningTable.prepareData(collect[StringInterningDto]),
          transactionMeta.prepareData(collect[TransactionMeta]),
          acsCommitments.prepareData(collect[AcsCommitment]),
        )
      }

      override def executeUpdate(data: Array[Array[Array[?]]], connection: Connection): Unit =
        executes.zip(data).foreach { case (execute, data) =>
          execute(data)(connection)
        }
    }
  }
}
