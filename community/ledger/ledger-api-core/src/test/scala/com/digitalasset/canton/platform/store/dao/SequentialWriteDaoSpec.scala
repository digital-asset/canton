// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.store.dao

import com.daml.metrics.DatabaseMetrics
import com.digitalasset.canton.concurrent.DirectExecutionContext.directExecutionContext
import com.digitalasset.canton.crypto.HashAlgorithm.Sha256
import com.digitalasset.canton.crypto.{Hash, HashPurpose}
import com.digitalasset.canton.data.{CantonTimestamp, Offset}
import com.digitalasset.canton.ledger.participant.state
import com.digitalasset.canton.ledger.participant.state.Update
import com.digitalasset.canton.ledger.participant.state.Update.TopologyTransactionEffective
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.logging.LoggingContextWithTrace
import com.digitalasset.canton.metrics.LedgerApiServerMetrics
import com.digitalasset.canton.platform.store.backend.ParameterStorageBackend.AchsLastPointers
import com.digitalasset.canton.platform.store.backend.{
  DbDto,
  IngestionStorageBackend,
  LedgerEnd,
  ParameterStorageBackend,
}
import com.digitalasset.canton.platform.store.cache.MutableLedgerEndCache
import com.digitalasset.canton.platform.store.dao.SequentialWriteDaoSpec.*
import com.digitalasset.canton.platform.store.interning.{
  ExternalStringLookup,
  InternalIdLookup,
  LookupInternalIfExistsDomain,
  StringExternalizingProvider,
  StringInternalizingBuilderDomainForIndexing,
  StringInternalizingBuilderForIndexing,
  StringInternalizingProvider,
  StringInterningDomain,
  UpdatingStringInterning,
}
import com.digitalasset.canton.protocol.TestUpdateId
import com.digitalasset.canton.topology.SynchronizerId
import com.digitalasset.canton.tracing.SerializableTraceContextConverter.SerializableTraceContextExtension
import com.digitalasset.canton.tracing.{SerializableTraceContext, TraceContext}
import com.digitalasset.canton.util.Mutex
import com.digitalasset.daml.lf.data.Ref
import com.digitalasset.daml.lf.data.Ref.{NameTypeConRef, PackageId, Party, UserId}
import com.digitalasset.daml.lf.value.Value.ContractId
import com.google.protobuf.ByteString
import org.mockito.MockitoSugar.mock
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.sql.Connection
import java.util.UUID
import scala.concurrent.Future

class SequentialWriteDaoSpec extends AnyFlatSpec with Matchers with ScalaFutures {

  behavior of "SequentialWriteDaoImpl"

  private implicit val loggingContext: LoggingContextWithTrace = LoggingContextWithTrace.ForTesting
  private val lock = new Mutex()

  it should "store correctly in a happy path case" in {
    val storageBackendCaptor =
      new StorageBackendCaptor(Some(LedgerEnd(offset(1), 5, 1, CantonTimestamp.MinValue, Map())))
    val ledgerEndCache = MutableLedgerEndCache()
    val testee = SequentialWriteDaoImpl(
      parameterStorageBackend = storageBackendCaptor,
      ingestionStorageBackend = storageBackendCaptor,
      updateToDbDtos = updateToDbDtoFixture,
      ledgerEndCache = ledgerEndCache,
      stringInterning = new StringInterningFixture(lastStringInterningId = 1),
      dbDispatcher = dbDispatcherFixture,
      metrics = LedgerApiServerMetrics.ForTesting,
    )(directExecutionContext)
    testee.store(offset(2L), singlePartyFixture).futureValue
    ledgerEndCache().map(_.lastOffset) shouldBe Some(offset(2L))
    ledgerEndCache().map(_.lastEventSeqId) shouldBe Some(6L)
    testee.store(offset(3L), allEventsFixture).futureValue
    ledgerEndCache().map(_.lastOffset) shouldBe Some(offset(3L))
    ledgerEndCache().map(_.lastEventSeqId) shouldBe Some(8L)
    testee.store(offset(4L), None).futureValue
    ledgerEndCache().map(_.lastOffset) shouldBe Some(offset(4L))
    ledgerEndCache().map(_.lastEventSeqId) shouldBe Some(8L)
    testee.store(offset(5L), partyAndCreateFixture).futureValue
    ledgerEndCache().map(_.lastOffset) shouldBe Some(offset(5L))
    ledgerEndCache().map(_.lastEventSeqId) shouldBe Some(10L)

    storageBackendCaptor
      .captured(0)
      .asInstanceOf[DbDto.EventPartyToParticipant]
      .event_sequential_id shouldBe 6
    storageBackendCaptor
      .captured(1) shouldBe LedgerEnd(
      offset(2L),
      6,
      1,
      CantonTimestamp.MinValue,
      Map(),
    )
    storageBackendCaptor
      .captured(2)
      .asInstanceOf[DbDto.EventActivate]
      .event_sequential_id shouldBe 7
    storageBackendCaptor
      .captured(3)
      .asInstanceOf[DbDto.IdFilterActivateStakeholder]
      .idFilter
      .event_sequential_id shouldBe 7
    storageBackendCaptor
      .captured(4)
      .asInstanceOf[DbDto.IdFilterActivateStakeholder]
      .idFilter
      .event_sequential_id shouldBe 7
    storageBackendCaptor
      .captured(5)
      .asInstanceOf[DbDto.EventDeactivate]
      .event_sequential_id shouldBe 8
    storageBackendCaptor
      .captured(6) shouldBe LedgerEnd(
      offset(3L),
      8,
      1,
      CantonTimestamp.MinValue,
      Map(),
    )
    storageBackendCaptor
      .captured(7) shouldBe LedgerEnd(
      offset(4L),
      8,
      1,
      CantonTimestamp.MinValue,
      Map(),
    )
    storageBackendCaptor
      .captured(8)
      .asInstanceOf[DbDto.EventPartyToParticipant]
      .event_sequential_id shouldBe 9
    storageBackendCaptor
      .captured(9)
      .asInstanceOf[DbDto.EventActivate]
      .event_sequential_id shouldBe 10
    storageBackendCaptor
      .captured(10) shouldBe LedgerEnd(
      offset(5L),
      10,
      1,
      CantonTimestamp.MinValue,
      Map(),
    )
    storageBackendCaptor.captured should have size 11
  }

  it should "start event_seq_id from 1" in {
    val storageBackendCaptor = new StorageBackendCaptor(LedgerEnd.beforeBegin)
    val ledgerEndCache = MutableLedgerEndCache()
    val testee = SequentialWriteDaoImpl(
      parameterStorageBackend = storageBackendCaptor,
      ingestionStorageBackend = storageBackendCaptor,
      updateToDbDtos = updateToDbDtoFixture,
      ledgerEndCache = ledgerEndCache,
      stringInterning = new StringInterningFixture(lastStringInterningId = 0),
      dbDispatcher = dbDispatcherFixture,
      metrics = LedgerApiServerMetrics.ForTesting,
    )(directExecutionContext)
    testee.store(offset(3L), None).futureValue
    ledgerEndCache().map(_.lastOffset) shouldBe Some(offset(3L))
    ledgerEndCache().map(_.lastEventSeqId) shouldBe Some(0L)
    testee.store(offset(4L), partyAndCreateFixture).futureValue
    ledgerEndCache().map(_.lastOffset) shouldBe Some(offset(4L))
    ledgerEndCache().map(_.lastEventSeqId) shouldBe Some(2L)

    storageBackendCaptor
      .captured(0) shouldBe LedgerEnd(
      offset(3L),
      0,
      0,
      CantonTimestamp.MinValue,
      Map(),
    )
    storageBackendCaptor
      .captured(1)
      .asInstanceOf[DbDto.EventPartyToParticipant]
      .event_sequential_id shouldBe 1
    storageBackendCaptor
      .captured(2)
      .asInstanceOf[DbDto.EventActivate]
      .event_sequential_id shouldBe 2
    storageBackendCaptor
      .captured(3) shouldBe LedgerEnd(
      offset(4L),
      2,
      0,
      CantonTimestamp.MinValue,
      Map(),
    )
    storageBackendCaptor.captured should have size 4
  }

  class StorageBackendCaptor(initialLedgerEnd: Option[LedgerEnd])
      extends IngestionStorageBackend[Vector[DbDto]]
      with ParameterStorageBackend {

    var captured: Vector[Any] = Vector.empty

    override def batch(dbDtos: Vector[DbDto]): Vector[DbDto] =
      dbDtos

    override def insertBatch(connection: Connection, batch: Vector[DbDto]): Unit = (
      lock.exclusive {
        connection shouldBe someConnection
        captured = captured ++ batch
      }
    )

    override def deletePartiallyIngestedData(
        ledgerEnd: Option[LedgerEnd]
    )(
        connection: Connection
    ): Unit =
      throw new UnsupportedOperationException

    override def updateLedgerEnd(
        params: LedgerEnd
    )(connection: Connection): Unit =
      (lock.exclusive {
        connection shouldBe someConnection
        captured = captured :+ params
      })

    private var ledgerEndCalled = false
    override def ledgerEnd(
        connection: Connection
    ): Option[LedgerEnd] =
      (lock.exclusive {
        connection shouldBe someConnection
        ledgerEndCalled shouldBe false
        ledgerEndCalled = true
        initialLedgerEnd
      })

    override def initializeParameters(
        params: ParameterStorageBackend.IdentityParams
    )(
        connection: Connection
    )(implicit traceContext: TraceContext): Unit =
      throw new UnsupportedOperationException

    override def ledgerIdentity(
        connection: Connection
    ): Option[ParameterStorageBackend.IdentityParams] =
      throw new UnsupportedOperationException

    override def updatePrunedUptoInclusive(prunedUpToInclusive: Offset)(
        connection: Connection
    ): Unit =
      throw new UnsupportedOperationException

    override def prunedUpToInclusive(connection: Connection): Option[Offset] =
      throw new UnsupportedOperationException

    override def prunedUpToInclusiveAndLedgerEnd(
        connection: Connection
    ): ParameterStorageBackend.PruneUptoInclusiveAndLedgerEnd =
      throw new UnsupportedOperationException

    override def updatePostProcessingEnd(postProcessingEnd: Option[Offset])(
        connection: Connection
    ): Unit =
      throw new UnsupportedOperationException

    override def postProcessingEnd(connection: Connection): Option[Offset] =
      throw new UnsupportedOperationException

    override def fetchAchsState(connection: Connection): Option[ParameterStorageBackend.AchsState] =
      throw new UnsupportedOperationException

    override def insertAchsState(achsState: ParameterStorageBackend.AchsState)(
        connection: Connection
    ): Unit = throw new UnsupportedOperationException

    override def updateAchsValidAt(validAt: Long)(connection: Connection): Unit =
      throw new UnsupportedOperationException

    override def updateAchsLastPointers(lastPointers: AchsLastPointers)(
        connection: Connection
    ): Unit =
      throw new UnsupportedOperationException

    override def clearAchsStateAndData()(implicit
        connection: Connection,
        traceContext: TraceContext,
    ): Unit =
      throw new UnsupportedOperationException

    override def vacuumAndReindexAchsTables()(implicit
        connection: Connection,
        traceContext: TraceContext,
    ): Unit =
      throw new UnsupportedOperationException
  }
}

object SequentialWriteDaoSpec {

  private val serializableTraceContext =
    SerializableTraceContext(TraceContext.empty).toSerializedDamlProto

  private val externalTransactionHash =
    Hash
      .digest(HashPurpose.PreparedSubmission, ByteString.copyFromUtf8("mock_hash"), Sha256)
      .unwrap
      .toByteArray

  private def offset(l: Long): Offset = Offset.tryFromLong(l)

  private def hashCid(key: String): ContractId =
    ContractId.V1(com.digitalasset.daml.lf.crypto.Hash.hashPrivateKey(key))

  private def someUpdate(key: String) = Some(
    state.Update.TopologyTransactionEffective(
      updateId = TestUpdateId(UUID.randomUUID().toString),
      events = Set(
        TopologyTransactionEffective.TopologyEvent.PartyToParticipantAuthorization(
          party = Ref.Party.assertFromString(key),
          participant = Ref.ParticipantId.assertFromString("participant"),
          authorizationEvent = TopologyTransactionEffective.AuthorizationEvent.Added(
            TopologyTransactionEffective.AuthorizationLevel.Confirmation
          ),
        )
      ),
      genericTopologyEvents = Nil,
      synchronizerId = SynchronizerId.tryFromString("invalid::deadbeef"),
      effectiveTime = CantonTimestamp.now(),
      traceContext = TraceContext.empty,
    )
  )

  private val someParty = DbDto.EventPartyToParticipant(
    event_sequential_id = 0,
    event_offset = 1,
    update_id = new Array[Byte](0),
    party_id = Ref.Party.assertFromString("party"),
    participant_id = Ref.ParticipantId.assertFromString("participant"),
    participant_permission = 1,
    participant_authorization_event = 1,
    synchronizer_id = SynchronizerId.tryFromString("x::synchronizer"),
    record_time = 1,
    trace_context = serializableTraceContext,
    builder = noOpBuilder,
  )

  private val someEventActivate = DbDto.EventActivate(
    event_offset = 1,
    update_id = new Array[Byte](0),
    command_id = None,
    workflow_id = None,
    submitters = None,
    node_id = 3,
    representative_package_id = Ref.PackageId.fromInt(3),
    create_key_hash = None,
    event_sequential_id = 0,
    synchronizer_id = SynchronizerId.tryFromString("x::synchronizer"),
    trace_context = serializableTraceContext,
    record_time = 0,
    external_transaction_hash = Some(externalTransactionHash),
    traffic_cost = Some(1565L),
    internal_contract_id = 42L,
    event_type = 1,
    additional_witnesses = Some(Set.empty),
    source_synchronizer_id = None,
    reassignment_id = None,
    reassignment_counter = None,
    participant_event_category = None,
    notPersistedContractId = hashCid("24"),
    notPersistedContractKey = None,
    builder = noOpBuilder,
  )

  private val someEventDeactivate = DbDto.EventDeactivate(
    event_offset = 1,
    update_id = new Array[Byte](0),
    ledger_effective_time = None,
    command_id = None,
    workflow_id = None,
    submitters = None,
    node_id = 3,
    contract_id = hashCid("24"),
    template_id = Ref.NameTypeConRef.assertFromString("#p:m:t"),
    package_id = Ref.PackageId.fromInt(2),
    exercise_choice = Some(Ref.ChoiceName.assertFromString("choice")),
    exercise_choice_interface_id = None,
    exercise_argument = Some(Array.empty),
    exercise_result = None,
    exercise_actors = Some(Set.empty),
    exercise_last_descendant_node_id = Some(3),
    exercise_argument_compression = None,
    exercise_result_compression = None,
    event_sequential_id = 0,
    synchronizer_id = SynchronizerId.tryFromString("x::synchronizer"),
    trace_context = serializableTraceContext,
    record_time = 0,
    external_transaction_hash = Some(externalTransactionHash),
    traffic_cost = Some(1565L),
    deactivated_event_sequential_id = None,
    event_type = 3,
    additional_witnesses = None,
    internal_contract_id = None,
    stakeholders = Set.empty,
    reassignment_id = None,
    reassignment_counter = None,
    assignment_exclusivity = None,
    participant_event_category = None,
    target_synchronizer_id = None,
    notPersistedContractKey = None,
    builder = noOpBuilder,
  )

  val singlePartyFixture: Option[Update.TopologyTransactionEffective] =
    someUpdate("singleParty")
  val partyAndCreateFixture: Option[Update.TopologyTransactionEffective] =
    someUpdate("partyAndCreate")
  val allEventsFixture: Option[Update.TopologyTransactionEffective] =
    someUpdate("allEventsFixture")

  @SuppressWarnings(Array("org.wartremover.warts.OptionPartial"))
  private val someUpdateToDbDtoFixture: Map[Ref.Party, List[DbDto]] = Map(
    Ref.Party.assertFromString("singleParty") -> List(someParty),
    Ref.Party.assertFromString("partyAndCreate") -> List(someParty, someEventActivate),
    Ref.Party.assertFromString("allEventsFixture") -> List(
      someEventActivate,
      DbDto
        .IdFilter(
          0L,
          Ref.NameTypeConRef.assertFromString("#p:m:t"),
          Ref.Party.assertFromString("party"),
          first_per_sequential_id = true,
          builder = noOpBuilder,
        )
        .activateStakeholder,
      DbDto
        .IdFilter(
          0L,
          Ref.NameTypeConRef.assertFromString("#p:m:t"),
          Ref.Party.assertFromString("party"),
          first_per_sequential_id = false,
          builder = noOpBuilder,
        )
        .activateStakeholder,
      someEventDeactivate,
    ),
  )

  private val updateToDbDtoFixture
      : StringInternalizingBuilderForIndexing => Offset => Update => Iterator[DbDto] =
    _ =>
      _ => {
        case r: Update.TopologyTransactionEffective =>
          val party = r.events
            .collectFirst {
              case pa: Update.TopologyTransactionEffective.TopologyEvent.PartyToParticipantAuthorization =>
                pa.party
            }
            .getOrElse(throw new IllegalStateException())
          someUpdateToDbDtoFixture(party).iterator
        case _ => throw new Exception
      }

  private val someConnection = mock[Connection]

  private val dbDispatcherFixture: DbDispatcher = new DbDispatcher {
    override def executeSql[T](databaseMetrics: DatabaseMetrics)(sql: Connection => T)(implicit
        loggingContext: LoggingContextWithTrace
    ): Future[T] = Future.fromTry(scala.util.Try(sql(someConnection)))

    override def executeSqlUS[T](databaseMetrics: DatabaseMetrics)(sql: Connection => T)(implicit
        loggingContext: LoggingContextWithTrace
    ): FutureUnlessShutdown[T] =
      FutureUnlessShutdown.outcomeF(executeSql(databaseMetrics)(sql))(directExecutionContext)
  }

  private def noOpBuilderWith(lastStringInterningId: Int): StringInternalizingBuilderForIndexing =
    new StringInternalizingBuilderForIndexing {
      private val noOpDomain: StringInternalizingBuilderDomainForIndexing[Any] =
        new StringInternalizingBuilderDomainForIndexing[Any] {
          override def add(t: Any): Unit = ()
          override def lookup(t: Any): Int = ???
        }
      override def templateId: StringInternalizingBuilderDomainForIndexing[NameTypeConRef] =
        noOpDomain
      override def packageId: StringInternalizingBuilderDomainForIndexing[PackageId] = noOpDomain
      override def party: StringInternalizingBuilderDomainForIndexing[Party] = noOpDomain
      override def synchronizerId: StringInternalizingBuilderDomainForIndexing[SynchronizerId] =
        noOpDomain
      override def userId: StringInternalizingBuilderDomainForIndexing[UserId] = noOpDomain
      override def participantId: StringInternalizingBuilderDomainForIndexing[Ref.ParticipantId] =
        noOpDomain
      override def choiceName: StringInternalizingBuilderDomainForIndexing[Ref.ChoiceName] =
        noOpDomain
      override def interfaceId: StringInternalizingBuilderDomainForIndexing[Ref.Identifier] =
        noOpDomain

      override def resolve(implicit traceContext: TraceContext): Future[InternalIdLookup] =
        Future.successful(new InternalIdLookup {
          override def templateId: LookupInternalIfExistsDomain[NameTypeConRef] = ???
          override def packageId: LookupInternalIfExistsDomain[PackageId] = ???
          override def party: LookupInternalIfExistsDomain[Party] = ???
          override def synchronizerId: LookupInternalIfExistsDomain[SynchronizerId] = ???
          override def userId: LookupInternalIfExistsDomain[UserId] = ???
          override def participantId: LookupInternalIfExistsDomain[Ref.ParticipantId] = ???
          override def choiceName: LookupInternalIfExistsDomain[Ref.ChoiceName] = ???
          override def interfaceId: LookupInternalIfExistsDomain[Ref.Identifier] = ???
        })

      override def internNewRawStringsForIndexing(
          recentlyInternedNewRawStrings: scala.collection.Map[String, Int]
      ): (Iterable[(Int, String)], Int) = Vector.empty -> lastStringInterningId
    }

  private lazy val noOpBuilder: StringInternalizingBuilderForIndexing = noOpBuilderWith(0)

  /** Interns no strings, so that the stored DbDtos are only the ones of the updates. Reports the
    * given last string interning id, as the string interning is kept at the persisted ledger end.
    */
  private final class StringInterningFixture(lastStringInterningId: Int)
      extends UpdatingStringInterning {
    override def templateId: StringInterningDomain[NameTypeConRef] = ???
    override def packageId: StringInterningDomain[PackageId] = ???
    override def party: StringInterningDomain[Party] = ???
    override def synchronizerId: StringInterningDomain[SynchronizerId] = ???
    override def userId: StringInterningDomain[UserId] = ???
    override def participantId: StringInterningDomain[Ref.ParticipantId] = ???
    override def choiceName: StringInterningDomain[Ref.ChoiceName] = ???
    override def interfaceId: StringInterningDomain[Ref.Identifier] = ???

    override def externalize(providers: Iterable[StringExternalizingProvider])(implicit
        traceContext: TraceContext
    ): Future[ExternalStringLookup] = ???
    override def internalize(providers: Iterable[StringInternalizingProvider])(implicit
        traceContext: TraceContext
    ): Future[InternalIdLookup] = ???

    override def update(lastStringInterningId: Option[Int])(implicit
        traceContext: TraceContext
    ): Future[Unit] = Future.unit

    override def internalizingBuilderForIndexing: StringInternalizingBuilderForIndexing =
      noOpBuilderWith(lastStringInterningId)
  }
}
