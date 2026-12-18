// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.indexer.parallel

import com.daml.metrics.DatabaseMetrics
import com.digitalasset.canton.config.RequireTypes.NonNegativeLong
import com.digitalasset.canton.data.{CantonTimestamp, LedgerTimeBoundaries, Offset}
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.ledger.participant.state
import com.digitalasset.canton.ledger.participant.state.Update.TransactionAccepted.RepresentativePackageId.SameAsContractPackageId
import com.digitalasset.canton.ledger.participant.state.Update.{
  ContractInfo,
  RepairParticipantEventUpdate,
  TopologyTransactionEffective,
}
import com.digitalasset.canton.ledger.participant.state.{
  IndexingWatermark,
  ParticipantEvent,
  Reassignment,
  ReassignmentInfo,
  RepairIndex,
  SynchronizerIndex,
  TestAcsChangeFactory,
  TransactionMeta,
  Update,
}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.logging.SuppressionRule.LoggerNameContains
import com.digitalasset.canton.logging.{
  LoggingContextWithTrace,
  NamedLogging,
  SuppressingLogger,
  SuppressionRule,
  TracedLogger,
}
import com.digitalasset.canton.metrics.LedgerApiServerMetrics
import com.digitalasset.canton.participant.store.PersistedContractInstance
import com.digitalasset.canton.platform.config.StringInterningConfig
import com.digitalasset.canton.platform.indexer.ha.TestConnection
import com.digitalasset.canton.platform.indexer.parallel.ParallelIndexerSubscription.{
  ActivationRef,
  DbBatch,
  ProcessingBatch,
  SynCon,
  TailBatch,
  UpdateBatch,
  ZeroLedgerEnd,
}
import com.digitalasset.canton.platform.store.LedgerApiContractStore
import com.digitalasset.canton.platform.store.backend.{
  DbDto,
  LedgerEnd,
  PersistentEventType,
  PersistentParticipantEventUpdateCategory,
  ScalatestEqualityHelpers,
}
import com.digitalasset.canton.platform.store.cache.MutableLedgerEndCache
import com.digitalasset.canton.platform.store.dao.DbDispatcher
import com.digitalasset.canton.platform.store.dao.events.ContractStateEvent
import com.digitalasset.canton.platform.store.interning.{
  InternalIdLookup,
  RawStringInterningReader,
  StringInternalizingBuilderDomainForIndexing,
  StringInternalizingBuilderForIndexing,
  StringInterningImpl,
}
import com.digitalasset.canton.protocol.{
  ContractInstance,
  ExampleContractFactory,
  LfContractId,
  ReassignmentId,
  TestUpdateId,
}
import com.digitalasset.canton.time.SimClock
import com.digitalasset.canton.topology.SynchronizerId
import com.digitalasset.canton.tracing.SerializableTraceContextConverter.SerializableTraceContextExtension
import com.digitalasset.canton.tracing.{SerializableTraceContext, TraceContext, W3CTraceContext}
import com.digitalasset.canton.util.ReassignmentTag
import com.digitalasset.canton.{HasExecutionContext, RepairCounter}
import com.digitalasset.daml.lf.crypto
import com.digitalasset.daml.lf.crypto.Hash
import com.digitalasset.daml.lf.data.{Ref, Time}
import com.digitalasset.daml.lf.transaction.GlobalKey
import com.digitalasset.daml.lf.transaction.test.{NodeIdTransactionBuilder, TestNodeBuilder}
import com.digitalasset.daml.lf.value.Value
import com.digitalasset.daml.lf.value.Value.ContractId
import com.digitalasset.nonempty.NonEmpty
import monocle.Monocle.toAppliedFocusOps
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.Materializer
import org.apache.pekko.stream.scaladsl.Source
import org.apache.pekko.stream.testkit.scaladsl.TestSink
import org.scalatest.OptionValues
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.SpanSugar.convertIntToGrainOfTime
import org.slf4j.event.Level

import java.sql.Connection
import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import scala.annotation.unused
import scala.collection.mutable
import scala.concurrent.{ExecutionContext, Future, Promise}

class ParallelIndexerSubscriptionSpec
    extends AnyFlatSpec
    with ScalaFutures
    with Matchers
    with HasExecutionContext
    with OptionValues
    with NamedLogging {

  private lazy val executionContext = implicitly[ExecutionContext]

  // This spec does not extend BaseTest, so `futureValue` would use the ScalaFutures default timeout of 150ms.
  // On a loaded CI runner the futures occasionally take longer, so use the same patience as BaseTest.
  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = 60.seconds, interval = 25.millis)

  implicit private val DbDtoEqual: org.scalactic.Equality[DbDto] = ScalatestEqualityHelpers.DbDtoEq
  implicit val traceContext: TraceContext = TraceContext.empty

  private class TestStringInterningBuilder(
      interned: Vector[(Int, String)],
      lastInternedId: Int,
  ) extends StringInternalizingBuilderForIndexing {
    val added: AtomicReference[Vector[String]] = new AtomicReference(Vector.empty)
    val recentlyInterned: AtomicReference[Option[Map[String, Int]]] = new AtomicReference(None)

    private def recordingDomain[T]: StringInternalizingBuilderDomainForIndexing[T] =
      new StringInternalizingBuilderDomainForIndexing[T] {
        override def add(t: T): Unit = added.updateAndGet(_ :+ t.toString).discard
        override def lookup(t: T): Int = ???
      }

    override val templateId: StringInternalizingBuilderDomainForIndexing[Ref.NameTypeConRef] =
      recordingDomain
    override val packageId: StringInternalizingBuilderDomainForIndexing[Ref.PackageId] =
      recordingDomain
    override val party: StringInternalizingBuilderDomainForIndexing[Ref.Party] = recordingDomain
    override val synchronizerId: StringInternalizingBuilderDomainForIndexing[SynchronizerId] =
      recordingDomain
    override val userId: StringInternalizingBuilderDomainForIndexing[Ref.UserId] = recordingDomain
    override val participantId: StringInternalizingBuilderDomainForIndexing[Ref.ParticipantId] =
      recordingDomain
    override val choiceName: StringInternalizingBuilderDomainForIndexing[Ref.ChoiceName] =
      recordingDomain
    override val interfaceId: StringInternalizingBuilderDomainForIndexing[Ref.Identifier] =
      recordingDomain

    override def resolve(implicit traceContext: TraceContext): Future[InternalIdLookup] = ???

    override def internNewRawStringsForIndexing(
        recentlyInternedNewRawStrings: scala.collection.Map[String, Int]
    ): (Iterable[(Int, String)], Int) = {
      recentlyInterned.set(Some(recentlyInternedNewRawStrings.toMap))
      interned -> lastInternedId
    }
  }

  private val noOpBuilder = new TestStringInterningBuilder(Vector.empty, lastInternedId = 0)
  private val serializableTraceContext =
    SerializableTraceContext(traceContext).toSerializedDamlProto
  override val loggerFactory: SuppressingLogger = SuppressingLogger(getClass)
  implicit val actorSystem: ActorSystem = ActorSystem(
    classOf[ParallelIndexerSubscriptionSpec].getSimpleName
  )
  implicit val materializer: Materializer = Materializer(actorSystem)
  val emptyByteArray = new Array[Byte](0)

  private val someSynchronizerId: SynchronizerId = SynchronizerId.tryFromString("x::synchronizerId")
  private val someTrafficCost: Option[Long] = Some(31000L)
  private val someSynchronizerId2: SynchronizerId =
    SynchronizerId.tryFromString("x::synchronizerId2")
  private val someSynchronizerId3: SynchronizerId =
    SynchronizerId.tryFromString("x::synchronizerId3")

  private val someTime = Instant.now

  private val deadbeefSynchronizer: SynchronizerId =
    SynchronizerId.tryFromString("invalid::deadbeef")
  private val somePartyAllocation = state.Update.TopologyTransactionEffective(
    updateId = TestUpdateId(UUID.randomUUID().toString),
    events = Set(
      TopologyTransactionEffective.TopologyEvent.PartyToParticipantAuthorization(
        party = Ref.Party.assertFromString("party"),
        participant = Ref.ParticipantId.assertFromString("participant"),
        authorizationEvent = TopologyTransactionEffective.AuthorizationEvent.Added(
          TopologyTransactionEffective.AuthorizationLevel.Confirmation
        ),
      )
    ),
    genericTopologyEvents = Nil,
    synchronizerId = deadbeefSynchronizer,
    effectiveTime = CantonTimestamp.assertFromInstant(someTime),
    traceContext = implicitly,
  )

  private val updateId = TestUpdateId("mock_hash")
  private val updateIdByteArray = updateId.toProtoPrimitive.toByteArray

  private def offset(l: Long): Offset = Offset.tryFromLong(l)

  private val metrics = LedgerApiServerMetrics.ForTesting

  private def hashCid(key: String): ContractId = ContractId.V1(Hash.hashPrivateKey(key))

  private val someEventActivate = DbDto.EventActivate(
    event_offset = 1,
    update_id = updateIdByteArray,
    workflow_id = None,
    command_id = None,
    submitters = None,
    record_time = 1,
    synchronizer_id = someSynchronizerId,
    trace_context = serializableTraceContext,
    external_transaction_hash = None,
    event_type = 1,
    event_sequential_id = 15,
    node_id = 3,
    additional_witnesses = None,
    source_synchronizer_id = None,
    reassignment_counter = None,
    reassignment_id = None,
    representative_package_id = Ref.PackageId.assertFromString("p"),
    participant_event_category = None,
    notPersistedContractId = hashCid("1"),
    internal_contract_id = 1,
    create_key_hash = None,
    traffic_cost = someTrafficCost,
    notPersistedContractKey = None,
    builder = noOpBuilder,
  )

  private val someEventDeactivate = DbDto.EventDeactivate(
    event_offset = 1,
    update_id = updateIdByteArray,
    workflow_id = None,
    command_id = None,
    submitters = None,
    record_time = 1,
    synchronizer_id = someSynchronizerId,
    trace_context = serializableTraceContext,
    external_transaction_hash = None,
    event_type = 1,
    event_sequential_id = 1,
    node_id = 1,
    deactivated_event_sequential_id = None,
    additional_witnesses = None,
    exercise_choice = None,
    exercise_choice_interface_id = None,
    exercise_argument = None,
    exercise_result = None,
    exercise_actors = None,
    exercise_last_descendant_node_id = None,
    exercise_argument_compression = None,
    exercise_result_compression = None,
    reassignment_id = None,
    assignment_exclusivity = None,
    target_synchronizer_id = None,
    reassignment_counter = None,
    participant_event_category = None,
    contract_id = hashCid("1"),
    internal_contract_id = None,
    template_id = Ref.NameTypeConRef.assertFromString("#p:m:t"),
    package_id = Ref.PackageId.assertFromString("p"),
    stakeholders = Set.empty,
    ledger_effective_time = None,
    traffic_cost = someTrafficCost,
    notPersistedContractKey = None,
    builder = noOpBuilder,
  )

  private val someEventWitnessed = DbDto.EventVariousWitnessed(
    event_offset = 1,
    update_id = updateIdByteArray,
    workflow_id = None,
    command_id = None,
    submitters = None,
    record_time = 1,
    synchronizer_id = someSynchronizerId,
    trace_context = serializableTraceContext,
    external_transaction_hash = None,
    event_type = 1,
    event_sequential_id = 1,
    node_id = 1,
    additional_witnesses = Set.empty,
    consuming = None,
    exercise_choice = None,
    exercise_choice_interface_id = None,
    exercise_argument = None,
    exercise_result = None,
    exercise_actors = None,
    exercise_last_descendant_node_id = None,
    exercise_argument_compression = None,
    exercise_result_compression = None,
    representative_package_id = None,
    contract_id = None,
    internal_contract_id = None,
    template_id = None,
    package_id = None,
    ledger_effective_time = None,
    traffic_cost = someTrafficCost,
    builder = noOpBuilder,
  )

  private val someCompletion = DbDto.CommandCompletion(
    completion_offset = 1,
    record_time = 0,
    publication_time = 0,
    user_id = Ref.UserId.assertFromString("user"),
    submitters = Set.empty,
    command_id = "",
    update_id = None,
    rejection_status_code = None,
    rejection_status_message = None,
    rejection_status_details = None,
    submission_id = None,
    deduplication_offset = None,
    deduplication_duration_seconds = None,
    deduplication_duration_nanos = None,
    synchronizer_id = someSynchronizerId,
    message_uuid = None,
    is_transaction = true,
    trace_context = serializableTraceContext,
    traffic_cost = 0L,
    builder = noOpBuilder,
  )

  private val someAcsCommitment = DbDto.AcsCommitment(
    event_sequential_id = 0,
    event_offset = 1,
    update_id = updateIdByteArray,
    synchronizer_id = someSynchronizerId,
    record_time = 1,
    payload = emptyByteArray,
    trace_context = serializableTraceContext,
    builder = noOpBuilder,
  )

  private val someDynamicSynchronizerParameters = DbDto.GenericTopologyEvent(
    event_sequential_id = 0,
    event_offset = 1,
    update_id = updateIdByteArray,
    synchronizer_id = someSynchronizerId,
    record_time = 1,
    event_type = PersistentEventType.SynchronizerParameters.asInt,
    payload = emptyByteArray,
    trace_context = serializableTraceContext,
    builder = noOpBuilder,
  )

  private val someEventPartyToParticipant = DbDto.EventPartyToParticipant(
    event_sequential_id = 0,
    event_offset = 1,
    update_id = updateIdByteArray,
    party_id = Ref.Party.assertFromString("party"),
    participant_id = Ref.ParticipantId.assertFromString("participant"),
    participant_permission = 1,
    participant_authorization_event = 1,
    synchronizer_id = someSynchronizerId,
    record_time = 1,
    trace_context = serializableTraceContext,
    builder = noOpBuilder,
  )

  private val offsetsAndUpdates =
    Vector(1L, 2L, 3L)
      .map(offset)
      .zip(
        Vector(
          somePartyAllocation,
          somePartyAllocation.copy(effectiveTime = somePartyAllocation.recordTime.addMicros(1000)),
          somePartyAllocation.copy(effectiveTime = somePartyAllocation.recordTime.addMicros(2000)),
        )
      )

  private def initialLedgerEnd(
      offset: Offset,
      synchronizerIndices: Map[SynchronizerId, SynchronizerIndex] = Map.empty,
  ): LedgerEnd =
    LedgerEnd(
      offset,
      0L,
      0,
      CantonTimestamp.MinValue, // Other values are not relevant to this test
      synchronizerIndices,
    )

  private def mockDbDispatcher(connection: Connection): DbDispatcher = new DbDispatcher {
    override def executeSql[T](databaseMetrics: DatabaseMetrics)(sql: Connection => T)(implicit
        loggingContext: LoggingContextWithTrace
    ): Future[T] =
      Future.successful(sql(connection))

    override def executeSqlUS[T](databaseMetrics: DatabaseMetrics)(
        sql: Connection => T
    )(implicit loggingContext: LoggingContextWithTrace): FutureUnlessShutdown[T] =
      FutureUnlessShutdown.pure(sql(connection))
  }

  behavior of "inputMapper"

  it should "provide required Batch in happy path case" in {
    val builder = new TestStringInterningBuilder(Vector.empty, lastInternedId = 0)
    val dbDto = someEventPartyToParticipant.copy(builder = builder)
    val ledgerEndBeforeInputMapping = Some(ZeroLedgerEnd.copy(lastStringInterningId = 5))
    val actual = ParallelIndexerSubscription.inputMapper(
      metrics = metrics,
      toDbDto = toDbDtoBuilder =>
        _ =>
          _ => {
            toDbDtoBuilder shouldBe builder
            Iterator(dbDto, dbDto)
          },
      eventMetricsUpdater = _ => (),
      newStringInterningBuilder = () => builder,
      logger = logger,
    )(
      List(
        Offset.tryFromLong(1),
        Offset.tryFromLong(2),
        Offset.tryFromLong(3),
      ).zip(offsetsAndUpdates.map(_._2)) -> ledgerEndBeforeInputMapping
    )
    val expected = ProcessingBatch(
      batch = Vector.fill(6)(dbDto),
      updateBatch = UpdateBatch(
        ledgerEnd = LedgerEnd(
          lastOffset = offset(3),
          lastEventSeqId = 0L,
          lastStringInterningId = 0,
          lastPublicationTime = CantonTimestamp.MinValue,
          synchronizerIndices = Map(
            deadbeefSynchronizer -> SynchronizerIndex(
              None,
              None,
              CantonTimestamp.assertFromInstant(someTime).addMicros(2000),
            )
          ),
        ),
        batchTraceContext = TraceContext.empty,
        batchSize = 3,
        offsetsUpdates = offsetsAndUpdates,
        eventCount = 0L,
        contractStateEvents = Vector.empty,
      ),
      missingDeactivatedActivations = Vector.empty,
      ledgerEndBeforeInputMapping = ledgerEndBeforeInputMapping,
      stringInterningBuilder = builder,
    )
    actual.copy(updateBatch =
      actual.updateBatch.copy(batchTraceContext = TraceContext.empty)
    ) shouldBe expected
    builder.added.get() shouldBe Vector
      .fill(6)(Vector("party", "participant", someSynchronizerId.toString))
      .flatten
  }

  behavior of "seqMapperZero"

  it should "provide required Batch in happy path case" in {
    val ledgerEnd =
      LedgerEnd(
        lastOffset = offset(1),
        lastEventSeqId = 123,
        lastStringInterningId = 234,
        lastPublicationTime = CantonTimestamp.now(),
        Map(deadbeefSynchronizer -> SynchronizerIndex(None, None, CantonTimestamp.Epoch)),
      )

    val result = ParallelIndexerSubscription.seqMapperZero(Some(ledgerEnd), noOpBuilder)
    result shouldBe ProcessingBatch(
      batch = Vector.empty,
      updateBatch = UpdateBatch(
        ledgerEnd = ledgerEnd,
        batchTraceContext = TraceContext.empty,
        batchSize = 0,
        offsetsUpdates = Vector.empty,
        eventCount = 0L,
        contractStateEvents = Vector.empty,
      ),
      missingDeactivatedActivations = Vector.empty,
      ledgerEndBeforeInputMapping = None,
      stringInterningBuilder = noOpBuilder,
    )
  }

  it should "provide required Batch in case starting from scratch" in {
    ParallelIndexerSubscription.seqMapperZero(None, noOpBuilder) shouldBe ProcessingBatch(
      batch = Vector.empty,
      updateBatch = UpdateBatch(
        ledgerEnd = ZeroLedgerEnd,
        batchTraceContext = TraceContext.empty,
        batchSize = 0,
        offsetsUpdates = Vector.empty,
        eventCount = 0L,
        contractStateEvents = Vector.empty,
      ),
      missingDeactivatedActivations = Vector.empty,
      ledgerEndBeforeInputMapping = None,
      stringInterningBuilder = noOpBuilder,
    )
  }

  behavior of "mutableDropWhile"

  it should "drop elements correctly happy case" in {
    val map = mutable.LinkedHashMap[String, Int](
      "x" -> 1,
      "a" -> 1,
      "y" -> 2,
      "b" -> 3,
      "z" -> 3,
      "c" -> 4,
      "u" -> 4,
      "f" -> 5,
    )
    ParallelIndexerSubscription.mutableDropWhile(map)(_ <= 3)

    map.toList shouldBe List(
      "c" -> 4,
      "u" -> 4,
      "f" -> 5,
    )
  }

  it should "drop elements correctly early" in {
    val map = mutable.LinkedHashMap[String, Int](
      "x" -> 1,
      "a" -> 1,
      "y" -> 2,
      "b" -> 3,
      "z" -> 3,
      "c" -> 4,
      "u" -> 4,
      "f" -> 5,
    )
    ParallelIndexerSubscription.mutableDropWhile(map)(_ <= -3)

    map.toList shouldBe List(
      "x" -> 1,
      "a" -> 1,
      "y" -> 2,
      "b" -> 3,
      "z" -> 3,
      "c" -> 4,
      "u" -> 4,
      "f" -> 5,
    )
  }

  it should "drop elements correctly late" in {
    val map = mutable.LinkedHashMap[String, Int](
      "x" -> 1,
      "a" -> 1,
      "y" -> 2,
      "b" -> 3,
      "z" -> 3,
      "c" -> 4,
      "u" -> 4,
      "f" -> 5,
    )
    ParallelIndexerSubscription.mutableDropWhile(map)(_ <= 150)

    map.toList shouldBe Nil
  }

  it should "drop elements correctly empty" in {
    val map = mutable.LinkedHashMap[String, Int]()
    ParallelIndexerSubscription.mutableDropWhile(map)(_ <= 150)
    map.toList shouldBe Nil
  }

  behavior of "seqMapper"

  it should "assign sequence ids correctly, and populate string-interning entries correctly in happy path case" in {
    val clockStart = CantonTimestamp.now()
    val simClock = new SimClock(clockStart, loggerFactory)

    val previousPublicationTime = simClock.monotonicTime()
    val currentPublicationTime = simClock.uniqueTime()
    previousPublicationTime should not be currentPublicationTime
    val previousLedgerEnd =
      LedgerEnd(
        lastOffset = offset(1),
        lastEventSeqId = 15,
        lastStringInterningId = 26,
        lastPublicationTime = previousPublicationTime,
        synchronizerIndices = Map(
          someSynchronizerId -> SynchronizerIndex(None, None, CantonTimestamp.assertFromLong(1L))
        ),
      )
    val filter = DbDto.IdFilter(
      0,
      Ref.NameTypeConRef.assertFromString("#p:m:t"),
      Ref.Party.assertFromString("party"),
      first_per_sequential_id = false,
      builder = noOpBuilder,
    )
    val builder = new TestStringInterningBuilder(Vector(0 -> "0", 1 -> "1"), lastInternedId = 1)
    val recentRawStrings = mutable.LinkedHashMap.empty[String, Int]
    val txMeta = DbDto.TransactionMeta(
      update_id = emptyByteArray,
      event_offset = 1,
      publication_time = 0L,
      record_time = 0L,
      synchronizer_id = someSynchronizerId,
      event_sequential_id_first = 0L,
      event_sequential_id_last = 0L,
      transaction_hash = None,
      builder = noOpBuilder,
    )
    val result = ParallelIndexerSubscription
      .seqMapper(
        metrics = metrics,
        clock = simClock,
        logger = logger,
        activeContracts = mutable.LinkedHashMap.empty,
        recentRawStrings = recentRawStrings,
        executionContext = executionContext,
      )(
        ParallelIndexerSubscription.seqMapperZero(Some(previousLedgerEnd), noOpBuilder),
        ProcessingBatch(
          batch = Vector(
            someEventPartyToParticipant,
            someEventActivate,
            filter.activateStakeholder,
            filter.activateWitness,
            txMeta,
            someCompletion,
            someEventPartyToParticipant,
            someEventDeactivate,
            filter.deactivateStakeholder,
            filter.deactivateWitness,
            someEventDeactivate,
            filter.deactivateStakeholder,
            filter.deactivateWitness,
            txMeta,
            someEventPartyToParticipant,
            someEventWitnessed,
            filter.variousWitness,
            txMeta,
            someEventPartyToParticipant,
            txMeta,
            someAcsCommitment,
            txMeta,
            someDynamicSynchronizerParameters,
            txMeta,
            someEventPartyToParticipant,
          ),
          updateBatch = UpdateBatch(
            ledgerEnd = ZeroLedgerEnd.copy(
              lastOffset = offset(2),
              synchronizerIndices = Map(
                someSynchronizerId -> SynchronizerIndex(
                  None,
                  None,
                  CantonTimestamp.assertFromLong(10L),
                )
              ),
            ),
            batchTraceContext = TraceContext.empty,
            batchSize = 3,
            offsetsUpdates = offsetsAndUpdates,
            eventCount = 0L,
            contractStateEvents = Vector.empty,
          ),
          missingDeactivatedActivations = Vector.empty,
          ledgerEndBeforeInputMapping = None,
          stringInterningBuilder = builder,
        ),
      )
      .futureValue
    import scala.util.chaining.*

    result.updateBatch.ledgerEnd.lastEventSeqId shouldBe 26
    result.updateBatch.ledgerEnd.lastStringInterningId shouldBe 1
    result.updateBatch.ledgerEnd.lastPublicationTime shouldBe currentPublicationTime
    result.updateBatch.ledgerEnd.lastOffset shouldBe offset(2)
    result.updateBatch.ledgerEnd.synchronizerIndices shouldBe Map(
      someSynchronizerId -> SynchronizerIndex(None, None, CantonTimestamp.assertFromLong(10L))
    )
    result.updateBatch.eventCount shouldBe 11L
    builder.recentlyInterned.get() shouldBe Some(Map.empty)
    recentRawStrings.toMap shouldBe Map("0" -> 0, "1" -> 1)
    result.batch(1).asInstanceOf[DbDto.EventActivate].event_sequential_id shouldBe 17
    result
      .batch(2)
      .asInstanceOf[DbDto.IdFilterActivateStakeholder]
      .idFilter
      .event_sequential_id shouldBe 17
    result
      .batch(3)
      .asInstanceOf[DbDto.IdFilterActivateWitness]
      .idFilter
      .event_sequential_id shouldBe 17
    result.batch(4).asInstanceOf[DbDto.TransactionMeta].tap { transactionMeta =>
      transactionMeta.event_sequential_id_first shouldBe 16L
      transactionMeta.event_sequential_id_last shouldBe 17L
      transactionMeta.publication_time shouldBe currentPublicationTime.toMicros
    }
    result
      .batch(5)
      .asInstanceOf[DbDto.CommandCompletion]
      .publication_time shouldBe currentPublicationTime.toMicros
    result.batch(7).asInstanceOf[DbDto.EventDeactivate].event_sequential_id shouldBe 19
    result
      .batch(8)
      .asInstanceOf[DbDto.IdFilterDeactivateStakeholder]
      .idFilter
      .event_sequential_id shouldBe 19
    result
      .batch(9)
      .asInstanceOf[DbDto.IdFilterDeactivateWitness]
      .idFilter
      .event_sequential_id shouldBe 19
    result.batch(10).asInstanceOf[DbDto.EventDeactivate].event_sequential_id shouldBe 20
    result
      .batch(11)
      .asInstanceOf[DbDto.IdFilterDeactivateStakeholder]
      .idFilter
      .event_sequential_id shouldBe 20
    result
      .batch(12)
      .asInstanceOf[DbDto.IdFilterDeactivateWitness]
      .idFilter
      .event_sequential_id shouldBe 20
    result.batch(13).asInstanceOf[DbDto.TransactionMeta].tap { transactionMeta =>
      transactionMeta.event_sequential_id_first shouldBe 18L
      transactionMeta.event_sequential_id_last shouldBe 20L
      transactionMeta.publication_time shouldBe currentPublicationTime.toMicros
    }
    result.batch(15).asInstanceOf[DbDto.EventVariousWitnessed].event_sequential_id shouldBe 22
    result
      .batch(16)
      .asInstanceOf[DbDto.IdFilterVariousWitness]
      .idFilter
      .event_sequential_id shouldBe 22
    result.batch(17).asInstanceOf[DbDto.TransactionMeta].tap { transactionMeta =>
      transactionMeta.event_sequential_id_first shouldBe 21L
      transactionMeta.event_sequential_id_last shouldBe 22L
      transactionMeta.publication_time shouldBe currentPublicationTime.toMicros
    }
    result.batch(18).asInstanceOf[DbDto.EventPartyToParticipant].event_sequential_id shouldBe 23
    result.batch(19).asInstanceOf[DbDto.TransactionMeta].tap { transactionMeta =>
      transactionMeta.event_sequential_id_first shouldBe 23L
      transactionMeta.event_sequential_id_last shouldBe 23L
      transactionMeta.publication_time shouldBe currentPublicationTime.toMicros
    }
    result.batch(20).asInstanceOf[DbDto.AcsCommitment].event_sequential_id shouldBe 24
    result.batch(21).asInstanceOf[DbDto.TransactionMeta].tap { transactionMeta =>
      transactionMeta.event_sequential_id_first shouldBe 24L
      transactionMeta.event_sequential_id_last shouldBe 24L
      transactionMeta.publication_time shouldBe currentPublicationTime.toMicros
    }
    result
      .batch(22)
      .asInstanceOf[DbDto.GenericTopologyEvent]
      .event_sequential_id shouldBe 25
    result.batch(23).asInstanceOf[DbDto.TransactionMeta].tap { transactionMeta =>
      transactionMeta.event_sequential_id_first shouldBe 25L
      transactionMeta.event_sequential_id_last shouldBe 25L
      transactionMeta.publication_time shouldBe currentPublicationTime.toMicros
    }
    result.batch(25).asInstanceOf[DbDto.StringInterningDto].internalId shouldBe 0
    result.batch(25).asInstanceOf[DbDto.StringInterningDto].externalString shouldBe "0"
    result.batch(26).asInstanceOf[DbDto.StringInterningDto].internalId shouldBe 1
    result.batch(26).asInstanceOf[DbDto.StringInterningDto].externalString shouldBe "1"
  }

  it should "preserve sequence id if nothing to assign" in {
    val previousLedgerEnd =
      LedgerEnd(
        lastOffset = offset(1),
        lastEventSeqId = 15,
        lastStringInterningId = 25,
        lastPublicationTime = CantonTimestamp.now(),
        synchronizerIndices = Map(
          someSynchronizerId -> SynchronizerIndex(None, None, CantonTimestamp.assertFromLong(1L))
        ),
      )
    val simClock = new SimClock(loggerFactory = loggerFactory)
    val result = ParallelIndexerSubscription
      .seqMapper(
        metrics = metrics,
        clock = simClock,
        logger = logger,
        activeContracts = mutable.LinkedHashMap.empty,
        recentRawStrings = mutable.LinkedHashMap.empty,
        executionContext = executionContext,
      )(
        ParallelIndexerSubscription.seqMapperZero(Some(previousLedgerEnd), noOpBuilder),
        ProcessingBatch(
          batch = Vector(
            someEventPartyToParticipant,
            someEventPartyToParticipant,
            someEventPartyToParticipant,
            someEventPartyToParticipant,
          ),
          updateBatch = UpdateBatch(
            ledgerEnd = ZeroLedgerEnd.copy(lastOffset = offset(2)),
            batchTraceContext = TraceContext.empty,
            batchSize = 3,
            offsetsUpdates = offsetsAndUpdates,
            eventCount = 0L,
            contractStateEvents = Vector.empty,
          ),
          missingDeactivatedActivations = Vector.empty,
          ledgerEndBeforeInputMapping = None,
          stringInterningBuilder = new TestStringInterningBuilder(Vector.empty, lastInternedId = 25),
        ),
      )
      .futureValue
    result.updateBatch.ledgerEnd.lastEventSeqId shouldBe 19
    result.updateBatch.ledgerEnd.lastStringInterningId shouldBe 25
    result.updateBatch.ledgerEnd.lastOffset shouldBe offset(2)
    result.updateBatch.ledgerEnd.synchronizerIndices shouldBe Map.empty
    result.updateBatch.eventCount shouldBe 4L
  }

  private val now = CantonTimestamp.now()
  private val previous = now.plusSeconds(10)
  private val previousLedgerEnd = LedgerEnd(
    lastOffset = offset(1),
    lastEventSeqId = 15,
    lastStringInterningId = 25,
    lastPublicationTime = previous,
    synchronizerIndices =
      Map(someSynchronizerId -> SynchronizerIndex(None, None, CantonTimestamp.assertFromLong(3L))),
  )
  private val simClock = new SimClock(now, loggerFactory = loggerFactory)

  it should "take the last publication time, if bigger than the current time, and log" in {
    loggerFactory.assertLogs(
      LoggerNameContains("ParallelIndexerSubscription") && SuppressionRule.Level(Level.INFO)
    )(
      ParallelIndexerSubscription
        .seqMapper(
          metrics = metrics,
          clock = simClock,
          logger = logger,
          activeContracts = mutable.LinkedHashMap.empty,
          recentRawStrings = mutable.LinkedHashMap.empty,
          executionContext = executionContext,
        )(
          ParallelIndexerSubscription.seqMapperZero(Some(previousLedgerEnd), noOpBuilder),
          ProcessingBatch(
            batch = Vector(
              someEventPartyToParticipant,
              someEventPartyToParticipant,
              someEventPartyToParticipant,
              someEventPartyToParticipant,
            ),
            updateBatch = UpdateBatch(
              ledgerEnd = ZeroLedgerEnd.copy(
                lastOffset = offset(2),
                synchronizerIndices = Map(
                  someSynchronizerId -> SynchronizerIndex(
                    None,
                    None,
                    CantonTimestamp.assertFromLong(5L),
                  )
                ),
              ),
              batchTraceContext = TraceContext.empty,
              batchSize = 3,
              offsetsUpdates = offsetsAndUpdates,
              eventCount = 0L,
              contractStateEvents = Vector.empty,
            ),
            missingDeactivatedActivations = Vector.empty,
            ledgerEndBeforeInputMapping = None,
            stringInterningBuilder = noOpBuilder,
          ),
        )
        .futureValue
        .updateBatch
        .ledgerEnd
        .lastPublicationTime shouldBe previous,
      _.infoMessage should include("Has the clock been reset, e.g., during participant failover?"),
    )
  }

  it should "activations are added to the ACS" in {
    val simClock = new SimClock(now, loggerFactory = loggerFactory)
    val zeroBatch = ParallelIndexerSubscription.seqMapperZero(Some(previousLedgerEnd), noOpBuilder)
    val activeContracts = mutable.LinkedHashMap.empty[SynCon, ActivationRef]
    val result = ParallelIndexerSubscription
      .seqMapper(
        metrics = metrics,
        clock = simClock,
        logger = logger,
        activeContracts = activeContracts,
        recentRawStrings = mutable.LinkedHashMap.empty,
        executionContext = executionContext,
      )(
        zeroBatch,
        ProcessingBatch(
          batch = Vector(
            someEventActivate.copy(
              synchronizer_id = someSynchronizerId2,
              notPersistedContractId = hashCid("C"),
            )
          ),
          updateBatch = UpdateBatch(
            ledgerEnd = ZeroLedgerEnd.copy(
              lastOffset = offset(2),
              synchronizerIndices = Map(
                someSynchronizerId2 -> SynchronizerIndex(
                  None,
                  None,
                  CantonTimestamp.assertFromLong(1L),
                )
              ),
            ),
            batchTraceContext = TraceContext.empty,
            batchSize = 10,
            offsetsUpdates = offsetsAndUpdates,
            eventCount = 0L,
            contractStateEvents = Vector.empty,
          ),
          missingDeactivatedActivations = Vector.empty,
          ledgerEndBeforeInputMapping = None,
          stringInterningBuilder = noOpBuilder,
        ),
      )
      .futureValue
    activeContracts shouldBe Map(
      SynCon(someSynchronizerId2, hashCid("C")) -> ActivationRef(16L, 1L)
    )
    result.missingDeactivatedActivations shouldBe Vector.empty
    result.updateBatch.eventCount shouldBe 1L
  }

  it should "double activations are reported as warnings" in {
    val simClock = new SimClock(now, loggerFactory = loggerFactory)
    val zeroBatch = ParallelIndexerSubscription.seqMapperZero(Some(previousLedgerEnd), noOpBuilder)
    val activeContracts = mutable.LinkedHashMap.empty[SynCon, ActivationRef]
    activeContracts.addAll(
      Seq(
        SynCon(someSynchronizerId, hashCid("A")) -> ActivationRef(1L, 1L),
        SynCon(someSynchronizerId2, hashCid("B")) -> ActivationRef(2L, 2L),
      )
    )
    val result = loggerFactory
      .assertLogs(
        LoggerNameContains("ParallelIndexerSubscription") && SuppressionRule.Level(Level.WARN)
      )(
        ParallelIndexerSubscription
          .seqMapper(
            metrics = metrics,
            clock = simClock,
            logger = logger,
            activeContracts = activeContracts,
            recentRawStrings = mutable.LinkedHashMap.empty,
            executionContext = executionContext,
          )(
            zeroBatch,
            ProcessingBatch(
              batch = Vector(
                someEventActivate.copy(
                  synchronizer_id = someSynchronizerId,
                  notPersistedContractId = hashCid("A"),
                  internal_contract_id = 10L,
                ),
                someEventActivate.copy(
                  synchronizer_id = someSynchronizerId2,
                  notPersistedContractId = hashCid("B"),
                  internal_contract_id = 20L,
                ),
              ),
              updateBatch = UpdateBatch(
                ledgerEnd = ZeroLedgerEnd.copy(
                  lastOffset = offset(2),
                  synchronizerIndices = Map(
                    someSynchronizerId2 -> SynchronizerIndex(
                      None,
                      None,
                      CantonTimestamp.assertFromLong(1L),
                    )
                  ),
                ),
                batchTraceContext = TraceContext.empty,
                batchSize = 10,
                offsetsUpdates = offsetsAndUpdates,
                eventCount = 0L,
                contractStateEvents = Vector.empty,
              ),
              missingDeactivatedActivations = Vector.empty,
              ledgerEndBeforeInputMapping = None,
              stringInterningBuilder = noOpBuilder,
            ),
          ),
        _.warningMessage should include(
          "Double activation at eventSeqId: 16. Previous at Some(1) This should not happen"
        ),
        _.warningMessage should include(
          "Double activation at eventSeqId: 17. Previous at Some(2) This should not happen"
        ),
      )
      .futureValue
    activeContracts shouldBe Map(
      SynCon(someSynchronizerId, hashCid("A")) -> ActivationRef(16L, 10L),
      SynCon(someSynchronizerId2, hashCid("B")) -> ActivationRef(17L, 20L),
    )
    result.missingDeactivatedActivations shouldBe Vector.empty
  }

  it should "deactivation is extending the missing activations if not found (but not for divulged or non-consumed contracts)" in {
    val simClock = new SimClock(now, loggerFactory = loggerFactory)
    val zeroBatch = ParallelIndexerSubscription.seqMapperZero(Some(previousLedgerEnd), noOpBuilder)
    val activeContracts = mutable.LinkedHashMap.empty[SynCon, ActivationRef]
    val result = ParallelIndexerSubscription
      .seqMapper(
        metrics = metrics,
        clock = simClock,
        logger = logger,
        activeContracts = activeContracts,
        recentRawStrings = mutable.LinkedHashMap.empty,
        executionContext = executionContext,
      )(
        zeroBatch,
        ProcessingBatch(
          batch = Vector(
            someEventDeactivate.copy(
              synchronizer_id = someSynchronizerId,
              contract_id = hashCid("A"),
            ),
            someEventDeactivate.copy(
              synchronizer_id = someSynchronizerId2,
              contract_id = hashCid("E"),
            ),
            someEventWitnessed.copy(
              synchronizer_id = someSynchronizerId,
              contract_id = Some(hashCid("C")),
            ),
            someEventWitnessed.copy(
              consuming = Some(false),
              synchronizer_id = someSynchronizerId,
              contract_id = Some(hashCid("D")),
            ),
            someEventDeactivate.copy(
              synchronizer_id = someSynchronizerId,
              contract_id = hashCid("B"),
            ),
          ),
          updateBatch = UpdateBatch(
            ledgerEnd = ZeroLedgerEnd.copy(
              lastOffset = offset(2),
              synchronizerIndices = Map(
                someSynchronizerId2 -> SynchronizerIndex(
                  None,
                  None,
                  CantonTimestamp.assertFromLong(1L),
                )
              ),
            ),
            batchTraceContext = TraceContext.empty,
            batchSize = 10,
            offsetsUpdates = offsetsAndUpdates,
            eventCount = 0L,
            contractStateEvents = Vector.empty,
          ),
          missingDeactivatedActivations = Vector.empty,
          ledgerEndBeforeInputMapping = None,
          stringInterningBuilder = noOpBuilder,
        ),
      )
      .futureValue
    activeContracts shouldBe Map.empty
    result.missingDeactivatedActivations shouldBe Vector(
      SynCon(someSynchronizerId, hashCid("A")),
      SynCon(someSynchronizerId2, hashCid("E")),
      SynCon(someSynchronizerId, hashCid("B")),
    )
    result.batch
      .collect { case u: DbDto.EventDeactivate =>
        u.deactivated_event_sequential_id
      }
      .shouldBe(
        Seq(
          None,
          None,
          None,
        )
      )
  }

  it should "deactivation is computed directly from the active contracts if it has it - and also removing activeness thereof" in {
    val simClock = new SimClock(now, loggerFactory = loggerFactory)
    val zeroBatch = ParallelIndexerSubscription.seqMapperZero(Some(previousLedgerEnd), noOpBuilder)
    val activeContracts = mutable.LinkedHashMap.empty[SynCon, ActivationRef]
    activeContracts
      .addAll(
        Seq(
          SynCon(someSynchronizerId, hashCid("A")) -> ActivationRef(1L, 100L),
          SynCon(someSynchronizerId2, hashCid("B")) -> ActivationRef(2L, 200L),
          SynCon(someSynchronizerId3, hashCid("A")) -> ActivationRef(3L, 300L),
          SynCon(someSynchronizerId3, hashCid("B")) -> ActivationRef(4L, 400L),
          SynCon(someSynchronizerId3, hashCid("C")) -> ActivationRef(5L, 500L),
          SynCon(someSynchronizerId, hashCid("C")) -> ActivationRef(6L, 600L),
        )
      )
    val result = ParallelIndexerSubscription
      .seqMapper(
        metrics = metrics,
        clock = simClock,
        logger = logger,
        activeContracts = activeContracts,
        recentRawStrings = mutable.LinkedHashMap.empty,
        executionContext = executionContext,
      )(
        zeroBatch,
        ProcessingBatch(
          batch = Vector(
            someEventDeactivate.copy(
              synchronizer_id = someSynchronizerId3,
              contract_id = hashCid("C"),
            ),
            someEventDeactivate.copy(
              synchronizer_id = someSynchronizerId2,
              contract_id = hashCid("A"),
            ),
            someEventDeactivate.copy(
              synchronizer_id = someSynchronizerId,
              contract_id = hashCid("B"),
            ),
            someEventDeactivate.copy(
              synchronizer_id = someSynchronizerId2,
              contract_id = hashCid("C"),
            ),
            someEventDeactivate.copy(
              synchronizer_id = someSynchronizerId,
              contract_id = hashCid("A"),
            ),
            someEventDeactivate.copy(
              synchronizer_id = someSynchronizerId2,
              contract_id = hashCid("B"),
            ),
          ),
          updateBatch = UpdateBatch(
            ledgerEnd = ZeroLedgerEnd.copy(
              lastOffset = offset(2),
              synchronizerIndices = Map(
                someSynchronizerId2 -> SynchronizerIndex(
                  None,
                  None,
                  CantonTimestamp.assertFromLong(1L),
                )
              ),
            ),
            batchTraceContext = TraceContext.empty,
            batchSize = 10,
            offsetsUpdates = offsetsAndUpdates,
            eventCount = 0L,
            contractStateEvents = Vector.empty,
          ),
          missingDeactivatedActivations = Vector.empty,
          ledgerEndBeforeInputMapping = None,
          stringInterningBuilder = noOpBuilder,
        ),
      )
      .futureValue
    activeContracts shouldBe Map(
      SynCon(someSynchronizerId3, hashCid("A")) -> ActivationRef(3L, 300L),
      SynCon(someSynchronizerId3, hashCid("B")) -> ActivationRef(4L, 400L),
      SynCon(someSynchronizerId, hashCid("C")) -> ActivationRef(6L, 600L),
    )
    result.missingDeactivatedActivations shouldBe Vector(
      SynCon(someSynchronizerId2, hashCid("A")),
      SynCon(someSynchronizerId, hashCid("B")),
      SynCon(someSynchronizerId2, hashCid("C")),
    )
    result.batch
      .collect { case u: DbDto.EventDeactivate =>
        u.deactivated_event_sequential_id -> u.internal_contract_id
      }
      .shouldBe(
        Seq(
          Some(5L) -> Some(500L),
          None -> None,
          None -> None,
          None -> None,
          Some(1L) -> Some(100L),
          Some(2L) -> Some(200L),
        )
      )
  }

  it should "activations pruned correctly based on the ledger-end before input mapping" in {
    val simClock = new SimClock(now, loggerFactory = loggerFactory)
    val zeroBatch = ParallelIndexerSubscription.seqMapperZero(Some(previousLedgerEnd), noOpBuilder)
    val activeContracts = mutable.LinkedHashMap.empty[SynCon, ActivationRef]
    activeContracts
      .addAll(
        Seq(
          SynCon(someSynchronizerId, hashCid("A")) -> ActivationRef(100L, 1L),
          SynCon(someSynchronizerId2, hashCid("B")) -> ActivationRef(110L, 2L),
          SynCon(someSynchronizerId3, hashCid("A")) -> ActivationRef(120L, 3L),
          SynCon(someSynchronizerId3, hashCid("B")) -> ActivationRef(130L, 4L),
        )
      )
    def processSeqMapper(ledgerEndBeforeInputMapping: Option[LedgerEnd]) =
      ParallelIndexerSubscription
        .seqMapper(
          metrics = metrics,
          clock = simClock,
          logger = logger,
          activeContracts = activeContracts,
          recentRawStrings = mutable.LinkedHashMap.empty,
          executionContext = executionContext,
        )(
          zeroBatch,
          ProcessingBatch(
            batch = Vector(
              someEventPartyToParticipant
            ),
            updateBatch = UpdateBatch(
              ledgerEnd = ZeroLedgerEnd.copy(
                lastOffset = offset(2),
                synchronizerIndices = Map(
                  someSynchronizerId2 -> SynchronizerIndex(
                    None,
                    None,
                    CantonTimestamp.assertFromLong(1L),
                  )
                ),
              ),
              batchTraceContext = TraceContext.empty,
              batchSize = 10,
              offsetsUpdates = offsetsAndUpdates,
              eventCount = 0L,
              contractStateEvents = Vector.empty,
            ),
            missingDeactivatedActivations = Vector.empty,
            ledgerEndBeforeInputMapping = ledgerEndBeforeInputMapping,
            stringInterningBuilder = noOpBuilder,
          ),
        )
        .futureValue
    processSeqMapper(None)
    activeContracts shouldBe Map(
      SynCon(someSynchronizerId, hashCid("A")) -> ActivationRef(100L, 1L),
      SynCon(someSynchronizerId2, hashCid("B")) -> ActivationRef(110L, 2L),
      SynCon(someSynchronizerId3, hashCid("A")) -> ActivationRef(120L, 3L),
      SynCon(someSynchronizerId3, hashCid("B")) -> ActivationRef(130L, 4L),
    )

    // ledger end below
    processSeqMapper(Some(previousLedgerEnd.focus(_.lastEventSeqId).replace(10L)))
    activeContracts shouldBe Map(
      SynCon(someSynchronizerId, hashCid("A")) -> ActivationRef(100L, 1L),
      SynCon(someSynchronizerId2, hashCid("B")) -> ActivationRef(110L, 2L),
      SynCon(someSynchronizerId3, hashCid("A")) -> ActivationRef(120L, 3L),
      SynCon(someSynchronizerId3, hashCid("B")) -> ActivationRef(130L, 4L),
    )

    // ledger end on first
    processSeqMapper(Some(previousLedgerEnd.focus(_.lastEventSeqId).replace(100L)))
    activeContracts shouldBe Map(
      SynCon(someSynchronizerId2, hashCid("B")) -> ActivationRef(110L, 2L),
      SynCon(someSynchronizerId3, hashCid("A")) -> ActivationRef(120L, 3L),
      SynCon(someSynchronizerId3, hashCid("B")) -> ActivationRef(130L, 4L),
    )

    // ledger end after third
    processSeqMapper(Some(previousLedgerEnd.focus(_.lastEventSeqId).replace(125L)))
    activeContracts shouldBe Map(
      SynCon(someSynchronizerId3, hashCid("B")) -> ActivationRef(130L, 4L)
    )
  }

  it should "reuse the id of a string interned by the previous batch which is not yet visible in the database" in {
    // the database is empty: the strings interned by batch N are not visible yet
    val emptyDatabase = new RawStringInterningReader {
      override def batchLookupExternalStrings(ids: Iterable[Int])(implicit
          traceContext: TraceContext
      ): Future[Map[Int, String]] = Future.successful(Map.empty)
      override def batchLookupInternalIds(rawStrings: Iterable[String])(implicit
          traceContext: TraceContext
      ): Future[Map[String, Int]] = Future.successful(Map.empty)
      override def lastExternalStringInRange(prefix: String, fromExclusive: String, limit: Int)(
          implicit traceContext: TraceContext
      ): Future[Option[String]] = Future.successful(None)
      override def loadStringInterningEntriesRange(fromExclusive: String, toInclusive: String)(
          implicit traceContext: TraceContext
      ): Future[Vector[(Int, String)]] = Future.successful(Vector.empty)
      override def loadStringInterningEntries(fromIdExclusive: Int, untilIdInclusive: Int)(implicit
          traceContext: TraceContext
      ): Future[Vector[(Int, String)]] = Future.successful(Vector.empty)
    }
    val stringInterning =
      new StringInterningImpl(emptyDatabase, StringInterningConfig(), loggerFactory)
    val party = Ref.Party.assertFromString("party")
    val recentRawStrings = mutable.LinkedHashMap.empty[String, Int]
    val seqMapper = ParallelIndexerSubscription.seqMapper(
      metrics = metrics,
      clock = simClock,
      logger = logger,
      activeContracts = mutable.LinkedHashMap.empty,
      recentRawStrings = recentRawStrings,
      executionContext = executionContext,
    ) _
    def processingBatch(
        stringInterningBuilder: StringInternalizingBuilderForIndexing,
        lastOffset: Long,
    ): ProcessingBatch =
      ProcessingBatch(
        batch = Vector.empty,
        updateBatch = UpdateBatch(
          ledgerEnd = ZeroLedgerEnd.copy(lastOffset = offset(lastOffset)),
          batchTraceContext = TraceContext.empty,
          batchSize = 1,
          offsetsUpdates = offsetsAndUpdates,
          eventCount = 0L,
          contractStateEvents = Vector.empty,
        ),
        missingDeactivatedActivations = Vector.empty,
        ledgerEndBeforeInputMapping = Some(ZeroLedgerEnd),
        stringInterningBuilder = stringInterningBuilder,
      )
    def stringInterningDtos(batch: ProcessingBatch): Vector[(Int, String)] =
      batch.batch.collect { case dto: DbDto.StringInterningDto =>
        dto.internalId -> dto.externalString
      }

    // batches N and N+1 are input mapped in parallel, both before batch N is sequentially mapped
    val builderN = stringInterning.internalizingBuilderForIndexing
    val builderN1 = stringInterning.internalizingBuilderForIndexing
    builderN.party.add(party)
    builderN1.party.add(party)
    builderN.resolve.futureValue.discard
    builderN1.resolve.futureValue.discard

    val batchN = seqMapper(
      ParallelIndexerSubscription.seqMapperZero(None, noOpBuilder),
      processingBatch(builderN, lastOffset = 1),
    ).futureValue
    val batchN1 = seqMapper(batchN, processingBatch(builderN1, lastOffset = 2)).futureValue

    stringInterningDtos(batchN) shouldBe Vector(1 -> "p|party")
    batchN.updateBatch.ledgerEnd.lastStringInterningId shouldBe 1
    stringInterningDtos(batchN1) shouldBe empty
    batchN1.updateBatch.ledgerEnd.lastStringInterningId shouldBe 1
    builderN1.party.lookup(party) shouldBe 1
    // kept for the batches after N+1 as long as batch N is not visible in the database
    recentRawStrings.toMap shouldBe Map("p|party" -> 1)
  }

  behavior of "refillMissingDeactivatedActivations"

  it should "correctly refill the missing activations" in {
    val missingDeactivatedActivations = Vector(
      SynCon(someSynchronizerId2, hashCid("A")) -> ActivationRef(123, 1230),
      SynCon(someSynchronizerId, hashCid("B")) -> ActivationRef(1234, 12340),
      SynCon(someSynchronizerId, hashCid("C")) -> ActivationRef(12345, 123450),
    )
    ParallelIndexerSubscription
      .refillMissingDeactivatedActivations(LedgerApiServerMetrics.ForTesting, logger)(
        resolvedInternalContractIds =
          missingDeactivatedActivations.map(p => p._1.contractId -> p._2.internalContractId).toMap,
        lastActivationsWithInternalContractIds = missingDeactivatedActivations
          .map(p => (p._1.synchronizerId -> p._2.internalContractId, p._2.eventSeqId))
          .toMap,
        ProcessingBatch(
          batch = Vector(
            someEventDeactivate.copy(
              synchronizer_id = someSynchronizerId2,
              contract_id = hashCid("A"),
            ),
            someEventDeactivate.copy(
              synchronizer_id = someSynchronizerId,
              contract_id = hashCid("C"),
            ),
            someEventDeactivate.copy(
              synchronizer_id = someSynchronizerId,
              contract_id = hashCid("B"),
            ),
            someEventDeactivate.copy(
              synchronizer_id = someSynchronizerId,
              contract_id = hashCid("B"),
              deactivated_event_sequential_id = Some(10000),
              internal_contract_id = Some(100000),
            ),
          ),
          updateBatch = UpdateBatch(
            ledgerEnd =
              previousLedgerEnd.copy(synchronizerIndices = previousLedgerEnd.synchronizerIndices),
            batchSize = 1,
            offsetsUpdates = Vector.empty,
            eventCount = 0L,
            batchTraceContext = TraceContext.empty,
            contractStateEvents = Vector.empty,
          ),
          missingDeactivatedActivations = missingDeactivatedActivations.map(_._1),
          ledgerEndBeforeInputMapping = None,
          stringInterningBuilder = noOpBuilder,
        ),
      ) should contain theSameElementsInOrderAs Vector(
      someEventDeactivate.copy(
        synchronizer_id = someSynchronizerId2,
        contract_id = hashCid("A"),
        deactivated_event_sequential_id = Some(123),
        internal_contract_id = Some(1230),
      ),
      someEventDeactivate.copy(
        synchronizer_id = someSynchronizerId,
        contract_id = hashCid("C"),
        deactivated_event_sequential_id = Some(12345),
        internal_contract_id = Some(123450),
      ),
      someEventDeactivate.copy(
        synchronizer_id = someSynchronizerId,
        contract_id = hashCid("B"),
        deactivated_event_sequential_id = Some(1234),
        internal_contract_id = Some(12340),
      ),
      someEventDeactivate.copy(
        synchronizer_id = someSynchronizerId,
        contract_id = hashCid("B"),
        deactivated_event_sequential_id = Some(10000),
        internal_contract_id = Some(100000),
      ),
    )
  }

  it should "report warning, but succeed, if activation is missing" in {
    val missingDeactivatedActivations = Vector(
      SynCon(someSynchronizerId2, hashCid("A")) -> None,
      SynCon(someSynchronizerId, hashCid("B")) -> Some(ActivationRef(1234, 12340)),
    )
    loggerFactory.assertLogs(
      LoggerNameContains("ParallelIndexerSubscription") && SuppressionRule.Level(Level.WARN)
    )(
      ParallelIndexerSubscription
        .refillMissingDeactivatedActivations(LedgerApiServerMetrics.ForTesting, logger)(
          resolvedInternalContractIds =
            missingDeactivatedActivations.collect { case (synCon, Some(actRef)) =>
              synCon.contractId -> actRef.internalContractId
            }.toMap,
          lastActivationsWithInternalContractIds =
            missingDeactivatedActivations.collect { case (synCon, Some(actRef)) =>
              (synCon.synchronizerId -> actRef.internalContractId) -> actRef.eventSeqId
            }.toMap,
          ProcessingBatch(
            batch = Vector(
              someEventDeactivate.copy(
                synchronizer_id = someSynchronizerId2,
                contract_id = hashCid("A"),
                deactivated_event_sequential_id = None,
                event_type = 3,
              )
            ),
            updateBatch = UpdateBatch(
              ledgerEnd =
                previousLedgerEnd.copy(synchronizerIndices = previousLedgerEnd.synchronizerIndices),
              batchSize = 1,
              offsetsUpdates = Vector.empty,
              eventCount = 0L,
              batchTraceContext = TraceContext.empty,
              contractStateEvents = Vector.empty,
            ),
            missingDeactivatedActivations = missingDeactivatedActivations.map(_._1),
            ledgerEndBeforeInputMapping = None,
            stringInterningBuilder = noOpBuilder,
          ),
        ) should contain theSameElementsInOrderAs Vector(
        someEventDeactivate.copy(
          synchronizer_id = someSynchronizerId2,
          contract_id = hashCid("A"),
          deactivated_event_sequential_id = None,
          internal_contract_id = None,
          event_type = 3,
        )
      ),
      _.warningMessage should include(
        s"Activation is missing for a deactivation for deactivated event with type:ConsumingExercise offset:1 nodeId:1 for synchronizerId:$someSynchronizerId2 contractId:${hashCid("A")}."
      ),
    )
  }

  it should "report error and fail, if activation was not even requested" in {
    val missingDeactivatedActivations = Vector(
      SynCon(someSynchronizerId, hashCid("B")) -> Some(ActivationRef(1234, 12340))
    )
    loggerFactory.assertInternalError[IllegalStateException](
      ParallelIndexerSubscription.refillMissingDeactivatedActivations(
        LedgerApiServerMetrics.ForTesting,
        logger,
      )(
        resolvedInternalContractIds =
          missingDeactivatedActivations.collect { case (synCon, Some(actRef)) =>
            synCon.contractId -> actRef.internalContractId
          }.toMap,
        lastActivationsWithInternalContractIds =
          missingDeactivatedActivations.collect { case (synCon, Some(actRef)) =>
            (synCon.synchronizerId -> actRef.internalContractId) -> actRef.eventSeqId
          }.toMap,
        ProcessingBatch(
          batch = Vector(
            someEventDeactivate.copy(
              synchronizer_id = someSynchronizerId2,
              contract_id = hashCid("A"),
              deactivated_event_sequential_id = None,
              event_type = 3,
            )
          ),
          updateBatch = UpdateBatch(
            ledgerEnd =
              previousLedgerEnd.copy(synchronizerIndices = previousLedgerEnd.synchronizerIndices),
            batchSize = 1,
            offsetsUpdates = Vector.empty,
            eventCount = 0L,
            batchTraceContext = TraceContext.empty,
            contractStateEvents = Vector.empty,
          ),
          missingDeactivatedActivations = missingDeactivatedActivations.map(_._1),
          ledgerEndBeforeInputMapping = None,
          stringInterningBuilder = noOpBuilder,
        ),
      ),
      _.getMessage should include(
        s"Programming error: deactivation reference is missing for deactivated event with type:ConsumingExercise offset:1 nodeId:1 for synchronizerId:$someSynchronizerId2 contractId:${hashCid("A")}, but lookup was not even initiated."
      ),
    )
  }

  behavior of "dbPrepare"

  it should "apply missing deactivated activations" in {
    def lastActivations(
        @unused _synchronizerContracts: Iterable[(SynchronizerId, Long)],
        @unused _beforeOrAtEventSeqId: Long,
    )(
        @unused _connection: Connection
    ): Map[(SynchronizerId, Long), Long] = Map(
      (someSynchronizerId, 5L) -> 2L,
      (someSynchronizerId2, 15L) -> 4L,
    )

    def resolveInternalContractIds(@unused _tc: TraceContext)(
        @unused _contractIds: Iterable[ContractId]
    ): Future[Map[ContractId, Long]] = Future.successful {
      Map(
        hashCid("#1") -> 5L,
        hashCid("#2") -> 7L,
        hashCid("#3") -> 15L,
      )
    }

    val dtos = Vector(someEventActivate)
    val ledgerEnd = LedgerEnd(
      lastOffset = offset(2),
      lastEventSeqId = 2000,
      lastStringInterningId = 300,
      lastPublicationTime = CantonTimestamp.MinValue,
      synchronizerIndices = Map(
        someSynchronizerId2 -> SynchronizerIndex(None, None, CantonTimestamp.assertFromLong(1L))
      ),
    )
    val inBatch = ProcessingBatch(
      batch = dtos,
      updateBatch = UpdateBatch(
        ledgerEnd = ledgerEnd,
        batchTraceContext = TraceContext.empty,
        batchSize = dtos.size,
        offsetsUpdates = Vector.empty,
        eventCount = 0L,
        contractStateEvents = Vector.empty,
      ),
      missingDeactivatedActivations = Vector(
        SynCon(someSynchronizerId, hashCid("#1")),
        SynCon(someSynchronizerId, hashCid("#2")),
        SynCon(someSynchronizerId2, hashCid("#3")),
      ),
      ledgerEndBeforeInputMapping = None,
      stringInterningBuilder = noOpBuilder,
    )

    val outBatchF = ParallelIndexerSubscription.dbPrepare(
      lastActivations,
      () => Some(ledgerEnd),
      mockDbDispatcher(new TestConnection),
      resolveInternalContractIds,
      executionContext,
      metrics,
      logger,
    )(inBatch)

    outBatchF.futureValue shouldBe
      Vector(
        (
          Some(someEventActivate),
          Some(
            UpdateBatch(
              ledgerEnd = ledgerEnd.copy(synchronizerIndices =
                Map(
                  someSynchronizerId2 -> SynchronizerIndex(
                    None,
                    None,
                    CantonTimestamp.assertFromLong(1L),
                  )
                )
              ),
              batchTraceContext = TraceContext.empty,
              batchSize = dtos.size,
              offsetsUpdates = Vector.empty,
              eventCount = 0L,
              contractStateEvents = Vector(
                ContractStateEvent.Activated(
                  contractId = someEventActivate.notPersistedContractId,
                  globalKey = None,
                  eventSequentialId = someEventActivate.event_sequential_id,
                  isInitial = true,
                )
              ),
            )
          ),
        )
      )
  }

  it should "build contractStateEvents from the batched DbDtos" in {
    val key1 = GlobalKey(
      templateId = Ref.Identifier.assertFromString("p:m:t"),
      packageName = Ref.PackageName.assertFromString("pkg-name"),
      key = Value.ValueInt64(10),
      hash = crypto.Hash.hashPrivateKey("k1"),
    )
    val key2 = GlobalKey(
      templateId = Ref.Identifier.assertFromString("p:m:t"),
      packageName = Ref.PackageName.assertFromString("pkg-name"),
      key = Value.ValueInt64(20),
      hash = crypto.Hash.hashPrivateKey("k2"),
    )
    val createActivate = someEventActivate.copy(
      event_type = PersistentEventType.Create.asInt,
      event_sequential_id = 10L,
      notPersistedContractId = hashCid("create"),
      notPersistedContractKey = Some(key1),
    )
    val assignActivate = someEventActivate.copy(
      event_type = PersistentEventType.Assign.asInt,
      event_sequential_id = 11L,
      notPersistedContractId = hashCid("assign"),
      notPersistedContractKey = None,
    )
    val consumingDeactivate = someEventDeactivate.copy(
      event_type = PersistentEventType.ConsumingExercise.asInt,
      event_sequential_id = 12L,
      deactivated_event_sequential_id = Some(7L),
      contract_id = hashCid("consume"),
      notPersistedContractKey = Some(key2),
    )
    val unassignDeactivate = someEventDeactivate.copy(
      event_type = PersistentEventType.Unassign.asInt,
      event_sequential_id = 13L,
      deactivated_event_sequential_id = Some(8L),
      contract_id = hashCid("unassign"),
      notPersistedContractKey = None,
    )
    // unrelated DbDto: skipped
    val unrelated = someEventPartyToParticipant
    val ledgerEnd = ZeroLedgerEnd.copy(lastOffset = offset(2))

    val result = ParallelIndexerSubscription.dbPrepare(
      lastActivations = (_, _) => _ => Map.empty,
      ledgerEndCache = () => Some(ledgerEnd),
      dbDispatcher = mockDbDispatcher(new TestConnection),
      resolveInternalContractIds = _ => _ => Future.successful(Map.empty[ContractId, Long]),
      executionContext = executionContext,
      logger = logger,
      metrics = LedgerApiServerMetrics.ForTesting,
    )(
      ProcessingBatch(
        batch = Vector(
          createActivate,
          assignActivate,
          unrelated,
          consumingDeactivate,
          unassignDeactivate,
        ),
        updateBatch = UpdateBatch(
          ledgerEnd = ledgerEnd,
          batchTraceContext = TraceContext.empty,
          batchSize = 5,
          offsetsUpdates = offsetsAndUpdates,
          eventCount = 0L,
          contractStateEvents = Vector.empty,
        ),
        missingDeactivatedActivations = Vector.empty,
        ledgerEndBeforeInputMapping = None,
        stringInterningBuilder = noOpBuilder,
      )
    )

    result.futureValue.map(_._2.map(_.contractStateEvents)) shouldBe Vector(
      None,
      None,
      None,
      None,
      Some(
        Vector(
          ContractStateEvent.Activated(
            contractId = createActivate.notPersistedContractId,
            globalKey = Some(key1),
            eventSequentialId = createActivate.event_sequential_id,
            isInitial = true,
          ),
          ContractStateEvent.Activated(
            contractId = assignActivate.notPersistedContractId,
            globalKey = None,
            eventSequentialId = assignActivate.event_sequential_id,
            isInitial = false,
          ),
          ContractStateEvent.Deactivated(
            contractId = consumingDeactivate.contract_id,
            globalKey = Some(key2),
            deactivatedEventSequentialId = 7L,
            isFinal = true,
          ),
          ContractStateEvent.Deactivated(
            contractId = unassignDeactivate.contract_id,
            globalKey = None,
            deactivatedEventSequentialId = 8L,
            isFinal = false,
          ),
        )
      ),
    )
  }

  it should "produce an empty contractStateEvents vector when there are no activate/deactivate DbDtos" in {
    val ledgerEnd = ZeroLedgerEnd.copy(lastOffset = offset(2))
    val result = ParallelIndexerSubscription.dbPrepare(
      lastActivations = (_, _) => _ => Map.empty,
      ledgerEndCache = () => Some(ledgerEnd),
      dbDispatcher = mockDbDispatcher(new TestConnection),
      resolveInternalContractIds = _ => _ => Future.successful(Map.empty[ContractId, Long]),
      executionContext = executionContext,
      logger = logger,
      metrics = LedgerApiServerMetrics.ForTesting,
    )(
      ProcessingBatch(
        batch = Vector(someEventPartyToParticipant, someEventPartyToParticipant),
        updateBatch = UpdateBatch(
          ledgerEnd = ledgerEnd,
          batchTraceContext = TraceContext.empty,
          offsetsUpdates = offsetsAndUpdates,
          batchSize = 2,
          eventCount = 0L,
          contractStateEvents = Vector.empty,
        ),
        missingDeactivatedActivations = Vector.empty,
        ledgerEndBeforeInputMapping = None,
        stringInterningBuilder = noOpBuilder,
      )
    )

    result.futureValue.map(_._2.map(_.contractStateEvents)) shouldBe Vector(
      None,
      Some(Vector.empty),
    )
  }

  it should "skip deactivations that, after refillMissingDeactivatedActivations, still have no deactivated_event_sequential_id" in {
    // A deactivation that arrived without an activation ref AND whose lookup was registered as
    // "no activation found" (Some(None)) is refilled to keep deactivated_event_sequential_id = None.
    // buildContractStateEvents must skip such deactivations.
    val skippedContractId = hashCid("skipped-no-ref")
    val deactivateWithoutRef = someEventDeactivate.copy(
      event_type = PersistentEventType.ConsumingExercise.asInt,
      event_sequential_id = 20L,
      deactivated_event_sequential_id = None,
      contract_id = skippedContractId,
    )
    val createActivate = someEventActivate.copy(
      event_type = PersistentEventType.Create.asInt,
      event_sequential_id = 21L,
      notPersistedContractId = hashCid("create"),
      notPersistedContractKey = None,
    )
    val ledgerEnd = ZeroLedgerEnd.copy(lastOffset = offset(2))
    def lastActivations(
        @unused _synchronizerContracts: Iterable[(SynchronizerId, Long)],
        @unused _beforeOrAtEventSeqId: Long,
    )(
        @unused _connection: Connection
    ): Map[(SynchronizerId, Long), Long] = Map.empty
    def resolveInternalContractIds(@unused _tc: TraceContext)(
        @unused _contractIds: Iterable[ContractId]
    ): Future[Map[ContractId, Long]] = Future.successful {
      Map(skippedContractId -> 5L)
    }

    val result = loggerFactory.assertLogs(
      ParallelIndexerSubscription.dbPrepare(
        lastActivations = lastActivations,
        ledgerEndCache = () => Some(ledgerEnd),
        dbDispatcher = mockDbDispatcher(new TestConnection),
        resolveInternalContractIds = resolveInternalContractIds,
        executionContext = executionContext,
        logger = logger,
        metrics = LedgerApiServerMetrics.ForTesting,
      )(
        ProcessingBatch(
          batch = Vector(deactivateWithoutRef, createActivate),
          updateBatch = UpdateBatch(
            ledgerEnd = ledgerEnd,
            batchTraceContext = TraceContext.empty,
            batchSize = 2,
            offsetsUpdates = offsetsAndUpdates,
            eventCount = 0L,
            contractStateEvents = Vector.empty,
          ),
          missingDeactivatedActivations =
            Vector(SynCon(deactivateWithoutRef.synchronizer_id, skippedContractId)),
          ledgerEndBeforeInputMapping = None,
          stringInterningBuilder = noOpBuilder,
        )
      ),
      _.warningMessage should include("Activation is missing for a deactivation"),
    )

    // Only the activation produces a ContractStateEvent; the deactivation is skipped.
    result.futureValue.map(_._2.map(_.contractStateEvents)) shouldBe Vector(
      None,
      Some(
        Vector(
          ContractStateEvent.Activated(
            contractId = createActivate.notPersistedContractId,
            globalKey = None,
            eventSequentialId = createActivate.event_sequential_id,
            isInitial = true,
          )
        )
      ),
    )
  }

  private def dbPrepareLookupBounds(ledgerEndO: Option[LedgerEnd]): Seq[Long] = {
    val lookupBounds = new AtomicReference[Seq[Long]](Seq.empty)
    def lastActivations(
        @unused _synchronizerContracts: Iterable[(SynchronizerId, Long)],
        beforeOrAtEventSeqId: Long,
    )(
        @unused _connection: Connection
    ): Map[(SynchronizerId, Long), Long] = {
      lookupBounds.updateAndGet(_ :+ beforeOrAtEventSeqId).discard
      Map.empty
    }
    val inBatch = ProcessingBatch(
      batch = Vector.empty,
      updateBatch = UpdateBatch(
        ledgerEnd = ZeroLedgerEnd,
        batchTraceContext = TraceContext.empty,
        batchSize = 0,
        offsetsUpdates = Vector.empty,
        eventCount = 0L,
        contractStateEvents = Vector.empty,
      ),
      missingDeactivatedActivations = Vector(SynCon(someSynchronizerId, hashCid("#1"))),
      ledgerEndBeforeInputMapping = None,
      stringInterningBuilder = noOpBuilder,
    )
    ParallelIndexerSubscription
      .dbPrepare(
        lastActivations,
        () => ledgerEndO,
        mockDbDispatcher(new TestConnection),
        _ => _ => Future.successful(Map(hashCid("#1") -> 5L)),
        executionContext,
        metrics,
        logger,
      )(inBatch)
      .futureValue
      .discard
    lookupBounds.get()
  }

  it should "look up last activations up to the provided ledger end" in {
    dbPrepareLookupBounds(Some(ZeroLedgerEnd.copy(lastEventSeqId = 1234L))) shouldBe Seq(1234L)
  }

  it should "not look up last activations without a ledger end" in {
    dbPrepareLookupBounds(None) shouldBe Seq.empty
  }

  behavior of "persistedLedgerEndCache"

  private val publishedLedgerEnd = ZeroLedgerEnd.copy(lastEventSeqId = 10L)
  private val repairLedgerEnd = ZeroLedgerEnd.copy(lastEventSeqId = 20L)

  it should "use the ledger end cache in normal mode" in {
    val ledgerEndCache = MutableLedgerEndCache()
    ledgerEndCache.set(Some(publishedLedgerEnd))
    val persisted = ParallelIndexerSubscription.persistedLedgerEndCache(
      repairMode = false,
      aggregatedLedgerEndForRepair = new AtomicReference(Some(repairLedgerEnd)),
      ledgerEndCache = ledgerEndCache,
    )
    persisted() shouldBe Some(publishedLedgerEnd)
  }

  it should "use the ledger end cache in repair mode before any event is ingested" in {
    val ledgerEndCache = MutableLedgerEndCache()
    ledgerEndCache.set(Some(publishedLedgerEnd))
    val persisted = ParallelIndexerSubscription.persistedLedgerEndCache(
      repairMode = true,
      aggregatedLedgerEndForRepair = new AtomicReference(None),
      ledgerEndCache = ledgerEndCache,
    )
    persisted() shouldBe Some(publishedLedgerEnd)
  }

  it should "follow the aggregated ledger end in repair mode" in {
    val ledgerEndCache = MutableLedgerEndCache()
    ledgerEndCache.set(Some(publishedLedgerEnd))
    val aggregatedLedgerEndForRepair = new AtomicReference[Option[LedgerEnd]](None)
    val persisted = ParallelIndexerSubscription.persistedLedgerEndCache(
      repairMode = true,
      aggregatedLedgerEndForRepair = aggregatedLedgerEndForRepair,
      ledgerEndCache = ledgerEndCache,
    )
    aggregatedLedgerEndForRepair.set(Some(repairLedgerEnd))
    persisted() shouldBe Some(repairLedgerEnd)
  }

  behavior of "batcher"

  it should "rebatch correctly" in {
    val updateBatch1 = UpdateBatch(
      ledgerEnd = ZeroLedgerEnd.copy(
        lastOffset = offset(2),
        synchronizerIndices = Map(
          someSynchronizerId2 -> SynchronizerIndex(None, None, CantonTimestamp.assertFromLong(1L))
        ),
      ),
      batchTraceContext = TraceContext.empty,
      batchSize = 3,
      offsetsUpdates = offsetsAndUpdates,
      eventCount = 0L,
      contractStateEvents = Vector.empty,
    )
    val updateBatch2 = updateBatch1.copy(batchSize = 1)
    val result = ParallelIndexerSubscription.batcher(
      batch = b => b
    )(
      Iterable(
        Some(someEventPartyToParticipant) -> None,
        Some(someEventPartyToParticipant) -> None,
        None -> Some(updateBatch1),
        Some(someEventPartyToParticipant) -> None,
        None -> Some(updateBatch2),
      )
    )
    result shouldBe DbBatch(
      completedBatches = Vector(updateBatch1, updateBatch2),
      content = Vector(
        someEventPartyToParticipant,
        someEventPartyToParticipant,
        someEventPartyToParticipant,
      ),
      usedInternalContractIds = Set.empty,
      batchSize = 3,
    )
  }

  behavior of "ingester"

  it should "apply ingestFunction and cleanUnusedBatch" in {
    val connection = new TestConnection

    val batchPayload = "Some batch payload"

    val ingestFunction: (Connection, String) => Unit = {
      case (`connection`, `batchPayload`) => ()
      case other => fail(s"Unexpected: $other")
    }

    val ledgerEnd = LedgerEnd(
      lastOffset = offset(2),
      lastEventSeqId = 2000,
      lastStringInterningId = 300,
      lastPublicationTime = CantonTimestamp.MinValue,
      synchronizerIndices = Map(
        someSynchronizerId2 -> SynchronizerIndex(None, None, CantonTimestamp.assertFromLong(1L))
      ),
    )
    val inBatch = DbBatch(
      completedBatches = Vector(
        UpdateBatch(
          ledgerEnd = ledgerEnd,
          batchTraceContext = TraceContext.empty,
          batchSize = 0,
          offsetsUpdates = Vector.empty,
          eventCount = 0L,
          contractStateEvents = Vector.empty,
        )
      ),
      content = batchPayload,
      usedInternalContractIds = Set.empty,
      batchSize = 0,
    )

    val persistedTransferOffsets = new AtomicBoolean(false)
    val zeroDbBatch = "zero"
    val outBatchF =
      ParallelIndexerSubscription.ingester(
        ingestFunction = ingestFunction,
        lockUsedContracts = _ => _ => _ => Set.empty,
        evictContractsFromCache = _ => (),
        reassignmentOffsetPersistence = new ReassignmentOffsetPersistence {
          override def persist(updates: Seq[(Offset, Update)], tracedLogger: TracedLogger)(implicit
              traceContext: TraceContext
          ): Future[Unit] = {
            persistedTransferOffsets.set(true)
            Future.unit
          }
        },
        zeroDbBatch = "zero",
        dbDispatcher = mockDbDispatcher(connection),
        executionContext = executionContext,
        metrics = metrics,
        logger = logger,
      )(traceContext)(inBatch)

    val outBatch = outBatchF.futureValue

    outBatch shouldBe
      DbBatch(
        completedBatches = Vector(
          UpdateBatch(
            ledgerEnd = ledgerEnd.copy(synchronizerIndices =
              Map(
                someSynchronizerId2 -> SynchronizerIndex(
                  None,
                  None,
                  CantonTimestamp.assertFromLong(1L),
                )
              )
            ),
            batchTraceContext = TraceContext.empty,
            batchSize = 0,
            offsetsUpdates = Vector.empty,
            eventCount = 0L,
            contractStateEvents = Vector.empty,
          )
        ),
        content = zeroDbBatch,
        usedInternalContractIds = Set.empty,
        batchSize = 0,
      )
    persistedTransferOffsets.get() shouldBe true
  }

  behavior of "synchronizerLedgerEndFromBatch"

  private val someSequencerIndex1 = CantonTimestamp.ofEpochMicro(123)
  private val someSequencerIndex2 = CantonTimestamp.ofEpochMicro(256)
  private val someRepairIndex1 = RepairIndex(
    timestamp = CantonTimestamp.ofEpochMicro(153),
    counter = RepairCounter(15),
  )
  private val someRepairIndex2 = RepairIndex(
    timestamp = CantonTimestamp.ofEpochMicro(156),
    counter = RepairCounter.Genesis,
  )
  private val someRecordTime1 = CantonTimestamp.ofEpochMicro(100)
  private val someRecordTime2 = CantonTimestamp.ofEpochMicro(300)
  private val someRepairCounter1 = RepairCounter(0)

  it should "populate correct ledger-end from batches for a sequencer counter moved" in {
    ParallelIndexerSubscription.ledgerEndSynchronizerIndexFrom(
      Vector(someSynchronizerId -> SynchronizerIndex.forSequencedUpdate(someSequencerIndex1))
    ) shouldBe Map(
      someSynchronizerId -> SynchronizerIndex.forSequencedUpdate(someSequencerIndex1)
    )
  }

  it should "populate correct ledger-end from batches for a repair counter moved" in {
    ParallelIndexerSubscription.ledgerEndSynchronizerIndexFrom(
      Vector(someSynchronizerId -> SynchronizerIndex.forRepairUpdate(someRepairIndex1))
    ) shouldBe Map(
      someSynchronizerId -> SynchronizerIndex.forRepairUpdate(someRepairIndex1)
    )
  }

  it should "populate correct ledger-end from batches for a mixed batch" in {
    ParallelIndexerSubscription.ledgerEndSynchronizerIndexFrom(
      Vector(
        someSynchronizerId -> SynchronizerIndex.forSequencedUpdate(someSequencerIndex1),
        someSynchronizerId -> SynchronizerIndex.forRepairUpdate(
          RepairIndex(someRecordTime1, someRepairCounter1)
        ),
        someSynchronizerId -> SynchronizerIndex.forSequencedUpdate(someSequencerIndex2),
        someSynchronizerId2 -> SynchronizerIndex.forRepairUpdate(someRepairIndex1),
        someSynchronizerId2 -> SynchronizerIndex.forRepairUpdate(someRepairIndex2),
        someSynchronizerId2 -> SynchronizerIndex.forFloatingUpdate(someRecordTime1),
      )
    ) shouldBe Map(
      someSynchronizerId -> SynchronizerIndex(
        Some(RepairIndex(someRecordTime1, someRepairCounter1)),
        Some(someSequencerIndex2),
        someSequencerIndex2,
      ),
      someSynchronizerId2 -> SynchronizerIndex(
        Some(someRepairIndex2),
        None,
        someRepairIndex2.timestamp,
      ),
    )
  }

  it should "populate correct ledger-end from batches for a mixed batch 2" in {
    ParallelIndexerSubscription.ledgerEndSynchronizerIndexFrom(
      Vector(
        someSynchronizerId -> SynchronizerIndex.forSequencedUpdate(someSequencerIndex1),
        someSynchronizerId -> SynchronizerIndex.forRepairUpdate(someRepairIndex1),
        someSynchronizerId -> SynchronizerIndex.forFloatingUpdate(someRecordTime2),
        someSynchronizerId2 -> SynchronizerIndex.forSequencedUpdate(someSequencerIndex1),
        someSynchronizerId2 -> SynchronizerIndex.forRepairUpdate(someRepairIndex2),
        someSynchronizerId3 -> SynchronizerIndex.forSequencedUpdate(someSequencerIndex1),
        someSynchronizerId3 -> SynchronizerIndex.forRepairUpdate(
          RepairIndex(someSequencerIndex1, RepairCounter.Genesis)
        ),
      )
    ) shouldBe Map(
      someSynchronizerId -> SynchronizerIndex(
        Some(someRepairIndex1),
        Some(someSequencerIndex1),
        someRecordTime2,
      ),
      someSynchronizerId2 -> SynchronizerIndex(
        Some(someRepairIndex2),
        Some(someSequencerIndex1),
        someRepairIndex2.timestamp,
      ),
      someSynchronizerId3 -> SynchronizerIndex(
        Some(RepairIndex(someSequencerIndex1, RepairCounter.Genesis)),
        Some(someSequencerIndex1),
        someSequencerIndex1,
      ),
    )
  }

  behavior of "ingestTail"

  def commandRejected(commandId: String): Update.SequencedCommandRejected =
    Update.SequencedCommandRejected(
      completionInfo = state.CompletionInfo(
        actAs = List(Ref.Party.assertFromString("party")),
        userId = Ref.UserId.assertFromString("user"),
        commandId = Ref.CommandId.assertFromString(commandId),
        optDeduplicationPeriod = None,
        submissionId = None,
        paidTrafficCost = NonNegativeLong.zero,
      ),
      reasonTemplate = Update.CommandRejected.FinalReason(new com.google.rpc.status.Status()),
      synchronizerId = someSynchronizerId,
      recordTime = someRecordTime1,
      isTransaction = true,
      transactionHash = None,
      traceContext = implicitly,
    )

  it should "conflate the completed batches of the db batches and store the resulting ledger end" in {
    def dbBatch(completedBatches: UpdateBatch*): DbBatch[Unit] =
      DbBatch(
        completedBatches = completedBatches.toVector,
        content = (),
        usedInternalContractIds = Set.empty,
        batchSize = 0,
      )

    val storedLedgerEnds = new AtomicReference[Vector[LedgerEnd]](Vector.empty)
    val ingestTail = ParallelIndexerSubscription.ingestTail[Unit](
      repairMode = false,
      aggregatedLedgerEndForRepair = new AtomicReference[Option[LedgerEnd]](None),
      storeLedgerEndF = ledgerEnd => {
        storedLedgerEnds.updateAndGet(_ :+ ledgerEnd).discard
        Future.unit
      },
      executionContext = executionContext,
    )

    // Nothing to store if no update batch completed
    ingestTail(Vector.empty).futureValue shouldBe None
    ingestTail(Vector(dbBatch(), dbBatch())).futureValue shouldBe None
    storedLedgerEnds.get() shouldBe empty

    val firstBatch = someUpdateBatch.copy(
      offsetsUpdates = Vector(offset(10) -> commandRejected("first"))
    )
    val secondBatch = someOtherUpdateBatch.copy(
      offsetsUpdates = Vector(offset(20) -> commandRejected("second"))
    )
    val tailBatch =
      ingestTail(Vector(dbBatch(firstBatch), dbBatch(), dbBatch(secondBatch))).futureValue.value
    tailBatch.ledgerEnd.lastOffset shouldBe offset(20)
    tailBatch.ledgerEnd.lastPublicationTime shouldBe CantonTimestamp.ofEpochMicro(25)
    tailBatch.batchTraceContext shouldBe secondBatch.batchTraceContext
    tailBatch.completedBatches shouldBe Vector(firstBatch, secondBatch)
    tailBatch.completedBatches.flatMap(_.offsetsUpdates).map(_._1) shouldBe Vector(
      offset(10),
      offset(20),
    )
    storedLedgerEnds.get() shouldBe Vector(tailBatch.ledgerEnd)
  }

  behavior of "aggregateLedgerEndForRepair"

  private val someAggregatedLedgerEndForRepair: Option[LedgerEnd] =
    Some(
      LedgerEnd(
        lastOffset = offset(5),
        lastEventSeqId = 2000,
        lastStringInterningId = 300,
        lastPublicationTime = CantonTimestamp.ofEpochMicro(5),
        synchronizerIndices = Map(
          someSynchronizerId -> SynchronizerIndex(
            None,
            Some(CantonTimestamp.ofEpochMicro(5)),
            CantonTimestamp.ofEpochMicro(5),
          ),
          someSynchronizerId2 -> SynchronizerIndex(
            Some(someRepairIndex2),
            Some(CantonTimestamp.ofEpochMicro(4)),
            CantonTimestamp.ofEpochMicro(4),
          ),
        ),
      )
    )

  private val someUpdateBatch: UpdateBatch = UpdateBatch(
    ledgerEnd = LedgerEnd(
      lastOffset = offset(10),
      lastEventSeqId = 2010,
      lastStringInterningId = 310,
      lastPublicationTime = CantonTimestamp.ofEpochMicro(15),
      synchronizerIndices = Map(
        someSynchronizerId -> SynchronizerIndex(
          None,
          Some(someSequencerIndex1),
          someSequencerIndex1,
        ),
        someSynchronizerId2 -> SynchronizerIndex(
          None,
          Some(someSequencerIndex1),
          someSequencerIndex1,
        ),
      ),
    ),
    batchTraceContext = TraceContext.empty,
    batchSize = 0,
    eventCount = 0L,
    offsetsUpdates = Vector(
      offset(9) ->
        Update.SequencerIndexMoved(
          synchronizerId = someSynchronizerId,
          recordTime = someSequencerIndex1,
          traceContext = implicitly,
        ),
      offset(10) ->
        Update.SequencerIndexMoved(
          synchronizerId = someSynchronizerId2,
          recordTime = someSequencerIndex1,
          traceContext = implicitly,
        ),
    ),
    contractStateEvents = Vector.empty,
  )

  val someOtherUpdateBatch: UpdateBatch = UpdateBatch(
    ledgerEnd = LedgerEnd(
      lastOffset = offset(20),
      lastEventSeqId = 2020,
      lastStringInterningId = 320,
      lastPublicationTime = CantonTimestamp.ofEpochMicro(25),
      synchronizerIndices = Map(
        someSynchronizerId -> SynchronizerIndex(
          None,
          Some(someSequencerIndex2),
          someSequencerIndex2,
        ),
        someSynchronizerId2 -> SynchronizerIndex(
          None,
          Some(someSequencerIndex2),
          someSequencerIndex2,
        ),
      ),
    ),
    batchTraceContext = TraceContext.empty,
    batchSize = 0,
    offsetsUpdates = Vector(
      offset(19) ->
        Update.SequencerIndexMoved(
          synchronizerId = someSynchronizerId,
          recordTime = someSequencerIndex2,
          traceContext = implicitly,
        ),
      offset(20) ->
        Update.SequencerIndexMoved(
          synchronizerId = someSynchronizerId2,
          recordTime = someSequencerIndex2,
          traceContext = implicitly,
        ),
    ),
    eventCount = 0L,
    contractStateEvents = Vector.empty,
  )

  it should "aggregate the ledger end instead of storing it in repair mode" in {
    val aggregatedLedgerEndForRepair = new AtomicReference[Option[LedgerEnd]](None)
    val ingestTail = ParallelIndexerSubscription.ingestTail[Unit](
      repairMode = true,
      aggregatedLedgerEndForRepair = aggregatedLedgerEndForRepair,
      storeLedgerEndF = _ => fail("the ledger end must not be stored in repair mode"),
      executionContext = executionContext,
    )
    val tailBatch: TailBatch = ingestTail(
      Vector(
        DbBatch(
          completedBatches = Vector(someUpdateBatch, someOtherUpdateBatch),
          content = (),
          usedInternalContractIds = Set.empty,
          batchSize = 0,
        )
      )
    ).futureValue.value
    tailBatch.ledgerEnd.lastOffset shouldBe offset(20)
    aggregatedLedgerEndForRepair.get() shouldBe Some(tailBatch.ledgerEnd)
  }

  it should "correctly aggregate if batch has no new synchronizer-indexes" in {
    val aggregateLedgerEndForRepairRef =
      new AtomicReference[Option[LedgerEnd]](
        someAggregatedLedgerEndForRepair
      )
    ParallelIndexerSubscription
      .aggregateLedgerEndForRepair(aggregateLedgerEndForRepairRef)
      .apply(someAggregatedLedgerEndForRepair.value)
    aggregateLedgerEndForRepairRef.get() shouldBe someAggregatedLedgerEndForRepair
  }

  it should "correctly aggregate if old state is empty" in {
    val aggregateLedgerEndForRepairRef =
      new AtomicReference[Option[LedgerEnd]](None)
    ParallelIndexerSubscription
      .aggregateLedgerEndForRepair(aggregateLedgerEndForRepairRef)
      .apply(someUpdateBatch.ledgerEnd)
    ParallelIndexerSubscription
      .aggregateLedgerEndForRepair(aggregateLedgerEndForRepairRef)
      .apply(someOtherUpdateBatch.ledgerEnd)
    aggregateLedgerEndForRepairRef.get() shouldBe
      Some(
        LedgerEnd(
          lastOffset = offset(20),
          lastEventSeqId = 2020,
          lastStringInterningId = 320,
          lastPublicationTime = CantonTimestamp.ofEpochMicro(25),
          Map(
            someSynchronizerId -> SynchronizerIndex(
              None,
              Some(someSequencerIndex2),
              someSequencerIndex2,
            ),
            someSynchronizerId2 -> SynchronizerIndex(
              None,
              Some(someSequencerIndex2),
              someSequencerIndex2,
            ),
          ),
        )
      )
  }

  it should "correctly aggregate old and new ledger-end and synchronizer indexes" in {
    val aggregateLedgerEndForRepairRef =
      new AtomicReference[Option[LedgerEnd]](
        someAggregatedLedgerEndForRepair
      )
    ParallelIndexerSubscription
      .aggregateLedgerEndForRepair(aggregateLedgerEndForRepairRef)
      .apply(someUpdateBatch.ledgerEnd)
    ParallelIndexerSubscription
      .aggregateLedgerEndForRepair(aggregateLedgerEndForRepairRef)
      .apply(someOtherUpdateBatch.ledgerEnd)
    aggregateLedgerEndForRepairRef.get() shouldBe
      Some(
        LedgerEnd(
          lastOffset = offset(20),
          lastEventSeqId = 2020,
          lastStringInterningId = 320,
          lastPublicationTime = CantonTimestamp.ofEpochMicro(25),
          Map(
            someSynchronizerId -> SynchronizerIndex(
              None,
              Some(someSequencerIndex2),
              someSequencerIndex2,
            ),
            someSynchronizerId2 -> SynchronizerIndex(
              Some(someRepairIndex2),
              Some(someSequencerIndex2),
              someSequencerIndex2,
            ),
          ),
        )
      )
  }

  behavior of "postProcess"

  it should "derive the post-publish data of each completed batch with its own publication time" in {
    val firstBatch = someUpdateBatch.copy(
      offsetsUpdates = Vector(offset(10) -> commandRejected("first"))
    )
    val secondBatch = someOtherUpdateBatch.copy(
      offsetsUpdates = Vector(offset(20) -> commandRejected("second"))
    )
    val tailBatch = TailBatch(
      ledgerEnd = LedgerEnd.combineUpdates(firstBatch.ledgerEnd, secondBatch.ledgerEnd),
      batchTraceContext = secondBatch.batchTraceContext,
      completedBatches = Vector(firstBatch, secondBatch),
    )
    val processed =
      new AtomicReference[Vector[(Vector[PostPublishData], TraceContext)]](Vector.empty)

    val updateBatch = ParallelIndexerSubscription
      .postProcess(
        processor = (postPublishData, traceContext) => {
          processed.updateAndGet(_ :+ (postPublishData -> traceContext)).discard
          Future.unit
        },
        executionContext = executionContext,
      )(tailBatch)
      .futureValue

    processed.get().map(_._2) shouldBe Vector(secondBatch.batchTraceContext)
    processed.get().flatMap(_._1).map(data => data.offset -> data.publicationTime) shouldBe Vector(
      offset(10) -> CantonTimestamp.ofEpochMicro(15),
      offset(20) -> CantonTimestamp.ofEpochMicro(25),
    )
    updateBatch.ledgerEnd shouldBe tailBatch.ledgerEnd
    updateBatch.offsetsUpdates.map(_._1) shouldBe Vector(offset(10), offset(20))
  }

  behavior of "commitRepair"

  def toBatch(offsetsUpdates: Vector[(Offset, Update)]) = UpdateBatch(
    ledgerEnd = ZeroLedgerEnd,
    batchTraceContext = TraceContext.empty,
    batchSize = 0,
    offsetsUpdates = offsetsUpdates,
    eventCount = 0L,
    contractStateEvents = Vector.empty,
  )

  it should "trigger storing ledger-end on CommitRepair" in {
    val ledgerEndStoredPromise = Promise[Unit]()
    val processingEndStoredPromise = Promise[Unit]()
    val updateInMemoryStatePromise = Promise[Unit]()
    val aggregatedLedgerEnd =
      new AtomicReference[Option[LedgerEnd]](
        Some(
          LedgerEnd(
            lastOffset = offset(1),
            lastEventSeqId = 1,
            lastStringInterningId = 1,
            lastPublicationTime = CantonTimestamp.MinValue,
            synchronizerIndices = Map.empty,
          )
        )
      )
    val input = toBatch(
      Vector(
        offset(13) -> update,
        offset(14) -> update,
        offset(15) -> Update.CommitRepair(),
      )
    )
    ParallelIndexerSubscription
      .commitRepair(
        storeLedgerEndUpdate = _ => {
          ledgerEndStoredPromise.success(())
          Future.unit
        },
        storePostProcessingEnd = _ => {
          processingEndStoredPromise.success(())
          Future.unit
        },
        updateInMemoryState = _ => updateInMemoryStatePromise.success(()),
        aggregatedLedgerEnd = aggregatedLedgerEnd,
        logger = loggerFactory.getTracedLogger(this.getClass),
        executionContext = executionContext,
      )(implicitly)(input)
      .futureValue shouldBe input
    ledgerEndStoredPromise.future.isCompleted shouldBe true
    processingEndStoredPromise.future.isCompleted shouldBe true
    updateInMemoryStatePromise.future.isCompleted shouldBe true
  }

  it should "not trigger storing ledger-end on non CommitRepair Updates" in {
    val ledgerEndStoredPromise = Promise[Unit]()
    val processingEndStoredPromise = Promise[Unit]()
    val updateInMemoryStatePromise = Promise[Unit]()
    val aggregatedLedgerEnd =
      new AtomicReference[Option[LedgerEnd]](
        Some(
          LedgerEnd(
            lastOffset = offset(1),
            lastEventSeqId = 1,
            lastStringInterningId = 1,
            lastPublicationTime = CantonTimestamp.MinValue,
            synchronizerIndices = Map.empty,
          )
        )
      )
    val input = toBatch(
      Vector(
        offset(13) -> update,
        offset(14) -> update,
      )
    )
    ParallelIndexerSubscription
      .commitRepair(
        storeLedgerEndUpdate = _ => {
          ledgerEndStoredPromise.success(())
          Future.unit
        },
        storePostProcessingEnd = _ => {
          processingEndStoredPromise.success(())
          Future.unit
        },
        updateInMemoryState = _ => updateInMemoryStatePromise.success(()),
        aggregatedLedgerEnd = aggregatedLedgerEnd,
        logger = loggerFactory.getTracedLogger(this.getClass),
        executionContext = executionContext,
      )(implicitly)(input)
      .futureValue shouldBe input
    ledgerEndStoredPromise.future.isCompleted shouldBe false
    processingEndStoredPromise.future.isCompleted shouldBe false
    updateInMemoryStatePromise.future.isCompleted shouldBe false
  }

  behavior of "monotonicOffsetValidator"

  it should "throw if offsets are not in a strictly increasing order" in
    loggerFactory.assertInternalError[IllegalStateException](
      {
        val offsetsUpdates: Vector[(Offset, Update)] = Vector(
          offset(1L) -> Update.SequencerIndexMoved(
            synchronizerId = SynchronizerId.tryFromString("x::synchronizer"),
            recordTime = CantonTimestamp.Epoch,
            traceContext = implicitly,
          ),
          offset(3L) -> Update.SequencerIndexMoved(
            synchronizerId = SynchronizerId.tryFromString("x::synchronizer"),
            recordTime = CantonTimestamp.ofEpochSecond(1),
            traceContext = implicitly,
          ),
          offset(2L) -> Update.SequencerIndexMoved(
            synchronizerId = SynchronizerId.tryFromString("x::synchronizer"),
            recordTime = CantonTimestamp.ofEpochSecond(2),
            traceContext = implicitly,
          ),
        )

        val testSink = Source(offsetsUpdates)
          .via(
            ParallelIndexerSubscription.monotonicityValidator(
              initialLedgerEnd = None
            )(logger)
          )
          .runWith(TestSink.probe)

        testSink.request(3)
        testSink.expectNextN(offsetsUpdates.take(2))

        throw testSink.expectError()
      },
      _.getMessage shouldBe "Monotonic Offset violation detected from Offset(3) to Offset(2)",
    )

  it should "throw if offsets are not in a strictly increasing compared to the initial offset" in
    loggerFactory.assertInternalError[IllegalStateException](
      {
        val offsetsUpdates: Vector[(Offset, Update)] = Vector(
          offset(1L) -> Update.SequencerIndexMoved(
            synchronizerId = SynchronizerId.tryFromString("x::synchronizer"),
            recordTime = CantonTimestamp.Epoch,
            traceContext = implicitly,
          )
        )

        val testSink = Source(offsetsUpdates)
          .via(
            ParallelIndexerSubscription.monotonicityValidator(
              initialLedgerEnd = Some(initialLedgerEnd(Offset.tryFromLong(2)))
            )(logger)
          )
          .runWith(TestSink.probe)

        testSink.request(1)
        throw testSink.expectError()
      },
      _.getMessage shouldBe "Monotonic Offset violation detected from Offset(2) to Offset(1)",
    )

  it should "throw if sequenced timestamps decrease" in
    loggerFactory.assertInternalError[IllegalStateException](
      {
        val offsetsUpdates: Vector[(Offset, Update)] = Vector(
          offset(1L) -> Update.SequencerIndexMoved(
            synchronizerId = SynchronizerId.tryFromString("x::synchronizer"),
            recordTime = CantonTimestamp.ofEpochSecond(1),
            traceContext = implicitly,
          ),
          offset(2L) -> Update.SequencerIndexMoved(
            synchronizerId = SynchronizerId.tryFromString("x::synchronizer"),
            recordTime = CantonTimestamp.Epoch,
            traceContext = implicitly,
          ),
        )

        val testSink = Source(offsetsUpdates)
          .via(
            ParallelIndexerSubscription.monotonicityValidator(
              initialLedgerEnd = None
            )(logger)
          )
          .runWith(TestSink.probe[(Offset, Update)])

        testSink.request(2)
        testSink.expectNextN(offsetsUpdates.take(1))

        throw testSink.expectError()
      },
      _.getMessage should include regex raw"Monotonicity violation detected: record time decreases from .* to .* at offset Offset\(2\)",
    )

  it should "throw if sequenced timestamps decrease compared to clean synchronizer index" in
    loggerFactory.assertInternalError[IllegalStateException](
      {
        val offsetsUpdates: Vector[(Offset, Update)] = Vector(
          offset(2L) -> Update.SequencerIndexMoved(
            synchronizerId = someSynchronizerId,
            recordTime = CantonTimestamp.ofEpochSecond(1),
            traceContext = implicitly,
          )
        )

        val testSink = Source(offsetsUpdates)
          .via(
            ParallelIndexerSubscription.monotonicityValidator(
              initialLedgerEnd = Some(
                LedgerEnd(
                  lastOffset = offset(1L),
                  lastEventSeqId = 0L,
                  lastStringInterningId = 0,
                  lastPublicationTime = CantonTimestamp.MinValue,
                  synchronizerIndices = Map(
                    someSynchronizerId ->
                      SynchronizerIndex.forSequencedUpdate(
                        CantonTimestamp.ofEpochSecond(10)
                      )
                  ),
                )
              )
            )(logger)
          )
          .runWith(TestSink.probe[(Offset, Update)])

        testSink.request(1)
        throw testSink.expectError()
      },
      _.getMessage should include regex raw"Monotonicity violation detected: record time decreases from .* to .* at offset Offset\(2\)",
    )

  it should "throw if sequenced timestamps not increasing" in
    loggerFactory.assertInternalError[IllegalStateException](
      {
        val offsetsUpdates: Vector[(Offset, Update)] = Vector(
          offset(1L) -> Update.SequencerIndexMoved(
            synchronizerId = SynchronizerId.tryFromString("x::synchronizer"),
            recordTime = CantonTimestamp.ofEpochSecond(1),
            traceContext = implicitly,
          ),
          offset(2L) -> Update.SequencerIndexMoved(
            synchronizerId = SynchronizerId.tryFromString("x::synchronizer"),
            recordTime = CantonTimestamp.ofEpochSecond(1),
            traceContext = implicitly,
          ),
        )

        val testSink = Source(offsetsUpdates)
          .via(
            ParallelIndexerSubscription.monotonicityValidator(
              initialLedgerEnd = None
            )(logger)
          )
          .runWith(TestSink.probe[(Offset, Update)])

        testSink.request(2)
        testSink.expectNextN(offsetsUpdates.take(1))

        throw testSink.expectError()
      },
      _.getMessage should include regex raw"Monotonicity violation detected: sequencer timestamp did not increase from .* to .* at offset Offset\(2\)",
    )

  it should "throw if sequenced timestamps not increasing compared to clean synchronizer index" in
    loggerFactory.assertInternalError[IllegalStateException](
      {
        val offsetsUpdates: Vector[(Offset, Update)] = Vector(
          offset(2L) -> Update.SequencerIndexMoved(
            synchronizerId = someSynchronizerId,
            recordTime = CantonTimestamp.ofEpochSecond(1),
            traceContext = implicitly,
          )
        )

        val testSink = Source(offsetsUpdates)
          .via(
            ParallelIndexerSubscription.monotonicityValidator(
              initialLedgerEnd = Some(
                LedgerEnd(
                  offset(1L),
                  0L,
                  0,
                  CantonTimestamp.MinValue,
                  Map(
                    someSynchronizerId -> SynchronizerIndex.forSequencedUpdate(
                      CantonTimestamp.ofEpochSecond(1)
                    )
                  ),
                )
              )
            )(logger)
          )
          .runWith(TestSink.probe[(Offset, Update)])

        testSink.request(1)
        throw testSink.expectError()
      },
      _.getMessage should include regex raw"Monotonicity violation detected: sequencer timestamp did not increase from .* to .* at offset Offset\(2\)",
    )

  it should "throw if repair counters decrease" in
    loggerFactory.assertInternalError[IllegalStateException](
      {
        val offsetsUpdates: Vector[(Offset, Update)] = Vector(
          offset(1L) -> repairUpdate(CantonTimestamp.Epoch, RepairCounter(15L)),
          offset(2L) -> repairUpdate(CantonTimestamp.Epoch, RepairCounter(13L)),
        )

        val testSink = Source(offsetsUpdates)
          .via(
            ParallelIndexerSubscription.monotonicityValidator(
              initialLedgerEnd = None
            )(logger)
          )
          .runWith(TestSink.probe[(Offset, Update)])

        testSink.request(2)
        testSink.expectNextN(offsetsUpdates.take(1))

        throw testSink.expectError()
      },
      _.getMessage should include regex
        raw"Monotonicity violation detected: repair index did not increase from .* to .* at offset Offset\(2\)",
    )

  it should "throw if repair counters are the same" in
    loggerFactory.assertInternalError[IllegalStateException](
      {
        val offsetsUpdates: Vector[(Offset, Update)] = Vector(
          offset(1L) -> repairUpdate(CantonTimestamp.Epoch, RepairCounter(15L)),
          offset(2L) -> repairUpdate(CantonTimestamp.Epoch, RepairCounter(15L)),
        )

        val testSink = Source(offsetsUpdates)
          .via(
            ParallelIndexerSubscription.monotonicityValidator(
              initialLedgerEnd = None
            )(logger)
          )
          .runWith(TestSink.probe[(Offset, Update)])

        testSink.request(2)
        testSink.expectNextN(offsetsUpdates.take(1))

        throw testSink.expectError()
      },
      _.getMessage should include regex
        raw"Monotonicity violation detected: repair index did not increase from .* to .* at offset Offset\(2\)",
    )

  it should "throw if repair counters decrease compared to clean synchronizer index" in
    loggerFactory.assertInternalError[IllegalStateException](
      {
        val offsetsUpdates: Vector[(Offset, Update)] = Vector(
          offset(2L) -> repairUpdate(CantonTimestamp.ofEpochSecond(10), RepairCounter(15L))
        )
        val testSink = Source(offsetsUpdates)
          .via(
            ParallelIndexerSubscription.monotonicityValidator(
              initialLedgerEnd = Some(
                LedgerEnd(
                  offset(1L),
                  0L,
                  0,
                  CantonTimestamp.MinValue,
                  Map(
                    someSynchronizerId -> SynchronizerIndex.forRepairUpdate(
                      RepairIndex(
                        counter = RepairCounter(20L),
                        timestamp = CantonTimestamp.ofEpochSecond(10),
                      )
                    )
                  ),
                )
              )
            )(logger)
          )
          .runWith(TestSink.probe[(Offset, Update)])

        testSink.request(1)
        throw testSink.expectError()
      },
      _.getMessage should include regex
        raw"Monotonicity violation detected: repair index did not increase from .* to .* at offset Offset\(2\)",
    )

  it should "throw if repair counters are the same compared to clean synchronizer index" in
    loggerFactory.assertInternalError[IllegalStateException](
      {
        val offsetsUpdates: Vector[(Offset, Update)] = Vector(
          offset(2L) -> repairUpdate(CantonTimestamp.ofEpochSecond(10), RepairCounter(15L))
        )
        val testSink = Source(offsetsUpdates)
          .via(
            ParallelIndexerSubscription.monotonicityValidator(
              initialLedgerEnd = Some(
                LedgerEnd(
                  offset(1L),
                  0L,
                  0,
                  CantonTimestamp.MinValue,
                  Map(
                    someSynchronizerId -> SynchronizerIndex.forRepairUpdate(
                      RepairIndex(
                        counter = RepairCounter(15L),
                        timestamp = CantonTimestamp.ofEpochSecond(10),
                      )
                    )
                  ),
                )
              )
            )(logger)
          )
          .runWith(TestSink.probe[(Offset, Update)])

        testSink.request(1)
        throw testSink.expectError()
      },
      _.getMessage should include regex
        raw"Monotonicity violation detected: repair index did not increase from .* to .* at offset Offset\(2\)",
    )

  it should "throw if record time decreases for floating events" in
    loggerFactory.assertInternalError[IllegalStateException](
      {
        val offsetsUpdates: Vector[(Offset, Update)] = Vector(
          offset(1L) -> floatingUpdate(CantonTimestamp.ofEpochSecond(10)),
          offset(2L) -> floatingUpdate(CantonTimestamp.ofEpochSecond(10)),
          offset(3L) -> floatingUpdate(CantonTimestamp.Epoch),
        )

        val testSink = Source(offsetsUpdates)
          .via(
            ParallelIndexerSubscription.monotonicityValidator(
              initialLedgerEnd = None
            )(logger)
          )
          .runWith(TestSink.probe[(Offset, Update)])

        testSink.request(3)
        testSink.expectNextN(offsetsUpdates.take(2))

        throw testSink.expectError()
      },
      _.getMessage should include regex
        raw"Monotonicity violation detected: record time decreases from .* to .* at offset Offset\(3\)",
    )

  it should "throw if record time decreases for floating events compared to clean synchronizer index" in
    loggerFactory.assertInternalError[IllegalStateException](
      {
        val offsetsUpdates: Vector[(Offset, Update)] = Vector(
          offset(2L) -> floatingUpdate(CantonTimestamp.ofEpochSecond(10))
        )
        val testSink = Source(offsetsUpdates)
          .via(
            ParallelIndexerSubscription.monotonicityValidator(
              initialLedgerEnd = Some(
                LedgerEnd(
                  offset(1L),
                  0L,
                  0,
                  CantonTimestamp.MinValue,
                  Map(
                    someSynchronizerId -> SynchronizerIndex.forFloatingUpdate(
                      CantonTimestamp.ofEpochSecond(11)
                    )
                  ),
                )
              )
            )(logger)
          )
          .runWith(TestSink.probe[(Offset, Update)])

        testSink.request(1)
        throw testSink.expectError()
      },
      _.getMessage should include regex
        raw"Monotonicity violation detected: record time decreases from .* to .* at offset Offset\(2\)",
    )

  def update: Update =
    Update.SequencerIndexMoved(
      synchronizerId = SynchronizerId.tryFromString("x::synchronizer"),
      recordTime = CantonTimestamp.now(),
      traceContext = implicitly,
    )

  def repairUpdate(recordTime: CantonTimestamp, repairCounter: RepairCounter): Update =
    RepairParticipantEventUpdate(
      updateId = TestUpdateId("15000"),
      workflowId = None,
      synchronizerId = someSynchronizerId,
      recordTime = recordTime,
      events = Seq(),
      category = PersistentParticipantEventUpdateCategory.AcsImportTxStyle,
      traceContext = TraceContext.empty,
      repairCounter = repairCounter,
    )

  def floatingUpdate(recordTime: CantonTimestamp): Update =
    TopologyTransactionEffective(
      updateId = TestUpdateId("16000"),
      events = Set.empty,
      genericTopologyEvents = Nil,
      synchronizerId = someSynchronizerId,
      effectiveTime = recordTime,
      traceContext = TraceContext.empty,
    )

  behavior of "reInsertContracts"

  it should "return empty for empty input" in {
    ParallelIndexerSubscription
      .reInsertContracts(
        ledgerApiContractStore = MockLedgerApiContractStore(
          expectedLookup = Set.empty,
          lookupResult = Map.empty,
          expectedStore = Set.empty,
          storeResult = Map.empty,
        ),
        executionContext = parallelExecutionContext,
        logger = logger,
      )(implicitly)(List())
      .futureValue shouldBe List()
  }

  it should "return the same if all contracts found with the same ID" in {
    val c1 = contract
    val c2 = contract
    val c3 = contract
    val c4 = contract
    val c5 = contract
    val updatesFixture =
      List(
        offset(1) -> sequencedTransaction(
          Map(
            1L -> c1,
            2L -> c2,
          )
        ),
        offset(2) -> repairTransaction(
          Map(
            2L -> c2,
            3L -> c3,
          )
        ),
        offset(3) -> sequencedReassignment(
          Map(
            3L -> c3,
            4L -> c4,
          )
        ),
        offset(4) -> repairReassignment(
          Map(
            4L -> c4,
            5L -> c5,
          )
        ),
        offset(5) -> onlinePartyReplication(
          Map(
            5L -> c5,
            1L -> c1,
          )
        ),
      )
    ParallelIndexerSubscription
      .reInsertContracts(
        ledgerApiContractStore = MockLedgerApiContractStore(
          expectedLookup = Set(
            c1.contractId,
            c2.contractId,
            c3.contractId,
            c4.contractId,
            c5.contractId,
          ),
          lookupResult = Map(
            c1.contractId -> 1L,
            c2.contractId -> 2L,
            c3.contractId -> 3L,
            c4.contractId -> 4L,
            c5.contractId -> 5L,
          ),
          expectedStore = Set.empty,
          storeResult = Map.empty,
        ),
        executionContext = parallelExecutionContext,
        logger = logger,
      )(traceContext)(updatesFixture)
      .futureValue shouldBe updatesFixture
  }

  it should "preserve each update's own trace context when replacing internal contract IDs" in {
    // Update carries its trace context in a second, implicit parameter list. The generated `copy`
    // does not reproduce that list, so it is re-resolved from whatever implicit is in scope at the
    // call site -- and case class equality ignores it, so the `shouldBe` comparisons used by the
    // other tests here cannot see the difference. Hence the explicit assertion below.
    val c1 = contract
    val c2 = contract
    val updateTraceContext =
      W3CTraceContext("00-9caf33ee8c95383e5563f3b99a2bf90f-fdd860fe948aa866-01").toTraceContext
    updateTraceContext should not be TraceContext.empty

    // built under a trace context that differs from the ambient one passed to reInsertContracts
    val updatesFixture = {
      implicit val traceContext: TraceContext = updateTraceContext
      List(
        offset(1) -> sequencedTransaction(Map(1L -> c1, 2L -> c2)),
        offset(2) -> repairTransaction(Map(1L -> c1, 2L -> c2)),
        offset(3) -> sequencedReassignment(Map(1L -> c1, 2L -> c2)),
        offset(4) -> repairReassignment(Map(1L -> c1, 2L -> c2)),
        offset(5) -> onlinePartyReplication(Map(1L -> c1, 2L -> c2)),
      )
    }
    updatesFixture.map(_._2.traceContext) shouldBe List.fill(5)(updateTraceContext)

    ParallelIndexerSubscription
      .reInsertContracts(
        ledgerApiContractStore = MockLedgerApiContractStore(
          expectedLookup = Set(c1.contractId, c2.contractId),
          // c2 comes back under a different internal contract id, so every update gets copied
          lookupResult = Map(c1.contractId -> 1L, c2.contractId -> 12L),
          expectedStore = Set.empty,
          storeResult = Map.empty,
        ),
        executionContext = parallelExecutionContext,
        logger = logger,
      )(traceContext)(updatesFixture)
      .futureValue
      .map(_._2.traceContext) shouldBe List.fill(5)(updateTraceContext)
  }

  it should "replace internal contract ID if changed" in {
    val c1 = contract
    val c2 = contract
    val c3 = contract
    val c4 = contract
    val c5 = contract
    val c6 = contract
    ParallelIndexerSubscription
      .reInsertContracts(
        ledgerApiContractStore = MockLedgerApiContractStore(
          expectedLookup = Set(
            c1.contractId,
            c2.contractId,
            c3.contractId,
            c4.contractId,
            c5.contractId,
            c6.contractId,
          ),
          lookupResult = Map(
            c1.contractId -> 1L,
            c2.contractId -> 2L,
            c3.contractId -> 3L,
            c4.contractId -> 4L,
            c5.contractId -> 5L,
            c6.contractId -> 16L,
          ),
          expectedStore = Set.empty,
          storeResult = Map.empty,
        ),
        executionContext = parallelExecutionContext,
        logger = logger,
      )(traceContext)(
        List(
          offset(1) -> sequencedTransaction(
            Map(
              1L -> c1,
              2L -> c2,
              6L -> c6,
            )
          ),
          offset(2) -> repairTransaction(
            Map(
              2L -> c2,
              3L -> c3,
              6L -> c6,
            )
          ),
          offset(3) -> sequencedReassignment(
            Map(
              3L -> c3,
              4L -> c4,
              6L -> c6,
            )
          ),
          offset(4) -> repairReassignment(
            Map(
              4L -> c4,
              5L -> c5,
              6L -> c6,
            )
          ),
          offset(5) -> onlinePartyReplication(
            Map(
              5L -> c5,
              1L -> c1,
              6L -> c6,
            )
          ),
        )
      )
      .futureValue shouldBe List(
      offset(1) -> sequencedTransaction(
        Map(
          1L -> c1,
          2L -> c2,
          16L -> c6,
        )
      ),
      offset(2) -> repairTransaction(
        Map(
          2L -> c2,
          3L -> c3,
          16L -> c6,
        )
      ),
      offset(3) -> sequencedReassignment(
        Map(
          3L -> c3,
          4L -> c4,
          16L -> c6,
        )
      ),
      offset(4) -> repairReassignment(
        Map(
          4L -> c4,
          5L -> c5,
          16L -> c6,
        )
      ),
      offset(5) -> onlinePartyReplication(
        Map(
          5L -> c5,
          1L -> c1,
          16L -> c6,
        )
      ),
    )
  }

  it should "store missing contract and replace internal contract ID" in {
    val c1 = contract
    val c2 = contract
    val c3 = contract
    val c4 = contract
    val c5 = contract
    val c6 = contract
    ParallelIndexerSubscription
      .reInsertContracts(
        ledgerApiContractStore = MockLedgerApiContractStore(
          expectedLookup = Set(
            c1.contractId,
            c2.contractId,
            c3.contractId,
            c4.contractId,
            c5.contractId,
            c6.contractId,
          ),
          lookupResult = Map(
            c1.contractId -> 1L,
            c2.contractId -> 2L,
            c3.contractId -> 3L,
            c4.contractId -> 4L,
            c5.contractId -> 5L,
          ),
          expectedStore = Set(c6.contractId),
          storeResult = Map(c6.contractId -> 10L),
        ),
        executionContext = parallelExecutionContext,
        logger = logger,
      )(traceContext)(
        List(
          offset(1) -> sequencedTransaction(
            Map(
              1L -> c1,
              2L -> c2,
              6L -> c6,
            )
          ),
          offset(2) -> repairTransaction(
            Map(
              2L -> c2,
              3L -> c3,
              6L -> c6,
            )
          ),
          offset(3) -> sequencedReassignment(
            Map(
              3L -> c3,
              4L -> c4,
              6L -> c6,
            )
          ),
          offset(4) -> repairReassignment(
            Map(
              4L -> c4,
              5L -> c5,
              6L -> c6,
            )
          ),
          offset(5) -> onlinePartyReplication(
            Map(
              5L -> c5,
              1L -> c1,
              6L -> c6,
            )
          ),
        )
      )
      .futureValue shouldBe List(
      offset(1) -> sequencedTransaction(
        Map(
          1L -> c1,
          2L -> c2,
          10L -> c6,
        )
      ),
      offset(2) -> repairTransaction(
        Map(
          2L -> c2,
          3L -> c3,
          10L -> c6,
        )
      ),
      offset(3) -> sequencedReassignment(
        Map(
          3L -> c3,
          4L -> c4,
          10L -> c6,
        )
      ),
      offset(4) -> repairReassignment(
        Map(
          4L -> c4,
          5L -> c5,
          10L -> c6,
        )
      ),
      offset(5) -> onlinePartyReplication(
        Map(
          5L -> c5,
          1L -> c1,
          10L -> c6,
        )
      ),
    )
  }

  it should "work properly for a combined case with multiple replace / store-replace" in {
    val c1 = contract
    val c2 = contract
    val c3 = contract
    val c4 = contract
    val c5 = contract
    val c6 = contract
    val c7 = contract
    val c8 = contract
    val c9 = contract
    val c10 = contract
    ParallelIndexerSubscription
      .reInsertContracts(
        ledgerApiContractStore = MockLedgerApiContractStore(
          expectedLookup = Set(
            c1.contractId,
            c2.contractId,
            c3.contractId,
            c4.contractId,
            c5.contractId,
            c6.contractId,
            c7.contractId,
            c8.contractId,
            c9.contractId,
            c10.contractId,
          ),
          lookupResult = Map(
            c1.contractId -> 1L,
            c2.contractId -> 2L,
            c3.contractId -> 3L,
            c4.contractId -> 4L,
            c5.contractId -> 5L,
            c7.contractId -> 17L,
            c8.contractId -> 18L,
          ),
          expectedStore = Set(
            c6.contractId,
            c9.contractId,
            c10.contractId,
          ),
          storeResult = Map(
            c6.contractId -> 11L,
            c9.contractId -> 19L,
            c10.contractId -> 20L,
          ),
        ),
        executionContext = parallelExecutionContext,
        logger = logger,
      )(traceContext)(
        List(
          offset(1) -> sequencedTransaction(
            Map(
              1L -> c1,
              2L -> c2,
              6L -> c6,
              7L -> c7,
              8L -> c8,
            )
          ),
          offset(2) -> repairTransaction(
            Map(
              2L -> c2,
              3L -> c3,
              6L -> c6,
              9L -> c9,
            )
          ),
          offset(3) -> sequencedReassignment(
            Map(
              3L -> c3,
              4L -> c4,
              6L -> c6,
            )
          ),
          offset(4) -> repairReassignment(
            Map(
              4L -> c4,
              5L -> c5,
              6L -> c6,
              7L -> c7,
              9L -> c9,
            )
          ),
          offset(5) -> onlinePartyReplication(
            Map(
              5L -> c5,
              1L -> c1,
              6L -> c6,
              8L -> c8,
              10L -> c10,
            )
          ),
        )
      )
      .futureValue shouldBe List(
      offset(1) -> sequencedTransaction(
        Map(
          1L -> c1,
          2L -> c2,
          11L -> c6,
          17L -> c7,
          18L -> c8,
        )
      ),
      offset(2) -> repairTransaction(
        Map(
          2L -> c2,
          3L -> c3,
          11L -> c6,
          19L -> c9,
        )
      ),
      offset(3) -> sequencedReassignment(
        Map(
          3L -> c3,
          4L -> c4,
          11L -> c6,
        )
      ),
      offset(4) -> repairReassignment(
        Map(
          4L -> c4,
          5L -> c5,
          11L -> c6,
          17L -> c7,
          19L -> c9,
        )
      ),
      offset(5) -> onlinePartyReplication(
        Map(
          5L -> c5,
          1L -> c1,
          11L -> c6,
          18L -> c8,
          20L -> c10,
        )
      ),
    )
  }

  def contract: ContractInstance = ExampleContractFactory.build()

  val someTransactionMeta: TransactionMeta = state.TransactionMeta(
    ledgerEffectiveTime = Time.Timestamp.assertFromLong(2),
    workflowId = None,
    preparationTime = Time.Timestamp.assertFromLong(3),
    submissionSeed = crypto.Hash.assertFromString(
      "01cf85cfeb36d628ca2e6f583fa2331be029b6b28e877e1008fb3f862306c086"
    ),
    timeBoundaries = LedgerTimeBoundaries.unconstrained,
    optUsedPackages = None,
    optNodeSeeds = None,
    optByKeyNodes = None,
  )

  def contractInfos(contracts: Map[Long, ContractInstance]): Map[ContractId, ContractInfo] =
    contracts.map { case (internalContractId, contract) =>
      contract.contractId -> ContractInfo(
        persistedContractInstance = PersistedContractInstance(
          internalContractId = internalContractId,
          inst = contract.inst,
        ),
        representativePackageId = SameAsContractPackageId,
      )
    }

  val transactionInfo: Update.TransactionAccepted.TransactionInfo = {
    val builder = new NodeIdTransactionBuilder with TestNodeBuilder
    val createNode = contract.inst.toCreateNode
    builder.add(createNode)
    val transaction = builder.buildCommitted()
    Update.TransactionAccepted.TransactionInfo(transaction)
  }

  def sequencedTransaction(contracts: Map[Long, ContractInstance])(implicit
      traceContext: TraceContext
  ): Update.TransactionAccepted =
    state.Update.SequencedTransactionAccepted(
      completionInfoO = None,
      transactionMeta = someTransactionMeta,
      transactionInfo = transactionInfo,
      updateId = updateId,
      synchronizerId = someSynchronizerId,
      recordTime = someRecordTime1,
      transactionHash = None,
      acsChangeFactory = TestAcsChangeFactory(),
      contractInfos = contractInfos(contracts),
      traceContext = implicitly,
    )

  def repairTransaction(contracts: Map[Long, ContractInstance])(implicit
      traceContext: TraceContext
  ): Update.RepairParticipantEventUpdate =
    RepairParticipantEventUpdate(
      updateId = updateId,
      workflowId = None,
      synchronizerId = someSynchronizerId,
      recordTime = someRecordTime1,
      events = contracts.zipWithIndex.map { case ((internalContractId, contract), index) =>
        ParticipantEvent.Added(
          nodeId = index,
          contractInstance = PersistedContractInstance(
            internalContractId = internalContractId,
            inst = contract.inst,
          ),
          representativePackageId = SameAsContractPackageId,
          reassignmentCounter = 0L,
        )
      }.toSeq,
      category = PersistentParticipantEventUpdateCategory.AcsImportTxStyle,
      traceContext = implicitly,
      repairCounter = RepairCounter.Genesis,
    )

  def reassignmentBatch(contracts: Map[Long, ContractInstance]): Reassignment.Batch =
    Reassignment.Batch(
      NonEmpty
        .from[Seq[Reassignment]](
          contracts.toSeq.sortBy(_._2.contractId.coid).map { case (internalContractId, contract) =>
            Reassignment.Assign(
              reassignmentCounter = 1500L,
              nodeId = 0,
              persistedContractInstance = PersistedContractInstance(
                internalContractId = internalContractId,
                inst = contract.inst,
              ),
              representativePackageId = contract.templateId.packageId,
            )
          }
        )
        .getOrElse(fail("should be non empty"))
    )

  def reassignmentInfo: ReassignmentInfo = ReassignmentInfo(
    sourceSynchronizer = ReassignmentTag.Source(someSynchronizerId),
    targetSynchronizer = ReassignmentTag.Target(someSynchronizerId2),
    submitter = None,
    reassignmentId = ReassignmentId.tryCreate("001000000000"),
    unassignmentRecordTime = CantonTimestamp.Epoch,
    isReassigningParticipant = true,
  )

  def sequencedReassignment(contracts: Map[Long, ContractInstance])(implicit
      traceContext: TraceContext
  ): Update.ReassignmentAccepted =
    Update.SequencedReassignmentAccepted(
      optCompletionInfo = None,
      workflowId = None,
      updateId = updateId,
      reassignmentInfo = reassignmentInfo,
      reassignment = reassignmentBatch(contracts),
      recordTime = someRecordTime1,
      synchronizerId = someSynchronizerId,
      acsChangeFactory = TestAcsChangeFactory(),
      traceContext = implicitly,
    )

  def repairReassignment(contracts: Map[Long, ContractInstance])(implicit
      traceContext: TraceContext
  ): Update.RepairParticipantEventUpdate =
    Update.RepairParticipantEventUpdate(
      workflowId = None,
      updateId = updateId,
      events = reassignmentBatch(contracts).reassignments.forgetNE.flatMap {
        case reassignment: Reassignment.Assign =>
          Some(
            ParticipantEvent.Added(
              nodeId = reassignment.nodeId,
              contractInstance = reassignment.persistedContractInstance,
              representativePackageId = SameAsContractPackageId,
              reassignmentCounter = reassignment.reassignmentCounter,
            )
          )
        case _ => None
      },
      recordTime = someRecordTime1,
      synchronizerId = reassignmentInfo.targetSynchronizer.value,
      category = PersistentParticipantEventUpdateCategory.AcsImport,
      repairCounter = RepairCounter.Genesis,
      traceContext = implicitly,
    )

  def onlinePartyReplication(contracts: Map[Long, ContractInstance])(implicit
      traceContext: TraceContext
  ): Update.OnlinePartyReplicationParticipantEventUpdate =
    Update.OnlinePartyReplicationParticipantEventUpdate(
      workflowId = None,
      updateId = updateId,
      recordTime = someRecordTime1,
      synchronizerId = someSynchronizerId,
      events = reassignmentBatch(contracts).reassignments.forgetNE.flatMap {
        case reassignment: Reassignment.Assign =>
          Some(
            ParticipantEvent.Added(
              nodeId = reassignment.nodeId,
              contractInstance = reassignment.persistedContractInstance,
              representativePackageId = SameAsContractPackageId,
              reassignmentCounter = reassignment.reassignmentCounter,
            )
          )
        case _ => None
      },
      category = PersistentParticipantEventUpdateCategory.OnlinePartyReplication,
      watermark = IndexingWatermark.fromTimestamp(someRecordTime1),
      acsChangeFactory = TestAcsChangeFactory(),
      traceContext = implicitly,
    )

  case class MockLedgerApiContractStore(
      expectedLookup: Set[LfContractId],
      lookupResult: Map[LfContractId, Long],
      expectedStore: Set[LfContractId],
      storeResult: Map[LfContractId, Long],
  ) extends LedgerApiContractStore {
    override def lookupPersisted(id: LfContractId)(implicit
        traceContext: TraceContext
    ): Future[Option[PersistedContractInstance]] =
      fail("should not be used")

    override def lookupBatchedNonReadThrough(internalContractIds: Iterable[Long])(implicit
        traceContext: TraceContext
    ): Future[Map[Long, PersistedContractInstance]] =
      fail("should not be used")

    override def lookupBatchedInternalIdsNonReadThrough(
        contractIds: Iterable[LfContractId]
    )(implicit traceContext: TraceContext): Future[Map[LfContractId, Long]] =
      Future {
        contractIds.toSet shouldBe expectedLookup
        lookupResult
      }

    override def lookupBatchedContractIdsNonReadThrough(internalContractIds: Iterable[Long])(
        implicit traceContext: TraceContext
    ): Future[Map[Long, LfContractId]] =
      fail("should not be used")

    override def storeContracts(
        contracts: Seq[ContractInstance]
    )(implicit traceContext: TraceContext): Future[Map[LfContractId, Long]] =
      Future {
        contracts.map(_.contractId).toSet shouldBe expectedStore
        storeResult
      }

    override def contractsPruned(internalContractIds: Iterable[Long]): Unit =
      fail("should not be used")
  }
}
