// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.store.backend

import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.platform.store.backend.EventStorageBackend.SequentialIdBatch.EventSeqIdRange
import com.digitalasset.canton.platform.store.backend.EventStorageBackend.{
  CommonEventProperties,
  CommonUpdateProperties,
  FatCreatedEventProperties,
  ParticipantEventProperties,
  RawArchivedEvent,
  RawExercisedEvent,
  RawFatCreatedEvent,
  RawRemoveEvent,
  RawThinAcsDeltaEvent,
  RawThinActiveContract,
  RawThinAddEvent,
  RawThinAssignEvent,
  RawThinCreatedEvent,
  RawThinLedgerEffectsEvent,
  RawUnassignEvent,
  ReassignmentProperties,
  SequentialIdBatch,
  SynchronizerOffset,
  ThinCreatedEventProperties,
  TransactionProperties,
}
import com.digitalasset.canton.platform.store.backend.ParameterStorageBackend.AchsAddActivationsParams
import com.digitalasset.canton.platform.store.backend.StorageBackendTestsEvents.PaginationFromToOps
import com.digitalasset.canton.platform.store.backend.common.UpdatePointwiseQueries.LookupKey
import com.digitalasset.canton.platform.store.backend.common.{
  EventPayloadSourceForUpdatesAcsDelta,
  EventPayloadSourceForUpdatesLedgerEffects,
}
import com.digitalasset.canton.platform.store.dao.PaginatingAsyncStream
import com.digitalasset.canton.platform.store.dao.PaginatingAsyncStream.{
  IdPage,
  IdPageBounds,
  PaginationFromTo,
  PaginationInput,
}
import com.digitalasset.canton.platform.store.dao.events.{
  ACSReader,
  DecomposedContractIdFilter,
  DecomposedTemplatePartyFilter,
  OffsetRange,
}
import com.digitalasset.canton.protocol.TestUpdateId
import com.digitalasset.canton.topology.SynchronizerId
import com.digitalasset.daml.lf.data.Ref.{
  ChoiceName,
  Identifier,
  NameTypeConRef,
  PackageName,
  Party,
}
import com.digitalasset.daml.lf.data.Time.Timestamp
import com.digitalasset.daml.lf.data.{Bytes, Ref}
import com.digitalasset.daml.lf.transaction.test.TestNodeBuilder
import com.digitalasset.daml.lf.transaction.{CreationTime, FatContractInstance}
import com.digitalasset.daml.lf.value.Value
import org.scalactic.Equality
import org.scalatest.Inside
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.sql.Connection
import java.time.Duration
import java.util.concurrent.atomic.AtomicReference
import scala.util.chaining.scalaUtilChainingOps

private[backend] trait StorageBackendTestsEvents
    extends Matchers
    with Inside
    with StorageBackendSpec {
  this: AnyFlatSpec =>

  private def testBidirectionalFetchPage(caseClue: String)(
      input: PaginationInput,
      query: Connection => PaginationInput => IdPage,
      ascendingExpected: IdPage,
      descendingExpected: IdPage,
  ): Unit = {
    require(!input.fromTo.descending)
    executeSql(query(_)(input)) shouldBe ascendingExpected
    executeSql(query(_)(input.copy(fromTo = input.fromTo.reverse))) shouldBe descendingExpected
  }.withClue(caseClue)

  private def testBidirectionalFetchPageFiltered(caseClue: String)(
      input: PaginationFromTo,
      query: Connection => PaginationFromTo => Vector[Long],
      ascendingExpected: Vector[Long],
      descendingExpected: Vector[Long],
  ): Unit = {
    require(!input.descending)
    executeSql(query(_)(input)) shouldBe ascendingExpected
    executeSql(query(_)(input.reverse)) shouldBe descendingExpected
  }.withClue(caseClue)

  private def testBidirectionalFetchBounds(caseClue: String)(
      input: PaginationInput,
      query: Connection => PaginationInput => Option[IdPageBounds],
      ascendingExpected: Option[IdPageBounds],
      descendingExpected: Option[IdPageBounds],
  ): Unit = {
    require(!input.fromTo.descending)
    executeSql(query(_)(input)) shouldBe ascendingExpected
    executeSql(query(_)(input.copy(fromTo = input.fromTo.reverse))) shouldBe descendingExpected
  }.withClue(caseClue)

  behavior of "StorageBackend (events)"

  import StorageBackendTestValues.*
  import ScalatestEqualityHelpers.*

  it should "find contracts by party" in {
    val partySignatory = Ref.Party.assertFromString("signatory")
    val partyObserver1 = Ref.Party.assertFromString("observer1")
    val partyObserver2 = Ref.Party.assertFromString("observer2")

    val dtos = Vector(
      dtosCreate(
        event_offset = 1,
        event_sequential_id = 1L,
        notPersistedContractId = hashCid("#1"),
      )(
        stakeholders = Set(partySignatory, partyObserver1)
      ),
      dtosAssign(
        event_offset = 2,
        event_sequential_id = 2L,
        notPersistedContractId = hashCid("#2"),
      )(
        stakeholders = Set(partySignatory, partyObserver2)
      ),
      dtosAdd(
        event_offset = 3,
        event_sequential_id = 3L,
        notPersistedContractId = hashCid("#3"),
      )(party_ids = Set(partySignatory, partyObserver1)),
    ).flatten

    executeSql(backend.parameter.initializeParameters(someIdentityParams))
    executeSql(ingest(dtos, _))
    executeSql(updateLedgerEnd(offset(3), 3L))
    testBidirectionalFetchPage("signatory")(
      input = PaginationInput(PaginationFromTo.ascending(EventSeqIdRange(1L, 10L)), 10),
      query = backend.event.updateStreamingQueries
        .activateIds(
          DecomposedTemplatePartyFilter(party = Some(partySignatory), templateId = None)
        )
        .fetchPage,
      ascendingExpected = IdPage(Vector(1L, 2L, 3L), lastPage = true),
      descendingExpected = IdPage(Vector(3L, 2L, 1L), lastPage = true),
    )
    testBidirectionalFetchPage("observer1")(
      input = PaginationInput(PaginationFromTo.ascending(EventSeqIdRange(1L, 10L)), 10),
      query = backend.event.updateStreamingQueries
        .activateIds(
          DecomposedTemplatePartyFilter(party = Some(partyObserver1), templateId = None)
        )
        .fetchPage,
      ascendingExpected = IdPage(Vector(1L, 3L), lastPage = true),
      descendingExpected = IdPage(Vector(3L, 1L), lastPage = true),
    )
    testBidirectionalFetchPage("observer2")(
      input = PaginationInput(PaginationFromTo.ascending(EventSeqIdRange(1L, 10L)), 10),
      query = backend.event.updateStreamingQueries
        .activateIds(
          DecomposedTemplatePartyFilter(party = Some(partyObserver2), templateId = None)
        )
        .fetchPage,
      ascendingExpected = IdPage(Vector(2L), lastPage = true),
      descendingExpected = IdPage(Vector(2L), lastPage = true),
    )
    testBidirectionalFetchPage("super reader")(
      input = PaginationInput(PaginationFromTo.ascending(EventSeqIdRange(1L, 10L)), 10),
      query = backend.event.updateStreamingQueries
        .activateIds(
          DecomposedTemplatePartyFilter(party = None, templateId = None)
        )
        .fetchPage,
      ascendingExpected = IdPage(Vector(1L, 2L, 3L), lastPage = true),
      descendingExpected = IdPage(Vector(3L, 2L, 1L), lastPage = true),
    )
  }

  it should "find contracts by party and by event_type" in {
    val partySignatory = Ref.Party.assertFromString("signatory")
    val partyObserver1 = Ref.Party.assertFromString("observer1")
    val partyObserver2 = Ref.Party.assertFromString("observer2")

    val dtos = Vector(
      dtosCreate(
        event_offset = 1,
        event_sequential_id = 1L,
        notPersistedContractId = hashCid("#1"),
      )(
        stakeholders = Set(partySignatory, partyObserver1)
      ),
      dtosAssign(
        event_offset = 5,
        event_sequential_id = 5L,
        notPersistedContractId = hashCid("#2"),
      )(
        stakeholders = Set(partySignatory, partyObserver2)
      ),
      dtosAdd(
        event_offset = 6,
        event_sequential_id = 6L,
        notPersistedContractId = hashCid("#6"),
      )(party_ids = Set(partySignatory, partyObserver1)),
    ).flatten

    executeSql(backend.parameter.initializeParameters(someIdentityParams))
    executeSql(ingest(dtos, _))
    executeSql(updateLedgerEnd(offset(7), 7L))
    testBidirectionalFetchPageFiltered("signatory Create")(
      input = PaginationFromTo.ascending(EventSeqIdRange(1L, 10L)),
      query = backend.event.updateStreamingQueries
        .activateIds(
          DecomposedTemplatePartyFilter(party = Some(partySignatory), templateId = None)
        )
        .filteredForEventTypes(Set(PersistentEventType.Create))
        .fetchPage,
      ascendingExpected = Vector(1L),
      descendingExpected = Vector(1L),
    )
    testBidirectionalFetchPageFiltered("signatory Assign")(
      input = PaginationFromTo.ascending(EventSeqIdRange(1L, 10L)),
      query = backend.event.updateStreamingQueries
        .activateIds(
          DecomposedTemplatePartyFilter(party = Some(partySignatory), templateId = None)
        )
        .filteredForEventTypes(Set(PersistentEventType.Assign))
        .fetchPage,
      ascendingExpected = Vector(5L),
      descendingExpected = Vector(5L),
    )
    testBidirectionalFetchPageFiltered("signatory Add")(
      input = PaginationFromTo.ascending(EventSeqIdRange(1L, 10L)),
      query = backend.event.updateStreamingQueries
        .activateIds(
          DecomposedTemplatePartyFilter(party = Some(partySignatory), templateId = None)
        )
        .filteredForEventTypes(Set(PersistentEventType.Add))
        .fetchPage,
      ascendingExpected = Vector(6L),
      descendingExpected = Vector(6L),
    )
    testBidirectionalFetchPageFiltered("signatory Create and Assign")(
      input = PaginationFromTo.ascending(EventSeqIdRange(1L, 10L)),
      query = backend.event.updateStreamingQueries
        .activateIds(
          DecomposedTemplatePartyFilter(party = Some(partySignatory), templateId = None)
        )
        .filteredForEventTypes(Set(PersistentEventType.Assign, PersistentEventType.Create))
        .fetchPage,
      ascendingExpected = Vector(1L, 5L),
      descendingExpected = Vector(5L, 1L),
    )
    testBidirectionalFetchPageFiltered("signatory WitnessedCreate")(
      input = PaginationFromTo.ascending(EventSeqIdRange(1L, 10L)),
      query = backend.event.updateStreamingQueries
        .activateIds(
          DecomposedTemplatePartyFilter(party = Some(partySignatory), templateId = None)
        )
        .filteredForEventTypes(Set(PersistentEventType.WitnessedCreate))
        .fetchPage,
      ascendingExpected = Vector.empty,
      descendingExpected = Vector.empty,
    )
    testBidirectionalFetchPage("foreign PaginationInput")(
      input = PaginationInput(PaginationFromTo.ascending(EventSeqIdRange(1L, 10L)), 100),
      query = backend.event.updateStreamingQueries
        .activateIds(
          DecomposedTemplatePartyFilter(party = Some(partySignatory), templateId = None)
        )
        .fetchPage,
      ascendingExpected = IdPage(Vector(1L, 5L, 6L), lastPage = true),
      descendingExpected = IdPage(Vector(6L, 5L, 1L), lastPage = true),
    )

    testBidirectionalFetchBounds("bounds assign and create")(
      input = PaginationInput(
        PaginationFromTo.ascending(EventSeqIdRange(startInclusive = 1L, endInclusive = 10L)),
        limit = 100,
      ),
      query = backend.event.updateStreamingQueries
        .activateIds(
          DecomposedTemplatePartyFilter(party = Some(partySignatory), templateId = None)
        )
        .filteredForEventTypes(Set(PersistentEventType.Assign, PersistentEventType.Create))
        .fetchPageBounds,
      ascendingExpected =
        Some(IdPageBounds(PaginationFromTo.ascending(EventSeqIdRange(1L, 10L)), lastPage = true)),
      descendingExpected =
        Some(IdPageBounds(PaginationFromTo.descending(EventSeqIdRange(1L, 10L)), lastPage = true)),
    )
    testBidirectionalFetchBounds("bounds only create")(
      input = PaginationInput(
        PaginationFromTo.ascending(EventSeqIdRange(startInclusive = 1L, endInclusive = 10L)),
        limit = 100,
      ),
      query = backend.event.updateStreamingQueries
        .activateIds(
          DecomposedTemplatePartyFilter(party = Some(partySignatory), templateId = None)
        )
        .filteredForEventTypes(Set(PersistentEventType.Create))
        .fetchPageBounds,
      ascendingExpected =
        Some(IdPageBounds(PaginationFromTo.ascending(EventSeqIdRange(1L, 10L)), lastPage = true)),
      descendingExpected =
        Some(IdPageBounds(PaginationFromTo.descending(EventSeqIdRange(1L, 10L)), lastPage = true)),
    )
    testBidirectionalFetchBounds(
      "bounds only create, bounds pushed forward to right before the next element"
    )(
      input = PaginationInput(
        PaginationFromTo.ascending(EventSeqIdRange(startInclusive = 1L, endInclusive = 10L)),
        limit = 1,
      ),
      query = backend.event.updateStreamingQueries
        .activateIds(
          DecomposedTemplatePartyFilter(party = Some(partySignatory), templateId = None)
        )
        .filteredForEventTypes(Set(PersistentEventType.Create))
        .fetchPageBounds,
      ascendingExpected =
        Some(IdPageBounds(PaginationFromTo.ascending(EventSeqIdRange(1L, 4L)), lastPage = false)),
      descendingExpected =
        Some(IdPageBounds(PaginationFromTo.descending(EventSeqIdRange(6L, 10L)), lastPage = false)),
    )
    testBidirectionalFetchBounds("bounds only create, last page detected with right on the limit")(
      input = PaginationInput(
        PaginationFromTo.ascending(EventSeqIdRange(startInclusive = 1L, endInclusive = 10L)),
        limit = 3,
      ),
      query = backend.event.updateStreamingQueries
        .activateIds(
          DecomposedTemplatePartyFilter(party = Some(partySignatory), templateId = None)
        )
        .filteredForEventTypes(Set(PersistentEventType.Create))
        .fetchPageBounds,
      ascendingExpected =
        Some(IdPageBounds(PaginationFromTo.ascending(EventSeqIdRange(1L, 10L)), lastPage = true)),
      descendingExpected =
        Some(IdPageBounds(PaginationFromTo.descending(EventSeqIdRange(1L, 10L)), lastPage = true)),
    )
  }

  it should "find contracts by party and template" in {
    val partySignatory = Ref.Party.assertFromString("signatory")
    val partyObserver1 = Ref.Party.assertFromString("observer1")
    val partyObserver2 = Ref.Party.assertFromString("observer2")

    val dtos = Vector(
      dtosCreate(
        event_offset = 1,
        event_sequential_id = 1L,
        notPersistedContractId = hashCid("#1"),
      )(
        stakeholders = Set(partySignatory, partyObserver1),
        template_id = someTemplateId,
      ),
      dtosAssign(
        event_offset = 2,
        event_sequential_id = 2L,
        notPersistedContractId = hashCid("#2"),
      )(
        stakeholders = Set(partySignatory, partyObserver2),
        template_id = someTemplateId,
      ),
    ).flatten

    executeSql(backend.parameter.initializeParameters(someIdentityParams))
    executeSql(ingest(dtos, _))
    executeSql(updateLedgerEnd(offset(2), 2L))
    testBidirectionalFetchPage("signatory with template")(
      input = PaginationInput(PaginationFromTo.ascending(EventSeqIdRange(1L, 10L)), 10),
      query = backend.event.updateStreamingQueries
        .activateIds(
          DecomposedTemplatePartyFilter(
            party = Some(partySignatory),
            templateId = Some(someTemplateId),
          )
        )
        .fetchPage,
      ascendingExpected = IdPage(Vector(1L, 2L), lastPage = true),
      descendingExpected = IdPage(Vector(2L, 1L), lastPage = true),
    )
    testBidirectionalFetchPage("observer1 with template")(
      input = PaginationInput(PaginationFromTo.ascending(EventSeqIdRange(1L, 10L)), 10),
      query = backend.event.updateStreamingQueries
        .activateIds(
          DecomposedTemplatePartyFilter(
            party = Some(partyObserver1),
            templateId = Some(someTemplateId),
          )
        )
        .fetchPage,
      ascendingExpected = IdPage(Vector(1L), lastPage = true),
      descendingExpected = IdPage(Vector(1L), lastPage = true),
    )
    testBidirectionalFetchPage("observer2 with template")(
      input = PaginationInput(PaginationFromTo.ascending(EventSeqIdRange(1L, 10L)), 10),
      query = backend.event.updateStreamingQueries
        .activateIds(
          DecomposedTemplatePartyFilter(
            party = Some(partyObserver2),
            templateId = Some(someTemplateId),
          )
        )
        .fetchPage,
      ascendingExpected = IdPage(Vector(2L), lastPage = true),
      descendingExpected = IdPage(Vector(2L), lastPage = true),
    )
    testBidirectionalFetchPage("super reader with template")(
      input = PaginationInput(PaginationFromTo.ascending(EventSeqIdRange(1L, 10L)), 10),
      query = backend.event.updateStreamingQueries
        .activateIds(
          DecomposedTemplatePartyFilter(party = None, templateId = Some(someTemplateId))
        )
        .fetchPage,
      ascendingExpected = IdPage(Vector(1L, 2L), lastPage = true),
      descendingExpected = IdPage(Vector(2L, 1L), lastPage = true),
    )
  }

  it should "not find contracts when the template doesn't match" in {
    val partySignatory = Ref.Party.assertFromString("signatory")
    val partyObserver1 = Ref.Party.assertFromString("observer1")
    val partyObserver2 = Ref.Party.assertFromString("observer2")
    val otherTemplate = NameTypeConRef.assertFromString("#pkg-name:Mod:Template2")

    val dtos = Vector(
      dtosCreate(
        event_offset = 1,
        event_sequential_id = 1L,
        notPersistedContractId = hashCid("#1"),
      )(
        stakeholders = Set(partySignatory, partyObserver1)
      ),
      dtosCreate(
        event_offset = 2,
        event_sequential_id = 2L,
        notPersistedContractId = hashCid("#2"),
      )(
        stakeholders = Set(partySignatory, partyObserver2)
      ),
    ).flatten

    executeSql(backend.parameter.initializeParameters(someIdentityParams))
    executeSql(ingest(dtos, _))
    executeSql(updateLedgerEnd(offset(2), 2L))
    testBidirectionalFetchPage("signatory other template")(
      input = PaginationInput(PaginationFromTo.ascending(EventSeqIdRange(1L, 10L)), 10),
      query = backend.event.updateStreamingQueries
        .activateIds(
          DecomposedTemplatePartyFilter(
            party = Some(partySignatory),
            templateId = Some(otherTemplate),
          )
        )
        .fetchPage,
      ascendingExpected = IdPage(Vector(), lastPage = true),
      descendingExpected = IdPage(Vector(), lastPage = true),
    )
    testBidirectionalFetchPage("observer1 other template")(
      input = PaginationInput(PaginationFromTo.ascending(EventSeqIdRange(1L, 10L)), 10),
      query = backend.event.updateStreamingQueries
        .activateIds(
          DecomposedTemplatePartyFilter(
            party = Some(partyObserver1),
            templateId = Some(otherTemplate),
          )
        )
        .fetchPage,
      ascendingExpected = IdPage(Vector(), lastPage = true),
      descendingExpected = IdPage(Vector(), lastPage = true),
    )
    testBidirectionalFetchPage("observer2 other template")(
      input = PaginationInput(PaginationFromTo.ascending(EventSeqIdRange(1L, 10L)), 10),
      query = backend.event.updateStreamingQueries
        .activateIds(
          DecomposedTemplatePartyFilter(
            party = Some(partyObserver2),
            templateId = Some(otherTemplate),
          )
        )
        .fetchPage,
      ascendingExpected = IdPage(Vector(), lastPage = true),
      descendingExpected = IdPage(Vector(), lastPage = true),
    )
    testBidirectionalFetchPage("super reader other template")(
      input = PaginationInput(PaginationFromTo.ascending(EventSeqIdRange(1L, 10L)), 10),
      query = backend.event.updateStreamingQueries
        .activateIds(
          DecomposedTemplatePartyFilter(party = None, templateId = Some(otherTemplate))
        )
        .fetchPage,
      ascendingExpected = IdPage(Vector(), lastPage = true),
      descendingExpected = IdPage(Vector(), lastPage = true),
    )
  }

  it should "not find contracts when unknown names are used" in {
    val partySignatory = Ref.Party.assertFromString("signatory")
    val partyObserver = Ref.Party.assertFromString("observer")
    val partyUnknown = Ref.Party.assertFromString("unknown")
    val unknownTemplate = NameTypeConRef.assertFromString("#unknown:unknown:unknown")

    val dtos = Vector(
      dtosCreate(
        event_offset = 1,
        event_sequential_id = 1L,
        notPersistedContractId = hashCid("#1"),
      )(
        stakeholders = Set(partySignatory, partyObserver)
      )
    ).flatten

    executeSql(backend.parameter.initializeParameters(someIdentityParams))
    executeSql(ingest(dtos, _))
    executeSql(updateLedgerEnd(offset(1), 1L))
    testBidirectionalFetchPage("unknown party")(
      input = PaginationInput(PaginationFromTo.ascending(EventSeqIdRange(1L, 10L)), 10),
      query = backend.event.updateStreamingQueries
        .activateIds(
          DecomposedTemplatePartyFilter(party = Some(partyUnknown), templateId = None)
        )
        .fetchPage,
      ascendingExpected = IdPage(Vector(), lastPage = true),
      descendingExpected = IdPage(Vector(), lastPage = true),
    )
    testBidirectionalFetchPage("unknown template")(
      input = PaginationInput(PaginationFromTo.ascending(EventSeqIdRange(1L, 10L)), 10),
      query = backend.event.updateStreamingQueries
        .activateIds(
          DecomposedTemplatePartyFilter(
            party = Some(partySignatory),
            templateId = Some(unknownTemplate),
          )
        )
        .fetchPage,
      ascendingExpected = IdPage(Vector(), lastPage = true),
      descendingExpected = IdPage(Vector(), lastPage = true),
    )
    testBidirectionalFetchPage("unknown party and template")(
      input = PaginationInput(PaginationFromTo.ascending(EventSeqIdRange(1L, 10L)), 10),
      query = backend.event.updateStreamingQueries
        .activateIds(
          DecomposedTemplatePartyFilter(
            party = Some(partyUnknown),
            templateId = Some(unknownTemplate),
          )
        )
        .fetchPage,
      ascendingExpected = IdPage(Vector(), lastPage = true),
      descendingExpected = IdPage(Vector(), lastPage = true),
    )
    testBidirectionalFetchPage("unknown template super reader")(
      input = PaginationInput(PaginationFromTo.ascending(EventSeqIdRange(1L, 10L)), 10),
      query = backend.event.updateStreamingQueries
        .activateIds(
          DecomposedTemplatePartyFilter(party = None, templateId = Some(unknownTemplate))
        )
        .fetchPage,
      ascendingExpected = IdPage(Vector(), lastPage = true),
      descendingExpected = IdPage(Vector(), lastPage = true),
    )
  }

  it should "respect bounds and limits" in {
    val partySignatory = Ref.Party.assertFromString("signatory")
    val partyObserver1 = Ref.Party.assertFromString("observer1")
    val partyObserver2 = Ref.Party.assertFromString("observer2")

    val dtos = Vector(
      dtosCreate(
        event_offset = 1,
        event_sequential_id = 1L,
        notPersistedContractId = hashCid("#1"),
      )(
        stakeholders = Set(partySignatory, partyObserver1)
      ),
      dtosCreate(
        event_offset = 2,
        event_sequential_id = 2L,
        notPersistedContractId = hashCid("#2"),
      )(
        stakeholders = Set(partySignatory, partyObserver2)
      ),
    ).flatten

    executeSql(backend.parameter.initializeParameters(someIdentityParams))
    executeSql(ingest(dtos, _))
    executeSql(updateLedgerEnd(offset(2), 2L))
    testBidirectionalFetchPage("range [1,1] limit 2")(
      input = PaginationInput(PaginationFromTo.ascending(EventSeqIdRange(1L, 1L)), 2),
      query = backend.event.updateStreamingQueries
        .activateIds(
          DecomposedTemplatePartyFilter(party = Some(partySignatory), templateId = None)
        )
        .fetchPage,
      ascendingExpected = IdPage(Vector(1L), lastPage = true),
      descendingExpected = IdPage(Vector(1L), lastPage = true),
    )
    testBidirectionalFetchPage("range [2,2] limit 2")(
      input = PaginationInput(PaginationFromTo.ascending(EventSeqIdRange(2L, 2L)), 2),
      query = backend.event.updateStreamingQueries
        .activateIds(
          DecomposedTemplatePartyFilter(party = Some(partySignatory), templateId = None)
        )
        .fetchPage,
      ascendingExpected = IdPage(Vector(2L), lastPage = true),
      descendingExpected = IdPage(Vector(2L), lastPage = true),
    )
    testBidirectionalFetchPage("range [1,2] limit 1")(
      input = PaginationInput(PaginationFromTo.ascending(EventSeqIdRange(1L, 2L)), 1),
      query = backend.event.updateStreamingQueries
        .activateIds(
          DecomposedTemplatePartyFilter(party = Some(partySignatory), templateId = None)
        )
        .fetchPage,
      ascendingExpected = IdPage(Vector(1L), lastPage = false),
      descendingExpected = IdPage(Vector(2L), lastPage = false),
    )
    testBidirectionalFetchPage("range [1,2] limit 2")(
      input = PaginationInput(PaginationFromTo.ascending(EventSeqIdRange(1L, 2L)), 2),
      query = backend.event.updateStreamingQueries
        .activateIds(
          DecomposedTemplatePartyFilter(party = Some(partySignatory), templateId = None)
        )
        .fetchPage,
      ascendingExpected = IdPage(Vector(1L, 2L), lastPage = true),
      descendingExpected = IdPage(Vector(2L, 1L), lastPage = true),
    )
  }

  /** Ingests the events of three contracts:
    *   - contract 101: created at 1, unassigned at 3, assigned at 5, non-consuming exercised at 6,
    *     archived at 8
    *   - contract 102: assigned at 2, unassigned at 7
    *   - contract 103: created at 4, never deactivated
    */
  private def ingestEventsForContractIdFilter(): Unit = {
    val party = Ref.Party.assertFromString("party")
    val dtos = Vector(
      dtosCreate(
        event_offset = 1,
        event_sequential_id = 1L,
        notPersistedContractId = hashCid("#101"),
        internal_contract_id = 101L,
      )(stakeholders = Set(party)),
      dtosAssign(
        event_offset = 2,
        event_sequential_id = 2L,
        notPersistedContractId = hashCid("#102"),
        internal_contract_id = 102L,
      )(stakeholders = Set(party)),
      dtosUnassign(
        event_offset = 3,
        event_sequential_id = 3L,
        deactivated_event_sequential_id = Some(1L),
        contract_id = hashCid("#101"),
        internal_contract_id = Some(101L),
        stakeholders = Set(party),
      ),
      dtosCreate(
        event_offset = 4,
        event_sequential_id = 4L,
        notPersistedContractId = hashCid("#103"),
        internal_contract_id = 103L,
      )(stakeholders = Set(party)),
      dtosAssign(
        event_offset = 5,
        event_sequential_id = 5L,
        notPersistedContractId = hashCid("#101"),
        internal_contract_id = 101L,
      )(stakeholders = Set(party)),
      dtosWitnessedExercised(
        event_offset = 6,
        event_sequential_id = 6L,
        consuming = false,
        contract_id = hashCid("#101"),
        internal_contract_id = Some(101L),
      ),
      dtosUnassign(
        event_offset = 7,
        event_sequential_id = 7L,
        deactivated_event_sequential_id = Some(2L),
        contract_id = hashCid("#102"),
        internal_contract_id = Some(102L),
        stakeholders = Set(party),
      ),
      dtosConsumingExercise(
        event_offset = 8,
        event_sequential_id = 8L,
        deactivated_event_sequential_id = Some(5L),
        contract_id = hashCid("#101"),
        internal_contract_id = Some(101L),
        stakeholders = Set(party),
      ),
    ).flatten

    executeSql(backend.parameter.initializeParameters(someIdentityParams))
    executeSql(ingest(dtos, _))
    executeSql(updateLedgerEnd(offset(8), 8L))
  }

  private val fullRange = PaginationFromTo.ascending(EventSeqIdRange(1L, 10L))

  it should "find activations by contract id" in {
    ingestEventsForContractIdFilter()

    def activateIds(internalContractId: Long) =
      backend.event.updateStreamingQueries.activateIds(
        DecomposedContractIdFilter(internalContractId)
      )

    testBidirectionalFetchPage("contract 101")(
      input = PaginationInput(fullRange, 10),
      query = activateIds(101L).fetchPage,
      ascendingExpected = IdPage(Vector(1L, 5L), lastPage = true),
      descendingExpected = IdPage(Vector(5L, 1L), lastPage = true),
    )
    testBidirectionalFetchPage("contract 102")(
      input = PaginationInput(fullRange, 10),
      query = activateIds(102L).fetchPage,
      ascendingExpected = IdPage(Vector(2L), lastPage = true),
      descendingExpected = IdPage(Vector(2L), lastPage = true),
    )
    testBidirectionalFetchPage("contract 103")(
      input = PaginationInput(fullRange, 10),
      query = activateIds(103L).fetchPage,
      ascendingExpected = IdPage(Vector(4L), lastPage = true),
      descendingExpected = IdPage(Vector(4L), lastPage = true),
    )
    testBidirectionalFetchPage("unknown contract")(
      input = PaginationInput(fullRange, 10),
      query = activateIds(999L).fetchPage,
      ascendingExpected = IdPage(Vector.empty, lastPage = true),
      descendingExpected = IdPage(Vector.empty, lastPage = true),
    )
  }

  it should "find deactivations by contract id" in {
    ingestEventsForContractIdFilter()

    def deactivateIds(internalContractId: Long) =
      backend.event.updateStreamingQueries.deactivateIds(
        DecomposedContractIdFilter(internalContractId)
      )

    testBidirectionalFetchPage("contract 101")(
      input = PaginationInput(fullRange, 10),
      query = deactivateIds(101L).fetchPage,
      ascendingExpected = IdPage(Vector(3L, 8L), lastPage = true),
      descendingExpected = IdPage(Vector(8L, 3L), lastPage = true),
    )
    testBidirectionalFetchPage("contract 102")(
      input = PaginationInput(fullRange, 10),
      query = deactivateIds(102L).fetchPage,
      ascendingExpected = IdPage(Vector(7L), lastPage = true),
      descendingExpected = IdPage(Vector(7L), lastPage = true),
    )
    testBidirectionalFetchPage("contract 103")(
      input = PaginationInput(fullRange, 10),
      query = deactivateIds(103L).fetchPage,
      ascendingExpected = IdPage(Vector.empty, lastPage = true),
      descendingExpected = IdPage(Vector.empty, lastPage = true),
    )
    testBidirectionalFetchPage("unknown contract")(
      input = PaginationInput(fullRange, 10),
      query = deactivateIds(999L).fetchPage,
      ascendingExpected = IdPage(Vector.empty, lastPage = true),
      descendingExpected = IdPage(Vector.empty, lastPage = true),
    )
  }

  it should "find events by contract id and by event_type" in {
    ingestEventsForContractIdFilter()

    def activateIds(internalContractId: Long) =
      backend.event.updateStreamingQueries.activateIds(
        DecomposedContractIdFilter(internalContractId)
      )
    def deactivateIds(internalContractId: Long) =
      backend.event.updateStreamingQueries.deactivateIds(
        DecomposedContractIdFilter(internalContractId)
      )

    testBidirectionalFetchPageFiltered("contract 101 Create")(
      input = fullRange,
      query = activateIds(101L).filteredForEventTypes(Set(PersistentEventType.Create)).fetchPage,
      ascendingExpected = Vector(1L),
      descendingExpected = Vector(1L),
    )
    testBidirectionalFetchPageFiltered("contract 101 Assign")(
      input = fullRange,
      query = activateIds(101L).filteredForEventTypes(Set(PersistentEventType.Assign)).fetchPage,
      ascendingExpected = Vector(5L),
      descendingExpected = Vector(5L),
    )
    testBidirectionalFetchPageFiltered("contract 101 Create and Assign")(
      input = fullRange,
      query = activateIds(101L)
        .filteredForEventTypes(Set(PersistentEventType.Create, PersistentEventType.Assign))
        .fetchPage,
      ascendingExpected = Vector(1L, 5L),
      descendingExpected = Vector(5L, 1L),
    )
    testBidirectionalFetchPageFiltered("contract 101 Add")(
      input = fullRange,
      query = activateIds(101L).filteredForEventTypes(Set(PersistentEventType.Add)).fetchPage,
      ascendingExpected = Vector.empty,
      descendingExpected = Vector.empty,
    )
    testBidirectionalFetchPageFiltered("contract 102 Create and Assign")(
      input = fullRange,
      query = activateIds(102L)
        .filteredForEventTypes(Set(PersistentEventType.Create, PersistentEventType.Assign))
        .fetchPage,
      ascendingExpected = Vector(2L),
      descendingExpected = Vector(2L),
    )
    testBidirectionalFetchPageFiltered("contract 101 ConsumingExercise")(
      input = fullRange,
      query = deactivateIds(101L)
        .filteredForEventTypes(Set(PersistentEventType.ConsumingExercise))
        .fetchPage,
      ascendingExpected = Vector(8L),
      descendingExpected = Vector(8L),
    )
    testBidirectionalFetchPageFiltered("contract 101 Unassign")(
      input = fullRange,
      query =
        deactivateIds(101L).filteredForEventTypes(Set(PersistentEventType.Unassign)).fetchPage,
      ascendingExpected = Vector(3L),
      descendingExpected = Vector(3L),
    )
    testBidirectionalFetchPageFiltered("contract 102 Unassign")(
      input = fullRange,
      query =
        deactivateIds(102L).filteredForEventTypes(Set(PersistentEventType.Unassign)).fetchPage,
      ascendingExpected = Vector(7L),
      descendingExpected = Vector(7L),
    )
    testBidirectionalFetchPageFiltered("contract 102 ConsumingExercise")(
      input = fullRange,
      query = deactivateIds(102L)
        .filteredForEventTypes(Set(PersistentEventType.ConsumingExercise))
        .fetchPage,
      ascendingExpected = Vector.empty,
      descendingExpected = Vector.empty,
    )

    testBidirectionalFetchBounds("bounds contract 101 Create and Assign")(
      input = PaginationInput(fullRange, limit = 100),
      query = activateIds(101L)
        .filteredForEventTypes(Set(PersistentEventType.Create, PersistentEventType.Assign))
        .fetchPageBounds,
      ascendingExpected = Some(IdPageBounds(fullRange, lastPage = true)),
      descendingExpected = Some(IdPageBounds(fullRange.reverse, lastPage = true)),
    )
    testBidirectionalFetchBounds(
      "bounds contract 101 Create, bounds pushed forward to right before the next element"
    )(
      input = PaginationInput(fullRange, limit = 1),
      query =
        activateIds(101L).filteredForEventTypes(Set(PersistentEventType.Create)).fetchPageBounds,
      ascendingExpected =
        Some(IdPageBounds(PaginationFromTo.ascending(EventSeqIdRange(1L, 4L)), lastPage = false)),
      descendingExpected =
        Some(IdPageBounds(PaginationFromTo.descending(EventSeqIdRange(2L, 10L)), lastPage = false)),
    )
    testBidirectionalFetchBounds(
      "bounds contract 101 deactivations, bounds pushed forward to right before the next element"
    )(
      input = PaginationInput(fullRange, limit = 1),
      query = deactivateIds(101L)
        .filteredForEventTypes(Set(PersistentEventType.ConsumingExercise))
        .fetchPageBounds,
      ascendingExpected =
        Some(IdPageBounds(PaginationFromTo.ascending(EventSeqIdRange(1L, 7L)), lastPage = false)),
      descendingExpected =
        Some(IdPageBounds(PaginationFromTo.descending(EventSeqIdRange(4L, 10L)), lastPage = false)),
    )
    testBidirectionalFetchBounds("bounds unknown contract")(
      input = PaginationInput(fullRange, limit = 100),
      query =
        activateIds(999L).filteredForEventTypes(Set(PersistentEventType.Create)).fetchPageBounds,
      ascendingExpected = None,
      descendingExpected = None,
    )
  }

  it should "respect bounds and limits when filtering by contract id" in {
    ingestEventsForContractIdFilter()

    val activateIds101 =
      backend.event.updateStreamingQueries.activateIds(DecomposedContractIdFilter(101L))
    val deactivateIds101 =
      backend.event.updateStreamingQueries.deactivateIds(DecomposedContractIdFilter(101L))

    testBidirectionalFetchPage("activations range [1,1] limit 2")(
      input = PaginationInput(PaginationFromTo.ascending(EventSeqIdRange(1L, 1L)), 2),
      query = activateIds101.fetchPage,
      ascendingExpected = IdPage(Vector(1L), lastPage = true),
      descendingExpected = IdPage(Vector(1L), lastPage = true),
    )
    testBidirectionalFetchPage("activations range [2,4] limit 2")(
      input = PaginationInput(PaginationFromTo.ascending(EventSeqIdRange(2L, 4L)), 2),
      query = activateIds101.fetchPage,
      ascendingExpected = IdPage(Vector.empty, lastPage = true),
      descendingExpected = IdPage(Vector.empty, lastPage = true),
    )
    testBidirectionalFetchPage("activations range [1,10] limit 1")(
      input = PaginationInput(fullRange, 1),
      query = activateIds101.fetchPage,
      ascendingExpected = IdPage(Vector(1L), lastPage = false),
      descendingExpected = IdPage(Vector(5L), lastPage = false),
    )
    testBidirectionalFetchPage("activations range [1,10] limit 2")(
      input = PaginationInput(fullRange, 2),
      query = activateIds101.fetchPage,
      ascendingExpected = IdPage(Vector(1L, 5L), lastPage = true),
      descendingExpected = IdPage(Vector(5L, 1L), lastPage = true),
    )
    testBidirectionalFetchPage("deactivations range [4,8] limit 2")(
      input = PaginationInput(PaginationFromTo.ascending(EventSeqIdRange(4L, 8L)), 2),
      query = deactivateIds101.fetchPage,
      ascendingExpected = IdPage(Vector(8L), lastPage = true),
      descendingExpected = IdPage(Vector(8L), lastPage = true),
    )
    testBidirectionalFetchPage("deactivations range [1,10] limit 1")(
      input = PaginationInput(fullRange, 1),
      query = deactivateIds101.fetchPage,
      ascendingExpected = IdPage(Vector(3L), lastPage = false),
      descendingExpected = IdPage(Vector(8L), lastPage = false),
    )
  }

  it should "populate correct maxEventSequentialId based on transaction_meta entries" in {
    val dtos = Vector(
      dtoTransactionMeta(offset(10), 1000, 1099),
      dtoTransactionMeta(offset(15), 1100, 1100),
      dtoTransactionMeta(offset(20), 1101, 1110),
      dtoTransactionMeta(offset(21), 1111, 1115),
      dtoTransactionMeta(offset(1000), 1119, 1120),
    )

    executeSql(backend.parameter.initializeParameters(someIdentityParams))
    executeSql(ingest(dtos, _))
    executeSql(updateLedgerEnd(offset(25), 1115))
    val maxEventSequentialId: Long => Long =
      longOffset =>
        executeSql(
          backend.event.maxEventSequentialId(Some(offset(longOffset)))
        )

    executeSql(backend.event.maxEventSequentialId(None)) shouldBe 999
    maxEventSequentialId(1) shouldBe 999
    maxEventSequentialId(2) shouldBe 999
    maxEventSequentialId(9) shouldBe 999
    maxEventSequentialId(10) shouldBe 1099
    maxEventSequentialId(11) shouldBe 1099
    maxEventSequentialId(14) shouldBe 1099
    maxEventSequentialId(15) shouldBe 1100
    maxEventSequentialId(16) shouldBe 1100
    maxEventSequentialId(19) shouldBe 1100
    maxEventSequentialId(20) shouldBe 1110
    maxEventSequentialId(21) shouldBe 1115
    maxEventSequentialId(22) shouldBe 1115
    maxEventSequentialId(24) shouldBe 1115
    maxEventSequentialId(25) shouldBe 1115
    maxEventSequentialId(26) shouldBe 1115

    executeSql(updateLedgerEnd(offset(20), 1110))
    maxEventSequentialId(20) shouldBe 1110
    maxEventSequentialId(21) shouldBe 1110
  }

  it should "populate correct eventSequentialIdRange based on transaction_meta entries" in {
    val dtos = Vector(
      dtoTransactionMeta(offset(10), 1000, 1099),
      dtoTransactionMeta(offset(15), 1100, 1100),
      dtoTransactionMeta(offset(20), 1101, 1110),
      dtoTransactionMeta(offset(21), 1111, 1115),
      dtoTransactionMeta(offset(22), 1116, 1118),
      // eventless update (e.g. fetch-only transaction): stored as first = last + 1
      dtoTransactionMeta(offset(23), 1119, 1118),
      dtoTransactionMeta(offset(24), 1119, 1120),
      dtoTransactionMeta(offset(1000), 1121, 1122),
    )

    executeSql(backend.parameter.initializeParameters(someIdentityParams))
    executeSql(ingest(dtos, _))
    executeSql(updateLedgerEnd(offset(25), 1115))
    val eventSequentialIdRange: (Long, Long) => Option[EventSeqIdRange] =
      (startOffset, endOffset) =>
        executeSql(
          backend.event.eventSequentialIdRange(
            OffsetRange(offset(startOffset), offset(endOffset))
          )
        )

    // range before any meta entry, hence no events
    eventSequentialIdRange(1, 9) shouldBe None
    // range fully covering a single meta entry
    eventSequentialIdRange(10, 10) shouldBe Some(EventSeqIdRange(1000, 1099))
    // range spanning several meta entries
    eventSequentialIdRange(10, 20) shouldBe Some(EventSeqIdRange(1000, 1110))
    // range partially overlapping meta entries still uses their full seq id spans
    eventSequentialIdRange(11, 19) shouldBe Some(EventSeqIdRange(1100, 1100))
    eventSequentialIdRange(16, 20) shouldBe Some(EventSeqIdRange(1101, 1110))
    // range falling between two meta entries, hence no events
    eventSequentialIdRange(16, 19) shouldBe None
    // range spanning meta entries up to the last one before the ledger end
    eventSequentialIdRange(22, 999) shouldBe Some(EventSeqIdRange(1116, 1120))
    // range covering only an eventless update (first = last + 1), hence no events
    eventSequentialIdRange(23, 23) shouldBe None
    // range with no meta entry at all, hence no events
    eventSequentialIdRange(25, 25) shouldBe None
    // range mixing an event-bearing entry with an eventless one skips the eventless one
    eventSequentialIdRange(22, 23) shouldBe Some(EventSeqIdRange(1116, 1118))
    // range starting with an eventless update uses the first id of the following event-bearing one
    eventSequentialIdRange(23, 24) shouldBe Some(EventSeqIdRange(1119, 1120))
    // range extending beyond the ledger end is capped to the ledger end
    eventSequentialIdRange(10, 1000) shouldBe Some(EventSeqIdRange(1000, 1120))
    // range entirely beyond the ledger end, hence no events
    eventSequentialIdRange(26, 1000) shouldBe None

    // lowering the ledger end excludes the previously visible meta entry
    executeSql(updateLedgerEnd(offset(20), 1110))
    eventSequentialIdRange(10, 25) shouldBe Some(EventSeqIdRange(1000, 1110))
    // range starting exactly at the ledger end still includes the meta entry at the ledger end
    eventSequentialIdRange(20, 25) shouldBe Some(EventSeqIdRange(1101, 1110))
    // range starting right after the ledger end, hence no events
    eventSequentialIdRange(21, 25) shouldBe None
  }

  it should "fetch the event sequential id range of an update from its meta entry" in {
    val dtos = Vector(
      dtoTransactionMeta(offset(10), 1000, 1099),
      // eventless update (e.g. fetch-only transaction): stored as first = last + 1
      dtoTransactionMeta(offset(11), 1100, 1099),
      // update with a single event: stored as first = last
      dtoTransactionMeta(offset(12), 1100, 1100),
      dtoTransactionMeta(offset(13), 1101, 1110),
      dtoTransactionMeta(offset(14), 1111, 1120),
    )

    executeSql(backend.parameter.initializeParameters(someIdentityParams))
    executeSql(ingest(dtos, _))
    executeSql(updateLedgerEnd(offset(13), 1110))
    val fetchIdsFromUpdateMeta: Long => Option[EventSeqIdRange] =
      o =>
        executeSql(
          backend.event.updatePointwiseQueries.fetchIdsFromUpdateMeta(
            LookupKey.ByOffset(offset(o))
          )
        )

    // update with events
    fetchIdsFromUpdateMeta(10) shouldBe Some(EventSeqIdRange(1000, 1099))
    // update without events, hence no range
    fetchIdsFromUpdateMeta(11) shouldBe None
    // update with a single event
    fetchIdsFromUpdateMeta(12) shouldBe Some(EventSeqIdRange(1100, 1100))
    // update exactly at the ledger end
    fetchIdsFromUpdateMeta(13) shouldBe Some(EventSeqIdRange(1101, 1110))
    // update beyond the ledger end
    fetchIdsFromUpdateMeta(14) shouldBe None
    // no update at all
    fetchIdsFromUpdateMeta(9) shouldBe None
  }

  it should "work properly for SynchronizerOffset queries" in {
    val startRecordTimeSynchronizer = Timestamp.now()
    val startRecordTimeSynchronizer2 = Timestamp.now().addMicros(10000)
    val startPublicationTime = Timestamp.now().addMicros(100000)
    val dbDtos = Vector(
      dtoCompletion(
        offset = offset(1),
        synchronizerId = someSynchronizerId,
        recordTime = startRecordTimeSynchronizer.addMicros(500),
        publicationTime = startPublicationTime.addMicros(500),
      ),
      dtoTransactionMeta(
        offset = offset(3),
        synchronizerId = someSynchronizerId2,
        recordTime = startRecordTimeSynchronizer2.addMicros(500),
        publicationTime = startPublicationTime.addMicros(500),
        event_sequential_id_first = 1,
        event_sequential_id_last = 1,
      ),
      dtoTransactionMeta(
        offset = offset(5),
        synchronizerId = someSynchronizerId,
        recordTime = startRecordTimeSynchronizer.addMicros(1000),
        publicationTime = startPublicationTime.addMicros(1000),
        event_sequential_id_first = 1,
        event_sequential_id_last = 1,
      ),
      dtoCompletion(
        offset = offset(7),
        synchronizerId = someSynchronizerId2,
        recordTime = startRecordTimeSynchronizer2.addMicros(1000),
        publicationTime = startPublicationTime.addMicros(1000),
      ),
      dtoCompletion(
        offset = offset(9),
        synchronizerId = someSynchronizerId,
        recordTime = startRecordTimeSynchronizer.addMicros(2000),
        publicationTime = startPublicationTime.addMicros(1000),
      ),
      dtoTransactionMeta(
        offset = offset(11),
        synchronizerId = someSynchronizerId2,
        recordTime = startRecordTimeSynchronizer2.addMicros(2000),
        publicationTime = startPublicationTime.addMicros(1000),
        event_sequential_id_first = 1,
        event_sequential_id_last = 1,
      ),
      dtoCompletion(
        offset = offset(13),
        synchronizerId = someSynchronizerId,
        recordTime = startRecordTimeSynchronizer.addMicros(3000),
        publicationTime = startPublicationTime.addMicros(2000),
      ),
      dtoTransactionMeta(
        offset = offset(15),
        synchronizerId = someSynchronizerId2,
        recordTime = startRecordTimeSynchronizer2.addMicros(3000),
        publicationTime = startPublicationTime.addMicros(2000),
        event_sequential_id_first = 1,
        event_sequential_id_last = 1,
      ),
    )

    executeSql(backend.parameter.initializeParameters(someIdentityParams))
    executeSql(ingest(dbDtos, _))
    executeSql(
      updateLedgerEnd(offset(12), 2L, CantonTimestamp(startPublicationTime.addMicros(1000)))
    )

    Vector(
      someSynchronizerId -> startRecordTimeSynchronizer -> Some(
        SynchronizerOffset(
          offset = offset(1),
          synchronizerId = someSynchronizerId,
          recordTime = startRecordTimeSynchronizer.addMicros(500),
          publicationTime = startPublicationTime.addMicros(500),
        )
      ),
      someSynchronizerId -> startRecordTimeSynchronizer.addMicros(500) -> Some(
        SynchronizerOffset(
          offset = offset(1),
          synchronizerId = someSynchronizerId,
          recordTime = startRecordTimeSynchronizer.addMicros(500),
          publicationTime = startPublicationTime.addMicros(500),
        )
      ),
      someSynchronizerId -> startRecordTimeSynchronizer.addMicros(501) -> Some(
        SynchronizerOffset(
          offset = offset(5),
          synchronizerId = someSynchronizerId,
          recordTime = startRecordTimeSynchronizer.addMicros(1000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
      someSynchronizerId -> startRecordTimeSynchronizer.addMicros(1000) -> Some(
        SynchronizerOffset(
          offset = offset(5),
          synchronizerId = someSynchronizerId,
          recordTime = startRecordTimeSynchronizer.addMicros(1000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
      someSynchronizerId -> startRecordTimeSynchronizer.addMicros(1500) -> Some(
        SynchronizerOffset(
          offset = offset(9),
          synchronizerId = someSynchronizerId,
          recordTime = startRecordTimeSynchronizer.addMicros(2000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
      someSynchronizerId -> startRecordTimeSynchronizer.addMicros(2000) -> Some(
        SynchronizerOffset(
          offset = offset(9),
          synchronizerId = someSynchronizerId,
          recordTime = startRecordTimeSynchronizer.addMicros(2000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
      someSynchronizerId -> startRecordTimeSynchronizer.addMicros(2001) -> None,
      someSynchronizerId2 -> startRecordTimeSynchronizer2 -> Some(
        SynchronizerOffset(
          offset = offset(3),
          synchronizerId = someSynchronizerId2,
          recordTime = startRecordTimeSynchronizer2.addMicros(500),
          publicationTime = startPublicationTime.addMicros(500),
        )
      ),
      someSynchronizerId2 -> startRecordTimeSynchronizer2.addMicros(500) -> Some(
        SynchronizerOffset(
          offset = offset(3),
          synchronizerId = someSynchronizerId2,
          recordTime = startRecordTimeSynchronizer2.addMicros(500),
          publicationTime = startPublicationTime.addMicros(500),
        )
      ),
      someSynchronizerId2 -> startRecordTimeSynchronizer2.addMicros(700) -> Some(
        SynchronizerOffset(
          offset = offset(7),
          synchronizerId = someSynchronizerId2,
          recordTime = startRecordTimeSynchronizer2.addMicros(1000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
      someSynchronizerId2 -> startRecordTimeSynchronizer2.addMicros(1000) -> Some(
        SynchronizerOffset(
          offset = offset(7),
          synchronizerId = someSynchronizerId2,
          recordTime = startRecordTimeSynchronizer2.addMicros(1000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
      someSynchronizerId2 -> startRecordTimeSynchronizer2.addMicros(1001) -> Some(
        SynchronizerOffset(
          offset = offset(11),
          synchronizerId = someSynchronizerId2,
          recordTime = startRecordTimeSynchronizer2.addMicros(2000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
      someSynchronizerId2 -> startRecordTimeSynchronizer2.addMicros(2000) -> Some(
        SynchronizerOffset(
          offset = offset(11),
          synchronizerId = someSynchronizerId2,
          recordTime = startRecordTimeSynchronizer2.addMicros(2000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
      someSynchronizerId2 -> startRecordTimeSynchronizer2.addMicros(2001) -> None,
    ).zipWithIndex.foreach {
      case (((synchronizerId, afterOrAtRecordTimeInclusive), expectation), index) =>
        withClue(
          s"test $index firstSynchronizerOffsetAfterOrAt($synchronizerId,$afterOrAtRecordTimeInclusive)"
        ) {
          executeSql(
            backend.event.firstSynchronizerOffsetAfterOrAt(
              synchronizerId = synchronizerId,
              afterOrAtRecordTimeInclusive = afterOrAtRecordTimeInclusive,
            )
          ) shouldBe expectation
        }
    }

    Vector(
      Some(someSynchronizerId) -> offset(1) -> Some(
        SynchronizerOffset(
          offset = offset(1),
          synchronizerId = someSynchronizerId,
          recordTime = startRecordTimeSynchronizer.addMicros(500),
          publicationTime = startPublicationTime.addMicros(500),
        )
      ),
      Some(someSynchronizerId) -> offset(2) -> Some(
        SynchronizerOffset(
          offset = offset(1),
          synchronizerId = someSynchronizerId,
          recordTime = startRecordTimeSynchronizer.addMicros(500),
          publicationTime = startPublicationTime.addMicros(500),
        )
      ),
      Some(someSynchronizerId) -> offset(4) -> Some(
        SynchronizerOffset(
          offset = offset(1),
          synchronizerId = someSynchronizerId,
          recordTime = startRecordTimeSynchronizer.addMicros(500),
          publicationTime = startPublicationTime.addMicros(500),
        )
      ),
      Some(someSynchronizerId) -> offset(5) -> Some(
        SynchronizerOffset(
          offset = offset(5),
          synchronizerId = someSynchronizerId,
          recordTime = startRecordTimeSynchronizer.addMicros(1000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
      Some(someSynchronizerId) -> offset(7) -> Some(
        SynchronizerOffset(
          offset = offset(5),
          synchronizerId = someSynchronizerId,
          recordTime = startRecordTimeSynchronizer.addMicros(1000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
      Some(someSynchronizerId) -> offset(9) -> Some(
        SynchronizerOffset(
          offset = offset(9),
          synchronizerId = someSynchronizerId,
          recordTime = startRecordTimeSynchronizer.addMicros(2000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
      Some(someSynchronizerId) -> offset(10) -> Some(
        SynchronizerOffset(
          offset = offset(9),
          synchronizerId = someSynchronizerId,
          recordTime = startRecordTimeSynchronizer.addMicros(2000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
      Some(someSynchronizerId) -> offset(12) -> Some(
        SynchronizerOffset(
          offset = offset(9),
          synchronizerId = someSynchronizerId,
          recordTime = startRecordTimeSynchronizer.addMicros(2000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
      Some(someSynchronizerId) -> offset(20) -> Some(
        SynchronizerOffset(
          offset = offset(9),
          synchronizerId = someSynchronizerId,
          recordTime = startRecordTimeSynchronizer.addMicros(2000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
      Some(someSynchronizerId2) -> offset(3) -> Some(
        SynchronizerOffset(
          offset = offset(3),
          synchronizerId = someSynchronizerId2,
          recordTime = startRecordTimeSynchronizer2.addMicros(500),
          publicationTime = startPublicationTime.addMicros(500),
        )
      ),
      Some(someSynchronizerId2) -> offset(6) -> Some(
        SynchronizerOffset(
          offset = offset(3),
          synchronizerId = someSynchronizerId2,
          recordTime = startRecordTimeSynchronizer2.addMicros(500),
          publicationTime = startPublicationTime.addMicros(500),
        )
      ),
      Some(someSynchronizerId2) -> offset(7) -> Some(
        SynchronizerOffset(
          offset = offset(7),
          synchronizerId = someSynchronizerId2,
          recordTime = startRecordTimeSynchronizer2.addMicros(1000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
      Some(someSynchronizerId2) -> offset(9) -> Some(
        SynchronizerOffset(
          offset = offset(7),
          synchronizerId = someSynchronizerId2,
          recordTime = startRecordTimeSynchronizer2.addMicros(1000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
      Some(someSynchronizerId2) -> offset(11) -> Some(
        SynchronizerOffset(
          offset = offset(11),
          synchronizerId = someSynchronizerId2,
          recordTime = startRecordTimeSynchronizer2.addMicros(2000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
      Some(someSynchronizerId2) -> offset(12) -> Some(
        SynchronizerOffset(
          offset = offset(11),
          synchronizerId = someSynchronizerId2,
          recordTime = startRecordTimeSynchronizer2.addMicros(2000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
      Some(someSynchronizerId2) -> offset(20) -> Some(
        SynchronizerOffset(
          offset = offset(11),
          synchronizerId = someSynchronizerId2,
          recordTime = startRecordTimeSynchronizer2.addMicros(2000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
      None -> offset(1) -> Some(
        SynchronizerOffset(
          offset = offset(1),
          synchronizerId = someSynchronizerId,
          recordTime = startRecordTimeSynchronizer.addMicros(500),
          publicationTime = startPublicationTime.addMicros(500),
        )
      ),
      None -> offset(2) -> Some(
        SynchronizerOffset(
          offset = offset(1),
          synchronizerId = someSynchronizerId,
          recordTime = startRecordTimeSynchronizer.addMicros(500),
          publicationTime = startPublicationTime.addMicros(500),
        )
      ),
      None -> offset(3) -> Some(
        SynchronizerOffset(
          offset = offset(3),
          synchronizerId = someSynchronizerId2,
          recordTime = startRecordTimeSynchronizer2.addMicros(500),
          publicationTime = startPublicationTime.addMicros(500),
        )
      ),
      None -> offset(4) -> Some(
        SynchronizerOffset(
          offset = offset(3),
          synchronizerId = someSynchronizerId2,
          recordTime = startRecordTimeSynchronizer2.addMicros(500),
          publicationTime = startPublicationTime.addMicros(500),
        )
      ),
      None -> offset(5) -> Some(
        SynchronizerOffset(
          offset = offset(5),
          synchronizerId = someSynchronizerId,
          recordTime = startRecordTimeSynchronizer.addMicros(1000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
      None -> offset(12) -> Some(
        SynchronizerOffset(
          offset = offset(11),
          synchronizerId = someSynchronizerId2,
          recordTime = startRecordTimeSynchronizer2.addMicros(2000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
      None -> offset(20) -> Some(
        SynchronizerOffset(
          offset = offset(11),
          synchronizerId = someSynchronizerId2,
          recordTime = startRecordTimeSynchronizer2.addMicros(2000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
    ).zipWithIndex.foreach {
      case (((synchronizerIdO, beforeOrAtOffsetInclusive), expectation), index) =>
        withClue(
          s"test $index lastSynchronizerOffsetBeforeOrAt($synchronizerIdO,$beforeOrAtOffsetInclusive)"
        ) {
          executeSql(
            backend.event.lastSynchronizerOffsetBeforeOrAt(
              synchronizerIdO = synchronizerIdO,
              beforeOrAtOffsetInclusive = beforeOrAtOffsetInclusive,
            )
          ) shouldBe expectation
        }
    }

    Vector(
      offset(1) -> Some(
        SynchronizerOffset(
          offset = offset(1),
          synchronizerId = someSynchronizerId,
          recordTime = startRecordTimeSynchronizer.addMicros(500),
          publicationTime = startPublicationTime.addMicros(500),
        )
      ),
      offset(2) -> None,
      offset(3) -> Some(
        SynchronizerOffset(
          offset = offset(3),
          synchronizerId = someSynchronizerId2,
          recordTime = startRecordTimeSynchronizer2.addMicros(500),
          publicationTime = startPublicationTime.addMicros(500),
        )
      ),
      offset(5) -> Some(
        SynchronizerOffset(
          offset = offset(5),
          synchronizerId = someSynchronizerId,
          recordTime = startRecordTimeSynchronizer.addMicros(1000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
      offset(13) -> None,
      offset(15) -> None,
    ).zipWithIndex.foreach { case ((offset, expectation), index) =>
      withClue(s"test $index synchronizer Offset($offset)") {
        executeSql(
          backend.event.synchronizerOffset(
            offset = offset
          )
        ) shouldBe expectation
      }
    }

    Vector(
      startPublicationTime -> Some(
        SynchronizerOffset(
          offset = offset(1),
          synchronizerId = someSynchronizerId,
          recordTime = startRecordTimeSynchronizer.addMicros(500),
          publicationTime = startPublicationTime.addMicros(500),
        )
      ),
      startPublicationTime.addMicros(500) -> Some(
        SynchronizerOffset(
          offset = offset(1),
          synchronizerId = someSynchronizerId,
          recordTime = startRecordTimeSynchronizer.addMicros(500),
          publicationTime = startPublicationTime.addMicros(500),
        )
      ),
      startPublicationTime.addMicros(501) -> Some(
        SynchronizerOffset(
          offset = offset(5),
          synchronizerId = someSynchronizerId,
          recordTime = startRecordTimeSynchronizer.addMicros(1000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
      startPublicationTime.addMicros(1000) -> Some(
        SynchronizerOffset(
          offset = offset(5),
          synchronizerId = someSynchronizerId,
          recordTime = startRecordTimeSynchronizer.addMicros(1000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
      startPublicationTime.addMicros(1001) -> None,
    ).zipWithIndex.foreach { case ((afterOrAtPublicationTimeInclusive, expectation), index) =>
      withClue(
        s"test $index firstSynchronizerOffsetAfterOrAtPublicationTime($afterOrAtPublicationTimeInclusive)"
      ) {
        executeSql(
          backend.event.firstSynchronizerOffsetAfterOrAtPublicationTime(
            afterOrAtPublicationTimeInclusive = afterOrAtPublicationTimeInclusive
          )
        ) shouldBe expectation
      }
    }

    Vector(
      startPublicationTime -> None,
      startPublicationTime.addMicros(499) -> None,
      startPublicationTime.addMicros(500) -> Some(
        SynchronizerOffset(
          offset = offset(3),
          synchronizerId = someSynchronizerId2,
          recordTime = startRecordTimeSynchronizer2.addMicros(500),
          publicationTime = startPublicationTime.addMicros(500),
        )
      ),
      startPublicationTime.addMicros(501) -> Some(
        SynchronizerOffset(
          offset = offset(3),
          synchronizerId = someSynchronizerId2,
          recordTime = startRecordTimeSynchronizer2.addMicros(500),
          publicationTime = startPublicationTime.addMicros(500),
        )
      ),
      startPublicationTime.addMicros(1000) -> Some(
        SynchronizerOffset(
          offset = offset(11),
          synchronizerId = someSynchronizerId2,
          recordTime = startRecordTimeSynchronizer2.addMicros(2000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
      startPublicationTime.addMicros(1001) -> Some(
        SynchronizerOffset(
          offset = offset(11),
          synchronizerId = someSynchronizerId2,
          recordTime = startRecordTimeSynchronizer2.addMicros(2000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
      startPublicationTime.addMicros(2000) -> Some(
        SynchronizerOffset(
          offset = offset(11),
          synchronizerId = someSynchronizerId2,
          recordTime = startRecordTimeSynchronizer2.addMicros(2000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
      startPublicationTime.addMicros(4000) -> Some(
        SynchronizerOffset(
          offset = offset(11),
          synchronizerId = someSynchronizerId2,
          recordTime = startRecordTimeSynchronizer2.addMicros(2000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
    ).zipWithIndex.foreach { case ((beforeOrAtPublicationTimeInclusive, expectation), index) =>
      withClue(
        s"test $index lastSynchronizerOffsetBeforeOrAtPublicationTime($beforeOrAtPublicationTimeInclusive)"
      ) {
        executeSql(
          backend.event.lastSynchronizerOffsetBeforeOrAtPublicationTime(
            beforeOrAtPublicationTimeInclusive = beforeOrAtPublicationTimeInclusive
          )
        ) shouldBe expectation
      }
    }
    Vector(
      startRecordTimeSynchronizer2 -> None,
      startRecordTimeSynchronizer2.addMicros(499) -> None,
      startRecordTimeSynchronizer2.addMicros(500) -> Some(
        SynchronizerOffset(
          offset = offset(3),
          synchronizerId = someSynchronizerId2,
          recordTime = startRecordTimeSynchronizer2.addMicros(500),
          publicationTime = startPublicationTime.addMicros(500),
        )
      ),
      startRecordTimeSynchronizer2.addMicros(501) -> Some(
        SynchronizerOffset(
          offset = offset(3),
          synchronizerId = someSynchronizerId2,
          recordTime = startRecordTimeSynchronizer2.addMicros(500),
          publicationTime = startPublicationTime.addMicros(500),
        )
      ),
      startRecordTimeSynchronizer2.addMicros(2000) -> Some(
        SynchronizerOffset(
          offset = offset(11),
          synchronizerId = someSynchronizerId2,
          recordTime = startRecordTimeSynchronizer2.addMicros(2000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
      startRecordTimeSynchronizer2.addMicros(2001) -> Some(
        SynchronizerOffset(
          offset = offset(11),
          synchronizerId = someSynchronizerId2,
          recordTime = startRecordTimeSynchronizer2.addMicros(2000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
      startRecordTimeSynchronizer2.addMicros(2000) -> Some(
        SynchronizerOffset(
          offset = offset(11),
          synchronizerId = someSynchronizerId2,
          recordTime = startRecordTimeSynchronizer2.addMicros(2000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
      // never return a synchronizer offset with an offset greater than the ledger end
      startRecordTimeSynchronizer2.addMicros(4000) -> Some(
        SynchronizerOffset(
          offset = offset(11),
          synchronizerId = someSynchronizerId2,
          recordTime = startRecordTimeSynchronizer2.addMicros(2000),
          publicationTime = startPublicationTime.addMicros(1000),
        )
      ),
    ).zipWithIndex.foreach { case ((beforeOrAtRecordTime, expectation), index) =>
      withClue(
        s"test $index lastSynchronizerOffsetBeforeOrAtRecordTime($beforeOrAtRecordTime)"
      ) {
        executeSql(
          backend.event.lastSynchronizerOffsetBeforeOrAtRecordTime(
            synchronizerId = someSynchronizerId2,
            beforeOrAtRecordTimeInclusive = beforeOrAtRecordTime,
            beforeOrAtLedgerEndOffsetInclusive = offset(12),
          )
        ) shouldBe expectation
      }
    }
  }

  it should "work with multiple transaction_metadata entries sharing the same record_time - firstSynchronizerOffsetAfterOrAt" in {
    val startRecordTimeSynchronizer = Timestamp.now().addMicros(10000)
    val startPublicationTime = Timestamp.now().addMicros(100000)
    val dbDtos = Vector(
      dtoTransactionMeta(
        offset = offset(3),
        synchronizerId = someSynchronizerId,
        recordTime = startRecordTimeSynchronizer.addMicros(500),
        publicationTime = startPublicationTime.addMicros(500),
        event_sequential_id_first = 1,
        event_sequential_id_last = 1,
      ),
      dtoTransactionMeta(
        offset = offset(7),
        synchronizerId = someSynchronizerId,
        recordTime = startRecordTimeSynchronizer.addMicros(550),
        publicationTime = startPublicationTime.addMicros(700),
        event_sequential_id_first = 1,
        event_sequential_id_last = 1,
      ),
      dtoTransactionMeta(
        offset = offset(9),
        synchronizerId = someSynchronizerId,
        recordTime = startRecordTimeSynchronizer.addMicros(550),
        publicationTime = startPublicationTime.addMicros(800),
        event_sequential_id_first = 1,
        event_sequential_id_last = 1,
      ),
      // insertion is out of order for this entry, for testing result is not reliant on insertion order, but rather on index order (regression for bug #26434)
      dtoTransactionMeta(
        offset = offset(5),
        synchronizerId = someSynchronizerId,
        recordTime = startRecordTimeSynchronizer.addMicros(550),
        publicationTime = startPublicationTime.addMicros(600),
        event_sequential_id_first = 1,
        event_sequential_id_last = 1,
      ),
      dtoTransactionMeta(
        offset = offset(11),
        synchronizerId = someSynchronizerId,
        recordTime = startRecordTimeSynchronizer.addMicros(600),
        publicationTime = startPublicationTime.addMicros(900),
        event_sequential_id_first = 1,
        event_sequential_id_last = 1,
      ),
    )

    executeSql(backend.parameter.initializeParameters(someIdentityParams))
    executeSql(ingest(dbDtos, _))
    executeSql(
      updateLedgerEnd(offset(12), 2L, CantonTimestamp(startPublicationTime.addMicros(1000)))
    )

    executeSql(
      backend.event.firstSynchronizerOffsetAfterOrAt(
        synchronizerId = someSynchronizerId,
        afterOrAtRecordTimeInclusive = startRecordTimeSynchronizer.addMicros(540),
      )
    ).value.offset shouldBe offset(5)
    executeSql(
      backend.event.firstSynchronizerOffsetAfterOrAt(
        synchronizerId = someSynchronizerId,
        afterOrAtRecordTimeInclusive = startRecordTimeSynchronizer.addMicros(550),
      )
    ).value.offset shouldBe offset(5)
  }

  it should "work with multiple completion entries sharing the same record_time - firstSynchronizerOffsetAfterOrAt" in {
    val startRecordTimeSynchronizer = Timestamp.now().addMicros(10000)
    val startPublicationTime = Timestamp.now().addMicros(100000)
    val dbDtos = Vector(
      dtoCompletion(
        offset = offset(3),
        synchronizerId = someSynchronizerId,
        recordTime = startRecordTimeSynchronizer.addMicros(500),
        publicationTime = startPublicationTime.addMicros(500),
      ),
      dtoCompletion(
        offset = offset(7),
        synchronizerId = someSynchronizerId,
        recordTime = startRecordTimeSynchronizer.addMicros(550),
        publicationTime = startPublicationTime.addMicros(700),
      ),
      dtoCompletion(
        offset = offset(9),
        synchronizerId = someSynchronizerId,
        recordTime = startRecordTimeSynchronizer.addMicros(550),
        publicationTime = startPublicationTime.addMicros(800),
      ),
      // insertion is out of order for this entry, for testing result is not reliant on insertion order, but rather on index order (regression for bug #26434)
      dtoCompletion(
        offset = offset(5),
        synchronizerId = someSynchronizerId,
        recordTime = startRecordTimeSynchronizer.addMicros(550),
        publicationTime = startPublicationTime.addMicros(600),
      ),
      dtoCompletion(
        offset = offset(11),
        synchronizerId = someSynchronizerId,
        recordTime = startRecordTimeSynchronizer.addMicros(600),
        publicationTime = startPublicationTime.addMicros(900),
      ),
    )

    executeSql(backend.parameter.initializeParameters(someIdentityParams))
    executeSql(ingest(dbDtos, _))
    executeSql(
      updateLedgerEnd(offset(12), 2L, CantonTimestamp(startPublicationTime.addMicros(1000)))
    )

    executeSql(
      backend.event.firstSynchronizerOffsetAfterOrAt(
        synchronizerId = someSynchronizerId,
        afterOrAtRecordTimeInclusive = startRecordTimeSynchronizer.addMicros(540),
      )
    ).value.offset shouldBe offset(5)
    executeSql(
      backend.event.firstSynchronizerOffsetAfterOrAt(
        synchronizerId = someSynchronizerId,
        afterOrAtRecordTimeInclusive = startRecordTimeSynchronizer.addMicros(550),
      )
    ).value.offset shouldBe offset(5)
  }

  it should "fetch correctly AcsDelta and LedgerEffects Raw events" in {
    implicit val eq: Equality[RawThinAcsDeltaEvent] = caseClassArrayEq
    implicit val eq2: Equality[RawThinLedgerEffectsEvent] = caseClassArrayEq

    val dbDtos = Vector(
      dtosCreate(event_sequential_id = 1L)(),
      dtosAssign(event_sequential_id = 2L)(),
      dtosConsumingExercise(event_sequential_id = 3L),
      dtosUnassign(event_sequential_id = 4L),
      dtosWitnessedCreate(event_sequential_id = 5L)(),
      dtosWitnessedExercised(event_sequential_id = 6L),
      dtosWitnessedExercised(event_sequential_id = 7L, consuming = false),
      dtosAdd(event_sequential_id = 8L)(),
      dtosRemove(event_sequential_id = 9L),
      dtosAdd(event_sequential_id = 10L, reassignment_counter = 0)(),
      dtosRemove(event_sequential_id = 11L, reassignment_counter = 0),
    ).flatten

    executeSql(backend.parameter.initializeParameters(someIdentityParams))
    executeSql(ingest(dbDtos, _))
    executeSql(
      updateLedgerEnd(offset(10000), 10000L)
    )

    executeSql(
      backend.event.fetchEventPayloadsAcsDelta(EventPayloadSourceForUpdatesAcsDelta.Activate)(
        eventSequentialIds = SequentialIdBatch.EventSeqIdRange(0, 100),
        requestingPartiesForTx =
          Some(Set("witness1", "stakeholder1", "submitter1", "actor1").map(Party.assertFromString)),
        requestingPartiesForReassignment =
          Some(Set("witness2", "stakeholder2", "submitter1", "actor2").map(Party.assertFromString)),
      )
    ).toList should contain theSameElementsInOrderAs List(
      RawThinCreatedEvent(
        transactionProperties = TransactionProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 1L,
            offset = 10L,
            nodeId = 15,
            workflowId = Some("workflow-id"),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = Some("command-id"),
            traceContext = serializableTraceContext,
            trafficCost = Some(8465L),
          ),
          transactionHash = Some(someExternalTransactionHashBinaryByteString),
        ),
        thinCreatedEventProperties = ThinCreatedEventProperties(
          representativePackageId = Ref.PackageId.assertFromString("representativepackage"),
          filteredAdditionalWitnessParties = Set.empty,
          internalContractId = 10L,
          requestingParties = Some(Set("witness1", "stakeholder1", "submitter1", "actor1")),
          reassignmentCounter = 0L,
          acsDeltaForParticipant = true,
        ),
      ),
      RawThinAssignEvent(
        reassignmentProperties = ReassignmentProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 2L,
            offset = 10L,
            nodeId = 15,
            workflowId = Some("workflow-id"),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = Some("command-id"),
            traceContext = serializableTraceContext,
            trafficCost = Some(8465L),
          ),
          reassignmentId = "0012345678",
          submitter = Some("submitter1"),
          reassignmentCounter = 345,
        ),
        thinCreatedEventProperties = ThinCreatedEventProperties(
          representativePackageId = Ref.PackageId.assertFromString("representativepackage"),
          filteredAdditionalWitnessParties = Set.empty,
          internalContractId = 10L,
          requestingParties = Some(Set("witness2", "stakeholder2", "submitter1", "actor2")),
          reassignmentCounter = 345,
          acsDeltaForParticipant = true,
        ),
        sourceSynchronizerId = someSynchronizerId2.toProtoPrimitive,
      ),
      RawThinAddEvent(
        participantEventProperties = ParticipantEventProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 8L,
            offset = 10L,
            nodeId = 15,
            workflowId = Some("workflow-id"),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = None,
            traceContext = serializableTraceContext,
            trafficCost = None,
          ),
          reassignmentCounter = 345,
          category = PersistentParticipantEventUpdateCategory.AcsImport,
        ),
        thinCreatedEventProperties = ThinCreatedEventProperties(
          representativePackageId = Ref.PackageId.assertFromString("representativepackage"),
          filteredAdditionalWitnessParties = Set.empty,
          internalContractId = 10L,
          requestingParties = Some(Set("witness2", "stakeholder2", "submitter1", "actor2")),
          reassignmentCounter = 345,
          acsDeltaForParticipant = true,
        ),
      ),
      RawThinAddEvent(
        participantEventProperties = ParticipantEventProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 10L,
            offset = 10L,
            nodeId = 15,
            workflowId = Some("workflow-id"),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = None,
            traceContext = serializableTraceContext,
            trafficCost = None,
          ),
          reassignmentCounter = 0,
          category = PersistentParticipantEventUpdateCategory.AcsImportTxStyle,
        ),
        thinCreatedEventProperties = ThinCreatedEventProperties(
          representativePackageId = Ref.PackageId.assertFromString("representativepackage"),
          filteredAdditionalWitnessParties = Set.empty,
          internalContractId = 10L,
          requestingParties = Some(Set("witness1", "stakeholder1", "submitter1", "actor1")),
          reassignmentCounter = 0,
          acsDeltaForParticipant = true,
        ),
      ),
    )
    executeSql(
      backend.event.fetchEventPayloadsAcsDelta(EventPayloadSourceForUpdatesAcsDelta.Deactivate)(
        eventSequentialIds = SequentialIdBatch.EventSeqIdRange(0, 100),
        requestingPartiesForTx =
          Some(Set("witness1", "stakeholder1", "submitter1", "actor1").map(Party.assertFromString)),
        requestingPartiesForReassignment =
          Some(Set("witness2", "stakeholder2", "submitter1", "actor2").map(Party.assertFromString)),
      )
    ).toList should contain theSameElementsInOrderAs List(
      RawArchivedEvent(
        transactionProperties = TransactionProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 3L,
            offset = 10L,
            nodeId = 15,
            workflowId = Some("workflow-id"),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = Some("command-id"),
            traceContext = serializableTraceContext,
            trafficCost = Some(8465L),
          ),
          transactionHash = Some(someExternalTransactionHashBinaryByteString),
        ),
        contractId = hashCid("c1"),
        templateId = Identifier
          .assertFromString("package:pl:ate")
          .toFullIdentifier(PackageName.assertFromString("tem")),
        filteredStakeholderParties = Set("stakeholder1"),
        ledgerEffectiveTime = Timestamp.assertFromLong(123456),
        deactivatedEventSeqId = Some(2),
      ),
      RawUnassignEvent(
        reassignmentProperties = ReassignmentProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 4L,
            offset = 10L,
            nodeId = 15,
            workflowId = Some("workflow-id"),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = Some("command-id"),
            traceContext = serializableTraceContext,
            trafficCost = Some(8465L),
          ),
          reassignmentId = "0012345678",
          submitter = Some("submitter1"),
          reassignmentCounter = 345,
        ),
        contractId = hashCid("c1"),
        templateId = Identifier
          .assertFromString("package:pl:ate")
          .toFullIdentifier(PackageName.assertFromString("tem")),
        filteredStakeholderParties = Set("stakeholder2"),
        assignmentExclusivity = Some(Timestamp.assertFromLong(111333)),
        targetSynchronizerId = someSynchronizerId2.toProtoPrimitive,
        deactivatedEventSeqId = Some(67),
      ),
      RawRemoveEvent(
        participantEventProperties = ParticipantEventProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 9L,
            offset = 10L,
            nodeId = 15,
            workflowId = Some("workflow-id"),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = None,
            traceContext = serializableTraceContext,
            trafficCost = None,
          ),
          reassignmentCounter = 345,
          category = PersistentParticipantEventUpdateCategory.Purge,
        ),
        contractId = hashCid("c1"),
        templateId = Identifier
          .assertFromString("package:pl:ate")
          .toFullIdentifier(PackageName.assertFromString("tem")),
        filteredStakeholderParties = Set("stakeholder2"),
        exerciseActors = Set("stakeholder1", "stakeholder2"),
        deactivatedEventSeqId = Some(67),
      ),
      RawRemoveEvent(
        participantEventProperties = ParticipantEventProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 11L,
            offset = 10L,
            nodeId = 15,
            workflowId = Some("workflow-id"),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = None,
            traceContext = serializableTraceContext,
            trafficCost = None,
          ),
          reassignmentCounter = 0,
          category = PersistentParticipantEventUpdateCategory.PurgeTxStyle,
        ),
        contractId = hashCid("c1"),
        templateId = Identifier
          .assertFromString("package:pl:ate")
          .toFullIdentifier(PackageName.assertFromString("tem")),
        filteredStakeholderParties = Set("stakeholder1"),
        exerciseActors = Set("stakeholder1", "stakeholder2"),
        deactivatedEventSeqId = Some(67),
      ),
    )

    executeSql(
      backend.event.fetchEventPayloadsLedgerEffects(
        EventPayloadSourceForUpdatesLedgerEffects.Activate
      )(
        eventSequentialIds = SequentialIdBatch.EventSeqIdRange(0, 100),
        requestingPartiesForTx =
          Some(Set("witness1", "stakeholder1", "submitter1", "actor1").map(Party.assertFromString)),
        requestingPartiesForReassignment =
          Some(Set("witness2", "stakeholder2", "submitter1", "actor2").map(Party.assertFromString)),
      )
    ).toList should contain theSameElementsInOrderAs List(
      RawThinCreatedEvent(
        transactionProperties = TransactionProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 1L,
            offset = 10L,
            nodeId = 15,
            workflowId = Some("workflow-id"),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = Some("command-id"),
            traceContext = serializableTraceContext,
            trafficCost = Some(8465L),
          ),
          transactionHash = Some(someExternalTransactionHashBinaryByteString),
        ),
        thinCreatedEventProperties = ThinCreatedEventProperties(
          representativePackageId = Ref.PackageId.assertFromString("representativepackage"),
          filteredAdditionalWitnessParties = Set("witness1"),
          internalContractId = 10L,
          requestingParties = Some(Set("witness1", "stakeholder1", "submitter1", "actor1")),
          reassignmentCounter = 0L,
          acsDeltaForParticipant = true,
        ),
      ),
      RawThinAssignEvent(
        reassignmentProperties = ReassignmentProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 2L,
            offset = 10L,
            nodeId = 15,
            workflowId = Some("workflow-id"),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = Some("command-id"),
            traceContext = serializableTraceContext,
            trafficCost = Some(8465L),
          ),
          reassignmentId = "0012345678",
          submitter = Some("submitter1"),
          reassignmentCounter = 345,
        ),
        thinCreatedEventProperties = ThinCreatedEventProperties(
          representativePackageId = Ref.PackageId.assertFromString("representativepackage"),
          filteredAdditionalWitnessParties = Set.empty,
          internalContractId = 10L,
          requestingParties = Some(Set("witness2", "stakeholder2", "submitter1", "actor2")),
          reassignmentCounter = 345,
          acsDeltaForParticipant = true,
        ),
        sourceSynchronizerId = someSynchronizerId2.toProtoPrimitive,
      ),
      RawThinAddEvent(
        participantEventProperties = ParticipantEventProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 8L,
            offset = 10L,
            nodeId = 15,
            workflowId = Some("workflow-id"),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = None,
            traceContext = serializableTraceContext,
            trafficCost = None,
          ),
          reassignmentCounter = 345,
          category = PersistentParticipantEventUpdateCategory.AcsImport,
        ),
        thinCreatedEventProperties = ThinCreatedEventProperties(
          representativePackageId = Ref.PackageId.assertFromString("representativepackage"),
          filteredAdditionalWitnessParties = Set.empty,
          internalContractId = 10L,
          requestingParties = Some(Set("witness2", "stakeholder2", "submitter1", "actor2")),
          reassignmentCounter = 345,
          acsDeltaForParticipant = true,
        ),
      ),
      RawThinAddEvent(
        participantEventProperties = ParticipantEventProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 10L,
            offset = 10L,
            nodeId = 15,
            workflowId = Some("workflow-id"),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = None,
            traceContext = serializableTraceContext,
            trafficCost = None,
          ),
          reassignmentCounter = 0,
          category = PersistentParticipantEventUpdateCategory.AcsImportTxStyle,
        ),
        thinCreatedEventProperties = ThinCreatedEventProperties(
          representativePackageId = Ref.PackageId.assertFromString("representativepackage"),
          filteredAdditionalWitnessParties = Set.empty,
          internalContractId = 10L,
          requestingParties = Some(Set("witness1", "stakeholder1", "submitter1", "actor1")),
          reassignmentCounter = 0,
          acsDeltaForParticipant = true,
        ),
      ),
    )
    val testThinCreatedEvent = RawThinCreatedEvent(
      transactionProperties = TransactionProperties(
        commonEventProperties = CommonEventProperties(
          eventSequentialId = 1L,
          offset = 10L,
          nodeId = 15,
          workflowId = Some("workflow-id"),
          synchronizerId = someSynchronizerId.toProtoPrimitive,
          recordTime = Timestamp.assertFromLong(100L),
        ),
        commonUpdateProperties = CommonUpdateProperties(
          updateId = TestUpdateId("update").toHexString,
          commandId = Some("command-id"),
          traceContext = serializableTraceContext,
          trafficCost = Some(8465L),
        ),
        transactionHash = Some(someExternalTransactionHashBinaryByteString),
      ),
      thinCreatedEventProperties = ThinCreatedEventProperties(
        representativePackageId = Ref.PackageId.assertFromString("representativepackage"),
        filteredAdditionalWitnessParties = Set("witness1"),
        internalContractId = 10L,
        requestingParties = Some(Set("witness1", "stakeholder1", "submitter1", "actor1")),
        reassignmentCounter = 0L,
        acsDeltaForParticipant = true,
      ),
    )
    RawFatCreatedEvent(
      transactionProperties = testThinCreatedEvent.transactionProperties,
      fatCreatedEventProperties = FatCreatedEventProperties(
        thinCreatedEventProperties = testThinCreatedEvent.thinCreatedEventProperties,
        fatContract = FatContractInstance.fromCreateNode(
          TestNodeBuilder.create(
            id = hashCid("a"),
            templateId = someInterfaceId,
            argument = Value.ValueUnit,
            signatories = List(
              "stakeholder1", // intersection with querying parties
              "someparty",
            ).map(Ref.Party.assertFromString).toSet,
          ),
          CreationTime.CreatedAt(Timestamp.now()),
          Bytes.Empty,
        ),
      ),
    ).acsDeltaForWitnesses shouldBe true
    RawFatCreatedEvent(
      transactionProperties = testThinCreatedEvent.transactionProperties,
      fatCreatedEventProperties = FatCreatedEventProperties(
        thinCreatedEventProperties = testThinCreatedEvent.thinCreatedEventProperties,
        fatContract = FatContractInstance.fromCreateNode(
          TestNodeBuilder.create(
            id = hashCid("a"),
            templateId = someInterfaceId,
            argument = Value.ValueUnit,
            signatories = List(
              "someparty" // no intersection with querying parties
            ).map(Ref.Party.assertFromString).toSet,
          ),
          CreationTime.CreatedAt(Timestamp.now()),
          Bytes.Empty,
        ),
      ),
    ).acsDeltaForWitnesses shouldBe false
    executeSql(
      backend.event.fetchEventPayloadsLedgerEffects(
        EventPayloadSourceForUpdatesLedgerEffects.Deactivate
      )(
        eventSequentialIds = SequentialIdBatch.EventSeqIdRange(0, 100),
        requestingPartiesForTx =
          Some(Set("witness1", "stakeholder1", "submitter1", "actor1").map(Party.assertFromString)),
        requestingPartiesForReassignment =
          Some(Set("witness2", "stakeholder2", "submitter1", "actor2").map(Party.assertFromString)),
      )
    ).toList should contain theSameElementsInOrderAs List(
      RawExercisedEvent(
        transactionProperties = TransactionProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 3L,
            offset = 10L,
            nodeId = 15,
            workflowId = Some("workflow-id"),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = Some("command-id"),
            traceContext = serializableTraceContext,
            trafficCost = Some(8465L),
          ),
          transactionHash = Some(someExternalTransactionHashBinaryByteString),
        ),
        contractId = hashCid("c1"),
        templateId = Identifier
          .assertFromString("package:pl:ate")
          .toFullIdentifier(PackageName.assertFromString("tem")),
        exerciseConsuming = true,
        exerciseChoice = ChoiceName.assertFromString("choice"),
        exerciseChoiceInterface = Option(Identifier.assertFromString("in:ter:face")),
        exerciseArgument = Array(1, 2, 3),
        exerciseArgumentCompression = Some(1),
        exerciseResult = Some(Array(2, 3, 4)),
        exerciseResultCompression = Some(2),
        exerciseActors = Set("actor1", "actor2"),
        exerciseLastDescendantNodeId = 3,
        filteredAdditionalWitnessParties = Set("witness1"),
        filteredStakeholderParties = Set("stakeholder1"),
        ledgerEffectiveTime = Timestamp.assertFromLong(123456),
        acsDeltaForParticipant = true,
        deactivatedEventSeqId = Some(2),
      ).tap(_.acsDeltaForWitnesses shouldBe true),
      RawUnassignEvent(
        reassignmentProperties = ReassignmentProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 4L,
            offset = 10L,
            nodeId = 15,
            workflowId = Some("workflow-id"),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = Some("command-id"),
            traceContext = serializableTraceContext,
            trafficCost = Some(8465L),
          ),
          reassignmentId = "0012345678",
          submitter = Some("submitter1"),
          reassignmentCounter = 345,
        ),
        contractId = hashCid("c1"),
        templateId = Identifier
          .assertFromString("package:pl:ate")
          .toFullIdentifier(PackageName.assertFromString("tem")),
        filteredStakeholderParties = Set("stakeholder2"),
        assignmentExclusivity = Some(Timestamp.assertFromLong(111333)),
        targetSynchronizerId = someSynchronizerId2.toProtoPrimitive,
        deactivatedEventSeqId = Some(67),
      ),
      RawRemoveEvent(
        participantEventProperties = ParticipantEventProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 9L,
            offset = 10L,
            nodeId = 15,
            workflowId = Some("workflow-id"),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = None,
            traceContext = serializableTraceContext,
            trafficCost = None,
          ),
          reassignmentCounter = 345,
          category = PersistentParticipantEventUpdateCategory.Purge,
        ),
        contractId = hashCid("c1"),
        templateId = Identifier
          .assertFromString("package:pl:ate")
          .toFullIdentifier(PackageName.assertFromString("tem")),
        filteredStakeholderParties = Set("stakeholder2"),
        exerciseActors = Set("stakeholder1", "stakeholder2"),
        deactivatedEventSeqId = Some(67),
      ),
      RawRemoveEvent(
        participantEventProperties = ParticipantEventProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 11L,
            offset = 10L,
            nodeId = 15,
            workflowId = Some("workflow-id"),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = None,
            traceContext = serializableTraceContext,
            trafficCost = None,
          ),
          reassignmentCounter = 0,
          category = PersistentParticipantEventUpdateCategory.PurgeTxStyle,
        ),
        contractId = hashCid("c1"),
        templateId = Identifier
          .assertFromString("package:pl:ate")
          .toFullIdentifier(PackageName.assertFromString("tem")),
        filteredStakeholderParties = Set("stakeholder1"),
        exerciseActors = Set("stakeholder1", "stakeholder2"),
        deactivatedEventSeqId = Some(67),
      ),
    )
    executeSql(
      backend.event.fetchEventPayloadsLedgerEffects(
        EventPayloadSourceForUpdatesLedgerEffects.Deactivate
      )(
        eventSequentialIds = SequentialIdBatch.EventSeqIdRange(0, 100),
        requestingPartiesForTx =
          Some(Set("witness1", "submitter1", "actor1").map(Party.assertFromString)),
        requestingPartiesForReassignment =
          Some(Set("witness2", "stakeholder2", "submitter1", "actor2").map(Party.assertFromString)),
      )
    ).toList should contain theSameElementsInOrderAs List(
      RawExercisedEvent(
        transactionProperties = TransactionProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 3L,
            offset = 10L,
            nodeId = 15,
            workflowId = Some("workflow-id"),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = Some("command-id"),
            traceContext = serializableTraceContext,
            trafficCost = Some(8465L),
          ),
          transactionHash = Some(someExternalTransactionHashBinaryByteString),
        ),
        contractId = hashCid("c1"),
        templateId = Identifier
          .assertFromString("package:pl:ate")
          .toFullIdentifier(PackageName.assertFromString("tem")),
        exerciseConsuming = true,
        exerciseChoice = ChoiceName.assertFromString("choice"),
        exerciseChoiceInterface = Option(Identifier.assertFromString("in:ter:face")),
        exerciseArgument = Array(1, 2, 3),
        exerciseArgumentCompression = Some(1),
        exerciseResult = Some(Array(2, 3, 4)),
        exerciseResultCompression = Some(2),
        exerciseActors = Set("actor1", "actor2"),
        exerciseLastDescendantNodeId = 3,
        filteredAdditionalWitnessParties = Set("witness1"),
        filteredStakeholderParties = Set(),
        ledgerEffectiveTime = Timestamp.assertFromLong(123456),
        acsDeltaForParticipant = true,
        deactivatedEventSeqId = Some(2),
      ).tap(_.acsDeltaForWitnesses shouldBe false),
      RawUnassignEvent(
        reassignmentProperties = ReassignmentProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 4L,
            offset = 10L,
            nodeId = 15,
            workflowId = Some("workflow-id"),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = Some("command-id"),
            traceContext = serializableTraceContext,
            trafficCost = Some(8465L),
          ),
          reassignmentId = "0012345678",
          submitter = Some("submitter1"),
          reassignmentCounter = 345,
        ),
        contractId = hashCid("c1"),
        templateId = Identifier
          .assertFromString("package:pl:ate")
          .toFullIdentifier(PackageName.assertFromString("tem")),
        filteredStakeholderParties = Set("stakeholder2"),
        assignmentExclusivity = Some(Timestamp.assertFromLong(111333)),
        targetSynchronizerId = someSynchronizerId2.toProtoPrimitive,
        deactivatedEventSeqId = Some(67),
      ),
      RawRemoveEvent(
        participantEventProperties = ParticipantEventProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 9L,
            offset = 10L,
            nodeId = 15,
            workflowId = Some("workflow-id"),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = None,
            traceContext = serializableTraceContext,
            trafficCost = None,
          ),
          reassignmentCounter = 345,
          category = PersistentParticipantEventUpdateCategory.Purge,
        ),
        contractId = hashCid("c1"),
        templateId = Identifier
          .assertFromString("package:pl:ate")
          .toFullIdentifier(PackageName.assertFromString("tem")),
        filteredStakeholderParties = Set("stakeholder2"),
        exerciseActors = Set("stakeholder1", "stakeholder2"),
        deactivatedEventSeqId = Some(67),
      ),
      RawRemoveEvent(
        participantEventProperties = ParticipantEventProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 11L,
            offset = 10L,
            nodeId = 15,
            workflowId = Some("workflow-id"),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = None,
            traceContext = serializableTraceContext,
            trafficCost = None,
          ),
          reassignmentCounter = 0,
          category = PersistentParticipantEventUpdateCategory.PurgeTxStyle,
        ),
        contractId = hashCid("c1"),
        templateId = Identifier
          .assertFromString("package:pl:ate")
          .toFullIdentifier(PackageName.assertFromString("tem")),
        filteredStakeholderParties = Set(),
        exerciseActors = Set("stakeholder1", "stakeholder2"),
        deactivatedEventSeqId = Some(67),
      ),
    )
    executeSql(
      backend.event.fetchEventPayloadsLedgerEffects(
        EventPayloadSourceForUpdatesLedgerEffects.VariousWitnessed
      )(
        eventSequentialIds = SequentialIdBatch.EventSeqIdRange(0, 100),
        requestingPartiesForTx =
          Some(Set("witness1", "stakeholder1", "submitter1", "actor1").map(Party.assertFromString)),
        requestingPartiesForReassignment =
          Some(Set("witness2", "stakeholder2", "submitter2", "actor2").map(Party.assertFromString)),
      )
    ).toList should contain theSameElementsInOrderAs List(
      RawThinCreatedEvent(
        transactionProperties = TransactionProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 5L,
            offset = 10L,
            nodeId = 15,
            workflowId = Some("workflow-id"),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = Some("command-id"),
            traceContext = serializableTraceContext,
            trafficCost = Some(8465L),
          ),
          transactionHash = Some(someExternalTransactionHashBinaryByteString),
        ),
        thinCreatedEventProperties = ThinCreatedEventProperties(
          representativePackageId = Ref.PackageId.assertFromString("representativepackage"),
          filteredAdditionalWitnessParties = Set("witness1"),
          internalContractId = 10L,
          requestingParties = Some(Set("witness1", "stakeholder1", "submitter1", "actor1")),
          reassignmentCounter = 0L,
          acsDeltaForParticipant = false,
        ),
      ),
      RawExercisedEvent(
        transactionProperties = TransactionProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 6L,
            offset = 10L,
            nodeId = 15,
            workflowId = Some("workflow-id"),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = Some("command-id"),
            traceContext = serializableTraceContext,
            trafficCost = Some(8465L),
          ),
          transactionHash = Some(someExternalTransactionHashBinaryByteString),
        ),
        contractId = hashCid("c1"),
        templateId = Identifier
          .assertFromString("package:pl:ate")
          .toFullIdentifier(PackageName.assertFromString("tem")),
        exerciseConsuming = true,
        exerciseChoice = ChoiceName.assertFromString("choice"),
        exerciseChoiceInterface = Option(Identifier.assertFromString("in:ter:face")),
        exerciseArgument = Array(1, 2, 3),
        exerciseArgumentCompression = Some(1),
        exerciseResult = Some(Array(2, 3, 4)),
        exerciseResultCompression = Some(2),
        exerciseActors = Set("actor1", "actor2"),
        exerciseLastDescendantNodeId = 3,
        filteredAdditionalWitnessParties = Set("witness1"),
        filteredStakeholderParties = Set.empty,
        ledgerEffectiveTime = Timestamp.assertFromLong(123456),
        acsDeltaForParticipant = false,
        deactivatedEventSeqId = None,
      ),
      RawExercisedEvent(
        transactionProperties = TransactionProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 7L,
            offset = 10L,
            nodeId = 15,
            workflowId = Some("workflow-id"),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = Some("command-id"),
            traceContext = serializableTraceContext,
            trafficCost = Some(8465L),
          ),
          transactionHash = Some(someExternalTransactionHashBinaryByteString),
        ),
        contractId = hashCid("c1"),
        templateId = Identifier
          .assertFromString("package:pl:ate")
          .toFullIdentifier(PackageName.assertFromString("tem")),
        exerciseConsuming = false,
        exerciseChoice = ChoiceName.assertFromString("choice"),
        exerciseChoiceInterface = Option(Identifier.assertFromString("in:ter:face")),
        exerciseArgument = Array(1, 2, 3),
        exerciseArgumentCompression = Some(1),
        exerciseResult = Some(Array(2, 3, 4)),
        exerciseResultCompression = Some(2),
        exerciseActors = Set("actor1", "actor2"),
        exerciseLastDescendantNodeId = 3,
        filteredAdditionalWitnessParties = Set("witness1"),
        filteredStakeholderParties = Set.empty,
        ledgerEffectiveTime = Timestamp.assertFromLong(123456),
        acsDeltaForParticipant = false,
        deactivatedEventSeqId = None,
      ),
    )
  }

  it should "fetch correctly EventQueryService results" in {
    implicit val eq: Equality[RawThinCreatedEvent] = caseClassArrayEq
    implicit val eq2: Equality[RawArchivedEvent] = caseClassArrayEq

    val createOnlyInternalContractId = 10L
    val createAndArchiveInternalContractId = 11L
    val transientInternalContractId = 12L
    val divulgedInternalContractId = 13L
    val addTxStyleInternalContractId = 14L
    val addAndRemoveTxStyleInternalContractId = 16L

    val dbDtos = Vector(
      dtosCreate(
        event_sequential_id = 1L,
        internal_contract_id = createOnlyInternalContractId,
        event_offset = 116,
      )(),
      dtosCreate(
        event_sequential_id = 2L,
        internal_contract_id = createAndArchiveInternalContractId,
        event_offset = 136,
      )(),
      dtosConsumingExercise(
        event_sequential_id = 3L,
        internal_contract_id = Some(createAndArchiveInternalContractId),
        event_offset = 146,
      ),
      dtosWitnessedCreate(
        event_sequential_id = 4L,
        internal_contract_id = transientInternalContractId,
        event_offset = 156,
      )(),
      dtosWitnessedExercised(
        event_sequential_id = 5L,
        internal_contract_id = Some(transientInternalContractId),
        event_offset = 156,
      ),
      dtosWitnessedCreate(
        event_sequential_id = 6L,
        internal_contract_id = divulgedInternalContractId,
        event_offset = 160,
      )(),
      dtosAdd(
        event_sequential_id = 7L,
        internal_contract_id = addTxStyleInternalContractId,
        event_offset = 161,
        reassignment_counter = 0L,
      )(),
      dtosAdd(
        event_sequential_id = 8L,
        internal_contract_id = addAndRemoveTxStyleInternalContractId,
        event_offset = 162,
        reassignment_counter = 0L,
      )(),
      dtosRemove(
        event_sequential_id = 9L,
        internal_contract_id = Some(addAndRemoveTxStyleInternalContractId),
        event_offset = 163,
        reassignment_counter = 0L,
      ),
    ).flatten

    executeSql(backend.parameter.initializeParameters(someIdentityParams))
    executeSql(ingest(dbDtos, _))
    executeSql(
      updateLedgerEnd(offset(10000), 10000L)
    )

    val createOnly = executeSql(
      backend.event.eventReaderQueries.fetchContractIdEvents(
        internalContractId = createOnlyInternalContractId,
        requestingParties =
          Some(Set("witness1", "stakeholder1", "submitter1", "actor1").map(Party.assertFromString)),
        endEventSequentialId = 10000L,
      )
    )
    createOnly._1.value should equal(
      RawThinCreatedEvent(
        transactionProperties = TransactionProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 1L,
            offset = 116L,
            nodeId = 15,
            workflowId = Some("workflow-id"),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = Some("command-id"),
            traceContext = serializableTraceContext,
            trafficCost = Some(8465L),
          ),
          transactionHash = Some(someExternalTransactionHashBinaryByteString),
        ),
        thinCreatedEventProperties = ThinCreatedEventProperties(
          representativePackageId = Ref.PackageId.assertFromString("representativepackage"),
          filteredAdditionalWitnessParties = Set.empty,
          internalContractId = createOnlyInternalContractId,
          requestingParties = Some(Set("witness1", "stakeholder1", "submitter1", "actor1")),
          reassignmentCounter = 0L,
          acsDeltaForParticipant = true,
        ),
      )
    )
    createOnly._2 shouldBe None

    val createAndArchiveOnly = executeSql(
      backend.event.eventReaderQueries.fetchContractIdEvents(
        internalContractId = createAndArchiveInternalContractId,
        requestingParties =
          Some(Set("witness1", "stakeholder1", "submitter1", "actor1").map(Party.assertFromString)),
        endEventSequentialId = 10000L,
      )
    )
    createAndArchiveOnly._1.value should equal(
      RawThinCreatedEvent(
        transactionProperties = TransactionProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 2L,
            offset = 136L,
            nodeId = 15,
            workflowId = Some("workflow-id"),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = Some("command-id"),
            traceContext = serializableTraceContext,
            trafficCost = Some(8465L),
          ),
          transactionHash = Some(someExternalTransactionHashBinaryByteString),
        ),
        thinCreatedEventProperties = ThinCreatedEventProperties(
          representativePackageId = Ref.PackageId.assertFromString("representativepackage"),
          filteredAdditionalWitnessParties = Set.empty,
          internalContractId = createAndArchiveInternalContractId,
          requestingParties = Some(Set("witness1", "stakeholder1", "submitter1", "actor1")),
          reassignmentCounter = 0L,
          acsDeltaForParticipant = true,
        ),
      )
    )
    createAndArchiveOnly._2.value should equal(
      RawArchivedEvent(
        transactionProperties = TransactionProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 3L,
            offset = 146L,
            nodeId = 15,
            workflowId = Some("workflow-id"),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = Some("command-id"),
            traceContext = serializableTraceContext,
            trafficCost = Some(8465L),
          ),
          transactionHash = Some(someExternalTransactionHashBinaryByteString),
        ),
        contractId = hashCid("c1"),
        templateId = Identifier
          .assertFromString("package:pl:ate")
          .toFullIdentifier(PackageName.assertFromString("tem")),
        filteredStakeholderParties = Set("stakeholder1"),
        ledgerEffectiveTime = Timestamp.assertFromLong(123456),
        deactivatedEventSeqId = Some(2),
      )
    )

    val transient = executeSql(
      backend.event.eventReaderQueries.fetchContractIdEvents(
        internalContractId = transientInternalContractId,
        requestingParties =
          Some(Set("witness1", "stakeholder1", "submitter1", "actor1").map(Party.assertFromString)),
        endEventSequentialId = 10000L,
      )
    )
    transient._1.value should equal(
      RawThinCreatedEvent(
        transactionProperties = TransactionProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 4L,
            offset = 156L,
            nodeId = 15,
            workflowId = Some("workflow-id"),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = Some("command-id"),
            traceContext = serializableTraceContext,
            trafficCost = Some(8465L),
          ),
          transactionHash = Some(someExternalTransactionHashBinaryByteString),
        ),
        thinCreatedEventProperties = ThinCreatedEventProperties(
          representativePackageId = Ref.PackageId.assertFromString("representativepackage"),
          filteredAdditionalWitnessParties = Set.empty,
          internalContractId = transientInternalContractId,
          requestingParties = Some(Set("witness1", "stakeholder1", "submitter1", "actor1")),
          reassignmentCounter = 0L,
          acsDeltaForParticipant = false,
        ),
      )
    )
    transient._2.value should equal(
      RawArchivedEvent(
        transactionProperties = TransactionProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 5L,
            offset = 156L,
            nodeId = 15,
            workflowId = Some("workflow-id"),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = Some("command-id"),
            traceContext = serializableTraceContext,
            trafficCost = Some(8465L),
          ),
          transactionHash = Some(someExternalTransactionHashBinaryByteString),
        ),
        contractId = hashCid("c1"),
        templateId = Identifier
          .assertFromString("package:pl:ate")
          .toFullIdentifier(PackageName.assertFromString("tem")),
        filteredStakeholderParties = Set.empty,
        ledgerEffectiveTime = Timestamp.assertFromLong(123456),
        deactivatedEventSeqId = None,
      )
    )

    val divulged = executeSql(
      backend.event.eventReaderQueries.fetchContractIdEvents(
        internalContractId = divulgedInternalContractId,
        requestingParties =
          Some(Set("witness1", "stakeholder1", "submitter1", "actor1").map(Party.assertFromString)),
        endEventSequentialId = 10000L,
      )
    )
    divulged shouldBe (None -> None)

    val addTxStyle = executeSql(
      backend.event.eventReaderQueries.fetchContractIdEvents(
        internalContractId = addTxStyleInternalContractId,
        requestingParties =
          Some(Set("witness1", "stakeholder1", "submitter1", "actor1").map(Party.assertFromString)),
        endEventSequentialId = 10000L,
      )
    )
    addTxStyle._1.value should equal(
      RawThinCreatedEvent(
        transactionProperties = TransactionProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 7L,
            offset = 161L,
            nodeId = 15,
            workflowId = Some("workflow-id"),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = None,
            traceContext = serializableTraceContext,
            trafficCost = None,
          ),
          transactionHash = None,
        ),
        thinCreatedEventProperties = ThinCreatedEventProperties(
          representativePackageId = Ref.PackageId.assertFromString("representativepackage"),
          filteredAdditionalWitnessParties = Set.empty,
          internalContractId = addTxStyleInternalContractId,
          requestingParties = Some(Set("witness1", "stakeholder1", "submitter1", "actor1")),
          reassignmentCounter = 0L,
          acsDeltaForParticipant = true,
        ),
      )
    )
    addTxStyle._2 shouldBe None

    val addAndRemoveTxStyle = executeSql(
      backend.event.eventReaderQueries.fetchContractIdEvents(
        internalContractId = addAndRemoveTxStyleInternalContractId,
        requestingParties =
          Some(Set("witness1", "stakeholder1", "submitter1", "actor1").map(Party.assertFromString)),
        endEventSequentialId = 10000L,
      )
    )
    addAndRemoveTxStyle._1.value should equal(
      RawThinCreatedEvent(
        transactionProperties = TransactionProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 8L,
            offset = 162L,
            nodeId = 15,
            workflowId = Some("workflow-id"),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = None,
            traceContext = serializableTraceContext,
            trafficCost = None,
          ),
          transactionHash = None,
        ),
        thinCreatedEventProperties = ThinCreatedEventProperties(
          representativePackageId = Ref.PackageId.assertFromString("representativepackage"),
          filteredAdditionalWitnessParties = Set.empty,
          internalContractId = addAndRemoveTxStyleInternalContractId,
          requestingParties = Some(Set("witness1", "stakeholder1", "submitter1", "actor1")),
          reassignmentCounter = 0L,
          acsDeltaForParticipant = true,
        ),
      )
    )
    addAndRemoveTxStyle._2.value should equal(
      RawArchivedEvent(
        transactionProperties = TransactionProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 9L,
            offset = 163L,
            nodeId = 15,
            workflowId = Some("workflow-id"),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = None,
            traceContext = serializableTraceContext,
            trafficCost = None,
          ),
          transactionHash = None,
        ),
        contractId = hashCid("c1"),
        templateId = Identifier
          .assertFromString("package:pl:ate")
          .toFullIdentifier(PackageName.assertFromString("tem")),
        filteredStakeholderParties = Set("stakeholder1"),
        ledgerEffectiveTime = Timestamp.assertFromLong(100L),
        deactivatedEventSeqId = Some(67),
      )
    )
  }

  it should "fetch correctly the stream contents for acs" in {
    implicit val eq: Equality[RawThinActiveContract] = caseClassArrayEq

    val dbDtos = Vector(
      dtosCreate(event_sequential_id = 1L)(),
      dtosAssign(event_sequential_id = 2L)(),
      dtosConsumingExercise(event_sequential_id = 3L),
      dtosUnassign(event_sequential_id = 4L),
      dtosWitnessedCreate(event_sequential_id = 5L)(),
      dtosWitnessedExercised(event_sequential_id = 6L),
      dtosWitnessedExercised(
        event_sequential_id = 7L,
        consuming = false,
      ),
      dtosAdd(event_sequential_id = 8L, reassignment_counter = 0L)(),
      dtosAdd(event_sequential_id = 9L, reassignment_counter = 345)(),
      dtosRemove(event_sequential_id = 10L, reassignment_counter = 0L),
      dtosRemove(event_sequential_id = 11L, reassignment_counter = 345L),
    ).flatten

    executeSql(backend.parameter.initializeParameters(someIdentityParams))
    executeSql(ingest(dbDtos, _))
    executeSql(
      updateLedgerEnd(offset(10000), 10000L)
    )

    val acs = executeSql(
      backend.event.activeContractBatch(
        eventSequentialIds = 0L to 100L,
        allFilterParties =
          Some(Set("witness1", "stakeholder1", "submitter1", "actor1").map(Party.assertFromString)),
      )
    ).toList

    acs should contain theSameElementsInOrderAs List(
      RawThinActiveContract(
        commonEventProperties = CommonEventProperties(
          eventSequentialId = 1L,
          offset = 10L,
          nodeId = 15,
          workflowId = Some("workflow-id"),
          synchronizerId = someSynchronizerId.toProtoPrimitive,
          recordTime = Timestamp.assertFromLong(100L),
        ),
        thinCreatedEventProperties = ThinCreatedEventProperties(
          representativePackageId = Ref.PackageId.assertFromString("representativepackage"),
          filteredAdditionalWitnessParties = Set.empty,
          internalContractId = 10L,
          requestingParties = Some(Set("witness1", "stakeholder1", "submitter1", "actor1")),
          reassignmentCounter = 0L,
          acsDeltaForParticipant = true,
        ),
      ),
      RawThinActiveContract(
        commonEventProperties = CommonEventProperties(
          eventSequentialId = 2L,
          offset = 10L,
          nodeId = 15,
          workflowId = Some("workflow-id"),
          synchronizerId = someSynchronizerId.toProtoPrimitive,
          recordTime = Timestamp.assertFromLong(100L),
        ),
        thinCreatedEventProperties = ThinCreatedEventProperties(
          representativePackageId = Ref.PackageId.assertFromString("representativepackage"),
          filteredAdditionalWitnessParties = Set.empty,
          internalContractId = 10L,
          requestingParties = Some(Set("witness1", "stakeholder1", "submitter1", "actor1")),
          reassignmentCounter = 345,
          acsDeltaForParticipant = true,
        ),
      ),
      RawThinActiveContract(
        commonEventProperties = CommonEventProperties(
          eventSequentialId = 8L,
          offset = 10L,
          nodeId = 15,
          workflowId = Some("workflow-id"),
          synchronizerId = someSynchronizerId.toProtoPrimitive,
          recordTime = Timestamp.assertFromLong(100L),
        ),
        thinCreatedEventProperties = ThinCreatedEventProperties(
          representativePackageId = Ref.PackageId.assertFromString("representativepackage"),
          filteredAdditionalWitnessParties = Set.empty,
          internalContractId = 10L,
          requestingParties = Some(Set("witness1", "stakeholder1", "submitter1", "actor1")),
          reassignmentCounter = 0L,
          acsDeltaForParticipant = true,
        ),
      ),
      RawThinActiveContract(
        commonEventProperties = CommonEventProperties(
          eventSequentialId = 9L,
          offset = 10L,
          nodeId = 15,
          workflowId = Some("workflow-id"),
          synchronizerId = someSynchronizerId.toProtoPrimitive,
          recordTime = Timestamp.assertFromLong(100L),
        ),
        thinCreatedEventProperties = ThinCreatedEventProperties(
          representativePackageId = Ref.PackageId.assertFromString("representativepackage"),
          filteredAdditionalWitnessParties = Set.empty,
          internalContractId = 10L,
          requestingParties = Some(Set("witness1", "stakeholder1", "submitter1", "actor1")),
          reassignmentCounter = 345L,
          acsDeltaForParticipant = true,
        ),
      ),
    )

    acs.size shouldBe
      executeSql(
        backend.event.fetchEventPayloadsAcsDelta(EventPayloadSourceForUpdatesAcsDelta.Activate)(
          eventSequentialIds = SequentialIdBatch.EventSeqIdRange(0, 100),
          requestingPartiesForTx = None,
          requestingPartiesForReassignment = None,
        )
      ).size
  }

  it should "fetch empty values for optional fields when not defined" in {
    implicit val eq: Equality[RawThinAcsDeltaEvent] = caseClassArrayEq
    implicit val eq2: Equality[RawThinLedgerEffectsEvent] = caseClassArrayEq

    val dbDtos = Vector(
      dtosCreate(
        event_sequential_id = 1L,
        workflow_id = None,
        command_id = None,
        submitters = None,
        external_transaction_hash = None,
        create_key_hash = None,
        traffic_cost = None,
      )(),
      dtosAssign(
        event_sequential_id = 2L,
        workflow_id = None,
        command_id = None,
        submitter = None,
        traffic_cost = None,
      )(),
      dtosConsumingExercise(
        event_sequential_id = 3L,
        workflow_id = None,
        command_id = None,
        submitters = None,
        external_transaction_hash = None,
        deactivated_event_sequential_id = None,
        exercise_choice_interface_id = None,
        exercise_result = None,
        exercise_argument_compression = None,
        exercise_result_compression = None,
        internal_contract_id = None,
        traffic_cost = None,
      ),
      dtosUnassign(
        event_sequential_id = 4L,
        workflow_id = None,
        command_id = None,
        submitter = None,
        deactivated_event_sequential_id = None,
        assignment_exclusivity = None,
        internal_contract_id = None,
        traffic_cost = None,
      ),
      dtosWitnessedCreate(
        event_sequential_id = 5L,
        workflow_id = None,
        command_id = None,
        submitters = None,
        external_transaction_hash = None,
        traffic_cost = None,
      )(),
      dtosWitnessedExercised(
        event_sequential_id = 6L,
        workflow_id = None,
        command_id = None,
        submitters = None,
        external_transaction_hash = None,
        exercise_choice_interface_id = None,
        exercise_result = None,
        exercise_argument_compression = None,
        exercise_result_compression = None,
        internal_contract_id = None,
        traffic_cost = None,
      ),
    ).flatten

    executeSql(backend.parameter.initializeParameters(someIdentityParams))
    executeSql(ingest(dbDtos, _))
    executeSql(
      updateLedgerEnd(offset(10000), 10000L)
    )

    // acs delta with optional fields undefined
    executeSql(
      backend.event.fetchEventPayloadsAcsDelta(EventPayloadSourceForUpdatesAcsDelta.Activate)(
        eventSequentialIds = SequentialIdBatch.EventSeqIdRange(0, 100),
        requestingPartiesForTx = None,
        requestingPartiesForReassignment = None,
      )
    ).toList should contain theSameElementsInOrderAs List(
      RawThinCreatedEvent(
        transactionProperties = TransactionProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 1L,
            offset = 10L,
            nodeId = 15,
            workflowId = None,
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = None,
            traceContext = serializableTraceContext,
            trafficCost = None,
          ),
          transactionHash = None,
        ),
        thinCreatedEventProperties = ThinCreatedEventProperties(
          representativePackageId = Ref.PackageId.assertFromString("representativepackage"),
          filteredAdditionalWitnessParties = Set.empty,
          internalContractId = 10L,
          requestingParties = None,
          reassignmentCounter = 0L,
          acsDeltaForParticipant = true,
        ),
      ),
      RawThinAssignEvent(
        reassignmentProperties = ReassignmentProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 2L,
            offset = 10L,
            nodeId = 15,
            workflowId = None,
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = None,
            traceContext = serializableTraceContext,
            trafficCost = None,
          ),
          reassignmentId = "0012345678",
          submitter = None,
          reassignmentCounter = 345,
        ),
        thinCreatedEventProperties = ThinCreatedEventProperties(
          representativePackageId = Ref.PackageId.assertFromString("representativepackage"),
          filteredAdditionalWitnessParties = Set.empty,
          internalContractId = 10L,
          requestingParties = None,
          reassignmentCounter = 345,
          acsDeltaForParticipant = true,
        ),
        sourceSynchronizerId = someSynchronizerId2.toProtoPrimitive,
      ),
    )

    executeSql(
      backend.event.fetchEventPayloadsAcsDelta(EventPayloadSourceForUpdatesAcsDelta.Deactivate)(
        eventSequentialIds = SequentialIdBatch.EventSeqIdRange(0, 100),
        requestingPartiesForTx = None,
        requestingPartiesForReassignment = None,
      )
    ).toList should contain theSameElementsInOrderAs List(
      RawArchivedEvent(
        transactionProperties = TransactionProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 3L,
            offset = 10L,
            nodeId = 15,
            workflowId = None,
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = None,
            traceContext = serializableTraceContext,
            trafficCost = None,
          ),
          transactionHash = None,
        ),
        contractId = hashCid("c1"),
        templateId = Identifier
          .assertFromString("package:pl:ate")
          .toFullIdentifier(PackageName.assertFromString("tem")),
        filteredStakeholderParties = Set("stakeholder1", "stakeholder2"),
        ledgerEffectiveTime = Timestamp.assertFromLong(123456),
        deactivatedEventSeqId = None,
      ),
      RawUnassignEvent(
        reassignmentProperties = ReassignmentProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 4L,
            offset = 10L,
            nodeId = 15,
            workflowId = None,
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = None,
            traceContext = serializableTraceContext,
            trafficCost = None,
          ),
          reassignmentId = "0012345678",
          submitter = None,
          reassignmentCounter = 345,
        ),
        contractId = hashCid("c1"),
        templateId = Identifier
          .assertFromString("package:pl:ate")
          .toFullIdentifier(PackageName.assertFromString("tem")),
        filteredStakeholderParties = Set("stakeholder1", "stakeholder2"),
        assignmentExclusivity = None,
        targetSynchronizerId = someSynchronizerId2.toProtoPrimitive,
        deactivatedEventSeqId = None,
      ),
    )

    // ledger effects events with optional fields undefined
    executeSql(
      backend.event.fetchEventPayloadsLedgerEffects(
        EventPayloadSourceForUpdatesLedgerEffects.Activate
      )(
        eventSequentialIds = SequentialIdBatch.EventSeqIdRange(0, 100),
        requestingPartiesForTx = None,
        requestingPartiesForReassignment = None,
      )
    ).toList should contain theSameElementsInOrderAs List(
      RawThinCreatedEvent(
        transactionProperties = TransactionProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 1L,
            offset = 10L,
            nodeId = 15,
            workflowId = None,
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = None,
            traceContext = serializableTraceContext,
            trafficCost = None,
          ),
          transactionHash = None,
        ),
        thinCreatedEventProperties = ThinCreatedEventProperties(
          representativePackageId = Ref.PackageId.assertFromString("representativepackage"),
          filteredAdditionalWitnessParties = Set("witness1", "witness2"),
          internalContractId = 10L,
          requestingParties = None,
          reassignmentCounter = 0L,
          acsDeltaForParticipant = true,
        ),
      ),
      RawThinAssignEvent(
        reassignmentProperties = ReassignmentProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 2L,
            offset = 10L,
            nodeId = 15,
            workflowId = None,
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = None,
            traceContext = serializableTraceContext,
            trafficCost = None,
          ),
          reassignmentId = "0012345678",
          submitter = None,
          reassignmentCounter = 345,
        ),
        thinCreatedEventProperties = ThinCreatedEventProperties(
          representativePackageId = Ref.PackageId.assertFromString("representativepackage"),
          filteredAdditionalWitnessParties = Set.empty,
          internalContractId = 10L,
          requestingParties = None,
          reassignmentCounter = 345,
          acsDeltaForParticipant = true,
        ),
        sourceSynchronizerId = someSynchronizerId2.toProtoPrimitive,
      ),
    )

    executeSql(
      backend.event.fetchEventPayloadsLedgerEffects(
        EventPayloadSourceForUpdatesLedgerEffects.Deactivate
      )(
        eventSequentialIds = SequentialIdBatch.EventSeqIdRange(0, 100),
        requestingPartiesForTx = None,
        requestingPartiesForReassignment = None,
      )
    ).toList should contain theSameElementsInOrderAs List(
      RawExercisedEvent(
        transactionProperties = TransactionProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 3L,
            offset = 10L,
            nodeId = 15,
            workflowId = None,
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = None,
            traceContext = serializableTraceContext,
            trafficCost = None,
          ),
          transactionHash = None,
        ),
        contractId = hashCid("c1"),
        templateId = Identifier
          .assertFromString("package:pl:ate")
          .toFullIdentifier(PackageName.assertFromString("tem")),
        exerciseConsuming = true,
        exerciseChoice = ChoiceName.assertFromString("choice"),
        exerciseChoiceInterface = None,
        exerciseArgument = Array(1, 2, 3),
        exerciseArgumentCompression = None,
        exerciseResult = None,
        exerciseResultCompression = None,
        exerciseActors = Set("actor1", "actor2"),
        exerciseLastDescendantNodeId = 3,
        filteredAdditionalWitnessParties = Set("witness1", "witness2"),
        filteredStakeholderParties = Set("stakeholder1", "stakeholder2"),
        ledgerEffectiveTime = Timestamp.assertFromLong(123456),
        acsDeltaForParticipant = true,
        deactivatedEventSeqId = None,
      ),
      RawUnassignEvent(
        reassignmentProperties = ReassignmentProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 4L,
            offset = 10L,
            nodeId = 15,
            workflowId = None,
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = None,
            traceContext = serializableTraceContext,
            trafficCost = None,
          ),
          reassignmentId = "0012345678",
          submitter = None,
          reassignmentCounter = 345,
        ),
        contractId = hashCid("c1"),
        templateId = Identifier
          .assertFromString("package:pl:ate")
          .toFullIdentifier(PackageName.assertFromString("tem")),
        filteredStakeholderParties = Set("stakeholder1", "stakeholder2"),
        assignmentExclusivity = None,
        targetSynchronizerId = someSynchronizerId2.toProtoPrimitive,
        deactivatedEventSeqId = None,
      ),
    )

    executeSql(
      backend.event.fetchEventPayloadsLedgerEffects(
        EventPayloadSourceForUpdatesLedgerEffects.VariousWitnessed
      )(
        eventSequentialIds = SequentialIdBatch.EventSeqIdRange(0, 100),
        requestingPartiesForTx = None,
        requestingPartiesForReassignment = None,
      )
    ).toList should contain theSameElementsInOrderAs List(
      RawThinCreatedEvent(
        transactionProperties = TransactionProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 5L,
            offset = 10L,
            nodeId = 15,
            workflowId = None,
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = None,
            traceContext = serializableTraceContext,
            trafficCost = None,
          ),
          transactionHash = None,
        ),
        thinCreatedEventProperties = ThinCreatedEventProperties(
          representativePackageId = Ref.PackageId.assertFromString("representativepackage"),
          filteredAdditionalWitnessParties = Set("witness1", "witness2"),
          internalContractId = 10L,
          requestingParties = None,
          reassignmentCounter = 0L,
          acsDeltaForParticipant = false,
        ),
      ),
      RawExercisedEvent(
        transactionProperties = TransactionProperties(
          commonEventProperties = CommonEventProperties(
            eventSequentialId = 6L,
            offset = 10L,
            nodeId = 15,
            workflowId = None,
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            recordTime = Timestamp.assertFromLong(100L),
          ),
          commonUpdateProperties = CommonUpdateProperties(
            updateId = TestUpdateId("update").toHexString,
            commandId = None,
            traceContext = serializableTraceContext,
            trafficCost = None,
          ),
          transactionHash = None,
        ),
        contractId = hashCid("c1"),
        templateId = Identifier
          .assertFromString("package:pl:ate")
          .toFullIdentifier(PackageName.assertFromString("tem")),
        exerciseConsuming = true,
        exerciseChoice = ChoiceName.assertFromString("choice"),
        exerciseChoiceInterface = None,
        exerciseArgument = Array(1, 2, 3),
        exerciseArgumentCompression = None,
        exerciseResult = None,
        exerciseResultCompression = None,
        exerciseActors = Set("actor1", "actor2"),
        exerciseLastDescendantNodeId = 3,
        filteredAdditionalWitnessParties = Set("witness1", "witness2"),
        filteredStakeholderParties = Set.empty,
        ledgerEffectiveTime = Timestamp.assertFromLong(123456),
        acsDeltaForParticipant = false,
        deactivatedEventSeqId = None,
      ),
    )

    // active contracts with optional fields undefined
    executeSql(
      backend.event.activeContractBatch(
        eventSequentialIds = 0L to 100L,
        allFilterParties = None,
      )
    ).toList should contain theSameElementsInOrderAs List(
      RawThinActiveContract(
        commonEventProperties = CommonEventProperties(
          eventSequentialId = 1L,
          offset = 10L,
          nodeId = 15,
          workflowId = None,
          synchronizerId = someSynchronizerId.toProtoPrimitive,
          recordTime = Timestamp.assertFromLong(100L),
        ),
        thinCreatedEventProperties = ThinCreatedEventProperties(
          representativePackageId = Ref.PackageId.assertFromString("representativepackage"),
          filteredAdditionalWitnessParties = Set.empty,
          internalContractId = 10L,
          requestingParties = None,
          reassignmentCounter = 0L,
          acsDeltaForParticipant = true,
        ),
      ),
      RawThinActiveContract(
        commonEventProperties = CommonEventProperties(
          eventSequentialId = 2L,
          offset = 10L,
          nodeId = 15,
          workflowId = None,
          synchronizerId = someSynchronizerId.toProtoPrimitive,
          recordTime = Timestamp.assertFromLong(100L),
        ),
        thinCreatedEventProperties = ThinCreatedEventProperties(
          representativePackageId = Ref.PackageId.assertFromString("representativepackage"),
          filteredAdditionalWitnessParties = Set.empty,
          internalContractId = 10L,
          requestingParties = None,
          reassignmentCounter = 345,
          acsDeltaForParticipant = true,
        ),
      ),
    )
  }

  it should "fetch the same events when queried by list of sequential ids" in {
    implicit val eq: Equality[RawThinAcsDeltaEvent] = caseClassArrayEq
    implicit val eq2: Equality[RawThinLedgerEffectsEvent] = caseClassArrayEq

    val dbDtos = Vector(
      dtosCreate(event_sequential_id = 1L)(),
      dtosAssign(event_sequential_id = 2L)(),
      dtosConsumingExercise(event_sequential_id = 3L),
      dtosUnassign(event_sequential_id = 4L),
      dtosWitnessedCreate(event_sequential_id = 5L)(),
      dtosWitnessedExercised(event_sequential_id = 6L),
    ).flatten

    executeSql(backend.parameter.initializeParameters(someIdentityParams))
    executeSql(ingest(dbDtos, _))
    executeSql(
      updateLedgerEnd(offset(10000), 10000L)
    )

    for {
      target <- Seq(
        EventPayloadSourceForUpdatesAcsDelta.Activate,
        EventPayloadSourceForUpdatesAcsDelta.Deactivate,
      )
    } yield withClue(s"Failed for target: $target") {

      val range = executeSql(
        backend.event.fetchEventPayloadsAcsDelta(target)(
          eventSequentialIds = SequentialIdBatch.EventSeqIdRange(0, 100),
          requestingPartiesForTx = None,
          requestingPartiesForReassignment = None,
        )
      ).toList

      val list = executeSql(
        backend.event.fetchEventPayloadsAcsDelta(target)(
          eventSequentialIds = SequentialIdBatch.Ids((0L to 100L).toList),
          requestingPartiesForTx = None,
          requestingPartiesForReassignment = None,
        )
      ).toList

      range should contain theSameElementsInOrderAs list
      range.size shouldBe list.size
    }

    for {
      target <- Seq(
        EventPayloadSourceForUpdatesLedgerEffects.Activate,
        EventPayloadSourceForUpdatesLedgerEffects.Deactivate,
        EventPayloadSourceForUpdatesLedgerEffects.VariousWitnessed,
      )
    } yield withClue(s"Failed for target: $target") {

      val range = executeSql(
        backend.event.fetchEventPayloadsLedgerEffects(target)(
          eventSequentialIds = SequentialIdBatch.EventSeqIdRange(0, 100),
          requestingPartiesForTx = None,
          requestingPartiesForReassignment = None,
        )
      ).toList

      val list = executeSql(
        backend.event.fetchEventPayloadsLedgerEffects(target)(
          eventSequentialIds = SequentialIdBatch.Ids((0L to 100L).toList),
          requestingPartiesForTx = None,
          requestingPartiesForReassignment = None,
        )
      ).toList

      range should contain theSameElementsInOrderAs list
      range.size shouldBe list.size
    }
  }

  behavior of "incomplete lookup related event_sequential_id lookup queries"

  it should "return the correct sequence of event sequential IDs" in {
    val synchronizerId1 = SynchronizerId.tryFromString("x::synchronizer1")
    val synchronizerId2 = SynchronizerId.tryFromString("x::synchronizer2")
    val synchronizerId3 = SynchronizerId.tryFromString("x::synchronizer3")
    val synchronizerId4 = SynchronizerId.tryFromString("x::synchronizer4")

    val dbDtos = Vector(
      dtosCreate(
        event_offset = 1,
        event_sequential_id = 1L,
        internal_contract_id = 1,
        synchronizer_id = synchronizerId1,
      )(),
      dtosCreate(
        event_offset = 2,
        event_sequential_id = 2L,
        internal_contract_id = 2,
        synchronizer_id = synchronizerId1,
      )(),
      dtosConsumingExercise(
        event_offset = 3,
        event_sequential_id = 3L,
        internal_contract_id = Some(2L),
        synchronizer_id = synchronizerId2,
      ),
      dtosUnassign(
        event_offset = 4,
        event_sequential_id = 4L,
        internal_contract_id = Some(2L),
        synchronizer_id = synchronizerId2,
        target_synchronizer_id = synchronizerId1,
      ),
      dtosAssign(
        event_offset = 5,
        event_sequential_id = 5L,
        internal_contract_id = 2L,
        source_synchronizer_id = synchronizerId2,
        synchronizer_id = synchronizerId1,
      )(),
      dtosAssign(
        event_offset = 6,
        event_sequential_id = 6L,
        internal_contract_id = 2L,
        source_synchronizer_id = synchronizerId3,
        synchronizer_id = synchronizerId4,
      )(),
      dtosConsumingExercise(
        event_offset = 10,
        event_sequential_id = 10L,
        internal_contract_id = Some(2L),
        synchronizer_id = synchronizerId1,
      ),
      dtosUnassign(
        event_offset = 11,
        event_sequential_id = 11L,
        internal_contract_id = Some(1L),
        synchronizer_id = synchronizerId1,
      ),
      dtosUnassign(
        event_offset = 12,
        event_sequential_id = 12L,
        internal_contract_id = Some(1L),
        target_synchronizer_id = synchronizerId2,
      ),
      dtosAssign(
        event_offset = 13,
        event_sequential_id = 13L,
        internal_contract_id = 2L,
        synchronizer_id = synchronizerId2,
      )(),
      dtosUnassign(
        event_offset = 14,
        event_sequential_id = 14L,
        internal_contract_id = Some(2L),
        synchronizer_id = synchronizerId2,
      ),
      dtosAssign(
        event_offset = 15,
        event_sequential_id = 15L,
        internal_contract_id = 2L,
        synchronizer_id = synchronizerId2,
      )(),
      dtosCreate(
        event_offset = 16,
        event_sequential_id = 16L,
        internal_contract_id = 3,
        synchronizer_id = synchronizerId4,
      )(),
    ).flatten

    executeSql(backend.parameter.initializeParameters(someIdentityParams))
    executeSql(ingest(dbDtos, _))
    executeSql(updateLedgerEnd(offset(16), 16L))

    executeSql(
      backend.event.lookupActivationSequentialIdByOffset(
        List(
          1L,
          5L,
          6L,
          7L,
        )
      )
    ) shouldBe Vector(
      1L, // this is actually a Create, but it is fine as the payload query is filtered to assign and it is invalid for create and assign to mix on one offset
      5L,
      6L,
    )
    executeSql(
      backend.event.lookupDeactivationSequentialIdByOffset(
        List(
          1L, 4L, 6L, 7L, 11L,
        )
      )
    ) shouldBe Vector(4L, 11L)
  }

  behavior of "addActivationsToAchs"
  private val signatory = Ref.Party.assertFromString("signatory")

  it should "add activations to ACHS respecting the limits" in {
    val dtos: Vector[DbDto] = (1L to 5L).zipWithIndex
      .map { case (id, index) =>
        dtosCreate(
          event_offset = index + 1L,
          event_sequential_id = index + 1L,
          internal_contract_id = id,
        )(
          stakeholders = Set(signatory),
          template_id = someTemplateId,
        )
      }
      .toVector
      .flatten

    executeSql(backend.parameter.initializeParameters(someIdentityParams))
    executeSql(ingest(dtos, _))

    executeSql(
      backend.event
        .addActivationsToAchs(
          AchsAddActivationsParams(
            EventSeqIdRange(startInclusive = 2L, endInclusive = 3L),
            activeAt = 1000L,
          )
        )
    )

    val achs = executeSql(
      backend.event.updateStreamingQueries
        .fetchAchsIds(
          templatePartyFilter =
            DecomposedTemplatePartyFilter(party = Some(signatory), templateId = None),
          activeAtEventSeqId = 1000L,
        )
        .fetchPage(_)(
          PaginatingAsyncStream.PaginationFromTo
            .ascending(EventSeqIdRange(startInclusive = 1L, endInclusive = 1000L))
        )
    )

    achs shouldBe Vector(2L, 3L)
  }

  private val dtos: Vector[DbDto] = Vector(
    dtosCreate(
      event_offset = 1L,
      event_sequential_id = 1L,
    )(
      stakeholders = Set(signatory),
      template_id = someTemplateId,
    ),
    dtosAssign(
      event_offset = 2L,
      event_sequential_id = 2L,
      synchronizer_id = someSynchronizerId2,
    )(
      stakeholders = Set(signatory),
      template_id = someTemplateId,
    ),
    dtosUnassign(
      event_offset = 3L,
      event_sequential_id = 3L,
      deactivated_event_sequential_id = Some(1L),
      stakeholders = Set(signatory),
      template_id = someTemplateId,
    ),
    dtosConsumingExercise(
      event_offset = 4L,
      event_sequential_id = 4L,
      deactivated_event_sequential_id = Some(2L),
      stakeholders = Set(signatory),
      template_id = someTemplateId,
    ),
  ).flatten

  it should "correctly handle deactivated contracts (when activeAt is at ledger end)" in {
    executeSql(backend.parameter.initializeParameters(someIdentityParams))
    executeSql(ingest(dtos, _))
    executeSql(
      backend.event
        .addActivationsToAchs(
          AchsAddActivationsParams(
            range = EventSeqIdRange(startInclusive = 1L, endInclusive = 2L),
            activeAt = 2L,
          )
        )
    )
    executeSql(
      updateLedgerEnd(offset(4), 4L)
    )

    val achsActiveAt2 = executeSql(
      backend.event.updateStreamingQueries
        .fetchAchsIds(
          templatePartyFilter =
            DecomposedTemplatePartyFilter(party = Some(signatory), templateId = None),
          activeAtEventSeqId = 0L, // disable inactive filtration to see the complete ACHS
        )
        .fetchPage(_)(
          PaginatingAsyncStream.PaginationFromTo
            .ascending(EventSeqIdRange(startInclusive = 1L, endInclusive = 1000L))
        )
    )

    achsActiveAt2 shouldBe Vector(1L, 2L)

  }

  it should "correctly handle deactivated contracts (when activeAt contains a deactivation)" in {

    executeSql(backend.parameter.initializeParameters(someIdentityParams))
    executeSql(ingest(dtos, _))
    executeSql(
      backend.event
        .addActivationsToAchs(
          AchsAddActivationsParams(
            range = EventSeqIdRange(startInclusive = 1L, endInclusive = 3L),
            activeAt = 3L,
          )
        )
    )

    val achsActiveAt3 = executeSql(
      backend.event.updateStreamingQueries
        .fetchAchsIds(
          templatePartyFilter =
            DecomposedTemplatePartyFilter(party = Some(signatory), templateId = None),
          activeAtEventSeqId = 0L, // disable inactive filtration to see the complete ACHS
        )
        .fetchPage(_)(
          PaginatingAsyncStream.PaginationFromTo
            .ascending(EventSeqIdRange(startInclusive = 1L, endInclusive = 1000L))
        )
    )

    achsActiveAt3 shouldBe Vector(2L)
  }

  it should "correctly handle deactivated contracts (when activeAt contains a deactivation for all activations)" in {

    executeSql(backend.parameter.initializeParameters(someIdentityParams))
    executeSql(ingest(dtos, _))
    executeSql(
      backend.event
        .addActivationsToAchs(
          AchsAddActivationsParams(
            range = EventSeqIdRange(startInclusive = 1L, endInclusive = 3L),
            activeAt = 4L,
          )
        )
    )
    executeSql(
      updateLedgerEnd(offset(4), 4L)
    )

    val achsActiveAt4 = executeSql(
      backend.event.updateStreamingQueries
        .fetchAchsIds(
          templatePartyFilter =
            DecomposedTemplatePartyFilter(party = Some(signatory), templateId = None),
          activeAtEventSeqId = 0L, // disable inactive filtration to see the complete ACHS
        )
        .fetchPage(_)(
          PaginatingAsyncStream.PaginationFromTo
            .ascending(EventSeqIdRange(startInclusive = 1L, endInclusive = 1000L))
        )
    )

    achsActiveAt4 shouldBe empty
  }

  behavior of "removeActivationsFromAchs"

  it should "correctly remove deactivated contracts" in {
    val signatory = Ref.Party.assertFromString("signatory")

    val activations = Vector(1L, 2L, 4L, 6L, 7L, 8L, 10L).map { i =>
      dtosCreate(
        event_offset = i,
        event_sequential_id = i,
      )(
        stakeholders = Set(signatory),
        template_id = someTemplateId,
      )
    }

    // deactivations: at 3 deactivates 2, at 5 deactivates 1, at 9 deactivates 4
    val deactivations = Vector(3L -> 2L, 5L -> 1L, 9L -> 4L).map { case (i, deactivatedId) =>
      dtosConsumingExercise(
        event_offset = i,
        event_sequential_id = i,
        deactivated_event_sequential_id = Some(deactivatedId),
      )
    }

    val dtos: Vector[DbDto] = (activations ++ deactivations).flatten

    executeSql(backend.parameter.initializeParameters(someIdentityParams))
    executeSql(ingest(dtos, _))
    executeSql(
      backend.event
        .addActivationsToAchs(
          AchsAddActivationsParams(
            range = EventSeqIdRange(startInclusive = 1L, endInclusive = 4L),
            activeAt = 4L,
          )
        )
    )
    executeSql(
      updateLedgerEnd(offset(4), 4L)
    )

    val achs = executeSql(
      backend.event.updateStreamingQueries
        .fetchAchsIds(
          templatePartyFilter =
            DecomposedTemplatePartyFilter(party = Some(signatory), templateId = None),
          activeAtEventSeqId = 0L, // disable inactive filtration to see the complete ACHS
        )
        .fetchPage(_)(
          PaginatingAsyncStream.PaginationFromTo
            .ascending(EventSeqIdRange(startInclusive = 1L, endInclusive = 1000L))
        )
    )

    achs shouldBe Vector(1L, 4L)

    executeSql(
      backend.event
        .removeDeactivatedFromAchs(
          EventSeqIdRange(startInclusive = 5L, endInclusive = 8L)
        )
    )
    val achsAfter = executeSql(
      backend.event.updateStreamingQueries
        .fetchAchsIds(
          templatePartyFilter =
            DecomposedTemplatePartyFilter(party = Some(signatory), templateId = None),
          activeAtEventSeqId = 0L, // disable inactive filtration to see the complete ACHS
        )
        .fetchPage(_)(
          PaginatingAsyncStream.PaginationFromTo
            .ascending(EventSeqIdRange(startInclusive = 1L, endInclusive = 1000L))
        )
    )

    achsAfter shouldBe Vector(4L)
  }

  behavior of "fetchAchsIds"

  it should "correctly filter deactivated contracts from ACHS with varying activeAtEventSeqId" in {

    executeSql(backend.parameter.initializeParameters(someIdentityParams))
    executeSql(ingest(dtos, _))
    executeSql(
      backend.event
        .addActivationsToAchs(
          AchsAddActivationsParams(
            range = EventSeqIdRange(startInclusive = 1L, endInclusive = 2L),
            activeAt = 2L,
          )
        )
    )
    executeSql(
      updateLedgerEnd(offset(4), 4L)
    )

    def fetchAchs(activeAtEventSeqId: Long): Vector[Long] =
      executeSql(
        backend.event.updateStreamingQueries
          .fetchAchsIds(
            templatePartyFilter =
              DecomposedTemplatePartyFilter(party = Some(signatory), templateId = None),
            activeAtEventSeqId = activeAtEventSeqId,
          )
          .fetchPage(_)(
            PaginatingAsyncStream.PaginationFromTo
              .ascending(EventSeqIdRange(startInclusive = 1L, endInclusive = 1000L))
          )
      )

    fetchAchs(0L) shouldBe Vector(1L, 2L)
    fetchAchs(2L) shouldBe Vector(1L, 2L)
    fetchAchs(3L) shouldBe Vector(2L)
    fetchAchs(4L) shouldBe empty
  }

  behavior of "AchsValidatingIdFilterPageQuery (fetchAchsIdFilterPageQuery)"

  private def withAchsData(test: => Unit): Unit = {
    val achsDtos: Vector[DbDto] = (1L to 5L)
      .map { i =>
        dtosCreate(
          event_offset = i,
          event_sequential_id = i,
          internal_contract_id = i,
          notPersistedContractId = hashCid(s"#achs-$i"),
        )(
          stakeholders = Set(signatory),
          template_id = someTemplateId,
        )
      }
      .toVector
      .flatten

    executeSql(backend.parameter.initializeParameters(someIdentityParams))
    executeSql(ingest(achsDtos, _))
    executeSql(updateLedgerEnd(offset(5), 5L))
    executeSql(
      backend.event
        .addActivationsToAchs(
          AchsAddActivationsParams(
            range = EventSeqIdRange(startInclusive = 1L, endInclusive = 5L),
            activeAt = 1000L,
          )
        )
    )
    test
  }

  private def toggle(flag: AtomicReference[Boolean]): Boolean =
    flag.updateAndGet(x => !x)

  it should "fetchPage: return empty when achsIsValid is false from the beginning" in withAchsData {
    val underlying = backend.event.updateStreamingQueries
      .fetchAchsIds(
        templatePartyFilter =
          DecomposedTemplatePartyFilter(party = Some(signatory), templateId = None),
        activeAtEventSeqId = 0L,
      )
    val wrapped = new ACSReader.AchsValidatingIdFilterPageQuery(
      achsQuery = underlying,
      achsIsValid = () => false,
      getLastPopulated = () => 500L,
    )
    executeSql(
      wrapped.fetchPage(_)(
        PaginationFromTo.ascending(EventSeqIdRange(startInclusive = 1L, endInclusive = 1000L))
      )
    ) shouldBe empty
  }

  it should "fetchPage: delegate to underlying when achsIsValid is true" in withAchsData {
    val underlying = backend.event.updateStreamingQueries
      .fetchAchsIds(
        templatePartyFilter =
          DecomposedTemplatePartyFilter(party = Some(signatory), templateId = None),
        activeAtEventSeqId = 0L,
      )
    val wrapped = new ACSReader.AchsValidatingIdFilterPageQuery(
      achsQuery = underlying,
      achsIsValid = () => true,
      getLastPopulated = () => 500L,
    )
    executeSql(
      wrapped.fetchPage(_)(
        PaginationFromTo.ascending(EventSeqIdRange(startInclusive = 1L, endInclusive = 1000L))
      )
    ) shouldBe Vector(1L, 2L, 3L, 4L, 5L)
  }

  it should "fetchPageBounds: return None when achsIsValid is false from the beginning" in withAchsData {
    val underlying = backend.event.updateStreamingQueries
      .fetchAchsIds(
        templatePartyFilter =
          DecomposedTemplatePartyFilter(party = Some(signatory), templateId = None),
        activeAtEventSeqId = 0L,
      )
    val wrapped = new ACSReader.AchsValidatingIdFilterPageQuery(
      achsQuery = underlying,
      achsIsValid = () => false,
      getLastPopulated = () => 500L,
    )
    val input = PaginationInput(PaginationFromTo.ascending(EventSeqIdRange(1L, 1000L)), limit = 100)
    executeSql(wrapped.fetchPageBounds(_)(input)) shouldBe None
  }

  it should "fetchPageBounds: return None when the range starts after lastPopulated" in withAchsData {
    val underlying = backend.event.updateStreamingQueries
      .fetchAchsIds(
        templatePartyFilter =
          DecomposedTemplatePartyFilter(party = Some(signatory), templateId = None),
        activeAtEventSeqId = 0L,
      )
    val wrapped = new ACSReader.AchsValidatingIdFilterPageQuery(
      achsQuery = underlying,
      achsIsValid = () => true,
      getLastPopulated = () => 3L,
    )
    val input = PaginationInput(PaginationFromTo.ascending(EventSeqIdRange(4L, 1000L)), limit = 100)
    executeSql(wrapped.fetchPageBounds(_)(input)) shouldBe None
  }

  it should "fetchPageBounds: on last page, pin result toInclusive to lastPopulated" in withAchsData {
    val lastPopulated = 10L
    val underlying = backend.event.updateStreamingQueries
      .fetchAchsIds(
        templatePartyFilter =
          DecomposedTemplatePartyFilter(party = Some(signatory), templateId = None),
        activeAtEventSeqId = 0L,
      )
    val wrapped = new ACSReader.AchsValidatingIdFilterPageQuery(
      achsQuery = underlying,
      achsIsValid = () => true,
      getLastPopulated = () => lastPopulated,
    )
    // limit=100 means all 5 entries fit in one page => last page
    val input = PaginationInput(PaginationFromTo.ascending(EventSeqIdRange(1L, 1000L)), limit = 100)
    val result = executeSql(wrapped.fetchPageBounds(_)(input))

    result shouldBe defined
    result.value.lastPage shouldBe true
    // Last page pins toInclusive to lastPopulated
    result.value.fromTo.eventSeqIdRange.endInclusive shouldBe lastPopulated
  }

  it should "fetchPageBounds: on non-last page, do not pin result toInclusive to lastPopulated" in withAchsData {
    val lastPopulated = 10L
    val underlying = backend.event.updateStreamingQueries
      .fetchAchsIds(
        templatePartyFilter =
          DecomposedTemplatePartyFilter(party = Some(signatory), templateId = None),
        activeAtEventSeqId = 0L,
      )
    val wrapped = new ACSReader.AchsValidatingIdFilterPageQuery(
      achsQuery = underlying,
      achsIsValid = () => true,
      getLastPopulated = () => lastPopulated,
    )
    val input = PaginationInput(PaginationFromTo.ascending(EventSeqIdRange(1L, 1000L)), limit = 1)
    val result = executeSql(wrapped.fetchPageBounds(_)(input))

    result shouldBe defined
    result.value.lastPage shouldBe false
    // Non-last page should NOT have toInclusive pinned to lastPopulated
    result.value.fromTo.eventSeqIdRange.endInclusive should not be lastPopulated
  }

  it should "fetchPageBounds: become invalid mid-flight (valid on first call, invalid on second)" in withAchsData {
    val valid = new AtomicReference[Boolean](true)
    val underlying = backend.event.updateStreamingQueries
      .fetchAchsIds(
        templatePartyFilter =
          DecomposedTemplatePartyFilter(party = Some(signatory), templateId = None),
        activeAtEventSeqId = 0L,
      )
    val wrapped = new ACSReader.AchsValidatingIdFilterPageQuery(
      achsQuery = underlying,
      achsIsValid = () => valid.get(),
      getLastPopulated = () => 500L,
    )
    val input = PaginationInput(PaginationFromTo.ascending(EventSeqIdRange(1L, 1000L)), limit = 100)

    // First call: valid
    executeSql(wrapped.fetchPageBounds(_)(input)) shouldBe defined

    // Invalidate mid-flight
    toggle(valid) shouldBe false

    // Second call: should return None
    executeSql(wrapped.fetchPageBounds(_)(input)) shouldBe None
  }

  behavior of "deleting and cleaning ACHS data"

  def queryFullAchs: Seq[Long] = {
    val underlying = backend.event.updateStreamingQueries
      .fetchAchsIds(
        templatePartyFilter =
          DecomposedTemplatePartyFilter(party = Some(signatory), templateId = None),
        activeAtEventSeqId = 0L,
      )
    val wrapped = new ACSReader.AchsValidatingIdFilterPageQuery(
      achsQuery = underlying,
      achsIsValid = () => true,
      getLastPopulated = () => 500L,
    )
    executeSql(
      wrapped.fetchPage(_)(
        PaginationFromTo.ascending(EventSeqIdRange(startInclusive = 1L, endInclusive = 1000L))
      )
    )
  }

  it should "delete ACHS entries from exclusive - in the middle" in withAchsData {
    executeSql(
      backend.event.deletePartiallyIngestedAchsData(3L)
    )
    queryFullAchs shouldBe Vector(1L, 2L, 3L)
  }

  it should "delete ACHS entries from exclusive - from the start" in withAchsData {
    executeSql(
      backend.event.deletePartiallyIngestedAchsData(1L)
    )
    queryFullAchs shouldBe Vector(1L)
  }

  it should "delete ACHS entries from exclusive - after the end" in withAchsData {
    executeSql(
      backend.event.deletePartiallyIngestedAchsData(5L)
    )
    queryFullAchs shouldBe Vector(1L, 2L, 3L, 4L, 5L)
  }

  it should "wipe the complete ACHS" in withAchsData {
    executeSql { c =>
      c.setAutoCommit(false)
      backend.parameter.clearAchsStateAndData()(c, implicitly)
      c.setAutoCommit(true)
    }
    queryFullAchs shouldBe Vector()
  }

  behavior of "convertng record time to offset"

  it should "return offset for exact record time of the command completion" in {
    val dtos = Vector(
      dtoCompletion(offset(2L), recordTime = Timestamp.Epoch.add(Duration.ofSeconds(1))),
      dtoCompletion(offset(4L), recordTime = Timestamp.Epoch.add(Duration.ofSeconds(3))),
      dtoCompletion(offset(5L), recordTime = Timestamp.Epoch.add(Duration.ofSeconds(5))),
    )

    executeSql { conn =>
      backend.parameter.initializeParameters(someIdentityParams)(conn)
      ingest(dtos, conn)
      updateLedgerEnd(offset(5L), 60L)(conn)
    }

    executeSql(
      backend.event.lastSynchronizerOffsetBeforeOrFirstAtRecordTime(
        someSynchronizerId,
        Timestamp.Epoch.add(Duration.ofSeconds(1)),
      )
    ) shouldBe None
    executeSql(
      backend.event.lastSynchronizerOffsetBeforeOrFirstAtRecordTime(
        someSynchronizerId,
        Timestamp.Epoch.add(Duration.ofSeconds(3)),
      )
    ) shouldBe Some(offset(4L))
    executeSql(
      backend.event.lastSynchronizerOffsetBeforeOrFirstAtRecordTime(
        someSynchronizerId,
        Timestamp.Epoch.add(Duration.ofSeconds(5)),
      )
    ) shouldBe Some(offset(5L))
  }

  it should "return offset for a record time after of the command completion" in {
    val dtos = Vector(
      dtoCompletion(offset(2L), recordTime = Timestamp.Epoch.add(Duration.ofSeconds(1))),
      dtoCompletion(offset(4L), recordTime = Timestamp.Epoch.add(Duration.ofSeconds(3))),
      dtoCompletion(offset(5L), recordTime = Timestamp.Epoch.add(Duration.ofSeconds(5))),
    )

    executeSql { conn =>
      backend.parameter.initializeParameters(someIdentityParams)(conn)
      ingest(dtos, conn)
      updateLedgerEnd(offset(5L), 60L)(conn)
    }

    executeSql(
      backend.event.lastSynchronizerOffsetBeforeOrFirstAtRecordTime(
        someSynchronizerId,
        Timestamp.Epoch.add(Duration.ofSeconds(2)),
      )
    ) shouldBe Some(offset(2L))
    executeSql(
      backend.event.lastSynchronizerOffsetBeforeOrFirstAtRecordTime(
        someSynchronizerId,
        Timestamp.Epoch.add(Duration.ofSeconds(4)),
      )
    ) shouldBe Some(offset(4L))
    executeSql(
      backend.event.lastSynchronizerOffsetBeforeOrFirstAtRecordTime(
        someSynchronizerId,
        Timestamp.Epoch.add(Duration.ofSeconds(6)),
      )
    ) shouldBe Some(offset(5L))
  }

  it should "return none for a record time before the first command completion for a synchronzier" in {
    val dtos = Vector(
      dtoCompletion(offset(2L), recordTime = Timestamp.Epoch.add(Duration.ofSeconds(10))),
      dtoCompletion(offset(4L), recordTime = Timestamp.Epoch.add(Duration.ofSeconds(13))),
      dtoCompletion(
        offset(5L),
        recordTime = Timestamp.Epoch.add(Duration.ofSeconds(2)),
        synchronizerId = someSynchronizerId2,
      ),
    )

    executeSql { conn =>
      backend.parameter.initializeParameters(someIdentityParams)(conn)
      ingest(dtos, conn)
      updateLedgerEnd(offset(5L), 60L)(conn)
    }

    executeSql(
      backend.event.lastSynchronizerOffsetBeforeOrFirstAtRecordTime(
        someSynchronizerId,
        Timestamp.Epoch.add(Duration.ofSeconds(2)),
      )
    ) shouldBe None
  }

  it should "return offset for exact record time of the transaction metadata" in {
    val dtos = Vector(
      dtoTransactionMeta(
        offset = offset(2L),
        event_sequential_id_first = 10L,
        event_sequential_id_last = 20L,
        recordTime = Timestamp.Epoch.add(Duration.ofSeconds(1)),
      ),
      dtoTransactionMeta(
        offset = offset(4L),
        event_sequential_id_first = 30L,
        event_sequential_id_last = 40L,
        recordTime = Timestamp.Epoch.add(Duration.ofSeconds(3)),
      ),
      dtoTransactionMeta(
        offset = offset(5L),
        event_sequential_id_first = 50L,
        event_sequential_id_last = 60L,
        recordTime = Timestamp.Epoch.add(Duration.ofSeconds(5)),
      ),
    )

    executeSql { conn =>
      backend.parameter.initializeParameters(someIdentityParams)(conn)
      ingest(dtos, conn)
      updateLedgerEnd(offset(5L), 60L)(conn)
    }

    executeSql(
      backend.event.lastSynchronizerOffsetBeforeOrFirstAtRecordTime(
        someSynchronizerId,
        Timestamp.Epoch.add(Duration.ofSeconds(1)),
      )
    ) shouldBe None
    executeSql(
      backend.event.lastSynchronizerOffsetBeforeOrFirstAtRecordTime(
        someSynchronizerId,
        Timestamp.Epoch.add(Duration.ofSeconds(3)),
      )
    ) shouldBe Some(offset(4L))
    executeSql(
      backend.event.lastSynchronizerOffsetBeforeOrFirstAtRecordTime(
        someSynchronizerId,
        Timestamp.Epoch.add(Duration.ofSeconds(5)),
      )
    ) shouldBe Some(offset(5L))
  }

  it should "return offset for a record time after of the transaction metadata" in {
    val dtos = Vector(
      dtoTransactionMeta(
        offset = offset(2L),
        event_sequential_id_first = 10L,
        event_sequential_id_last = 20L,
        recordTime = Timestamp.Epoch.add(Duration.ofSeconds(1)),
      ),
      dtoTransactionMeta(
        offset = offset(4L),
        event_sequential_id_first = 30L,
        event_sequential_id_last = 40L,
        recordTime = Timestamp.Epoch.add(Duration.ofSeconds(3)),
      ),
      dtoTransactionMeta(
        offset = offset(5L),
        event_sequential_id_first = 50L,
        event_sequential_id_last = 60L,
        recordTime = Timestamp.Epoch.add(Duration.ofSeconds(5)),
      ),
    )

    executeSql { conn =>
      backend.parameter.initializeParameters(someIdentityParams)(conn)
      ingest(dtos, conn)
      updateLedgerEnd(offset(5L), 60L)(conn)
    }

    executeSql(
      backend.event.lastSynchronizerOffsetBeforeOrFirstAtRecordTime(
        someSynchronizerId,
        Timestamp.Epoch.add(Duration.ofSeconds(2)),
      )
    ) shouldBe Some(offset(2L))
    executeSql(
      backend.event.lastSynchronizerOffsetBeforeOrFirstAtRecordTime(
        someSynchronizerId,
        Timestamp.Epoch.add(Duration.ofSeconds(4)),
      )
    ) shouldBe Some(offset(4L))
    executeSql(
      backend.event.lastSynchronizerOffsetBeforeOrFirstAtRecordTime(
        someSynchronizerId,
        Timestamp.Epoch.add(Duration.ofSeconds(6)),
      )
    ) shouldBe Some(offset(5L))
  }

  it should "return none for a record time before the first transaction metadata for a synchronzier" in {
    val dtos = Vector(
      dtoTransactionMeta(
        offset = offset(2L),
        event_sequential_id_first = 10L,
        event_sequential_id_last = 20L,
        recordTime = Timestamp.Epoch.add(Duration.ofSeconds(10)),
      ),
      dtoTransactionMeta(
        offset = offset(4L),
        event_sequential_id_first = 10L,
        event_sequential_id_last = 20L,
        recordTime = Timestamp.Epoch.add(Duration.ofSeconds(13)),
      ),
      dtoTransactionMeta(
        offset = offset(5L),
        event_sequential_id_first = 10L,
        event_sequential_id_last = 20L,
        recordTime = Timestamp.Epoch.add(Duration.ofSeconds(2)),
        synchronizerId = someSynchronizerId2,
      ),
    )

    executeSql { conn =>
      backend.parameter.initializeParameters(someIdentityParams)(conn)
      ingest(dtos, conn)
      updateLedgerEnd(offset(5L), 60L)(conn)
    }

    executeSql(
      backend.event.lastSynchronizerOffsetBeforeOrFirstAtRecordTime(
        someSynchronizerId,
        Timestamp.Epoch.add(Duration.ofSeconds(2)),
      )
    ) shouldBe None
  }

  it should "return smaller of two offsets for exact record time in transaction metadata for a synchronzier" in {
    val dtos = Vector(
      dtoTransactionMeta(
        offset = offset(2L),
        event_sequential_id_first = 10L,
        event_sequential_id_last = 20L,
        recordTime = Timestamp.Epoch.add(Duration.ofSeconds(10)),
      ),
      dtoTransactionMeta(
        offset = offset(4L),
        event_sequential_id_first = 10L,
        event_sequential_id_last = 20L,
        recordTime = Timestamp.Epoch.add(Duration.ofSeconds(13)),
      ),
      dtoTransactionMeta(
        offset = offset(5L),
        event_sequential_id_first = 10L,
        event_sequential_id_last = 20L,
        recordTime = Timestamp.Epoch.add(Duration.ofSeconds(13)),
        synchronizerId = someSynchronizerId,
      ),
      dtoTransactionMeta(
        offset = offset(5L),
        event_sequential_id_first = 10L,
        event_sequential_id_last = 20L,
        recordTime = Timestamp.Epoch.add(Duration.ofSeconds(20)),
        synchronizerId = someSynchronizerId,
      ),
    )

    executeSql { conn =>
      backend.parameter.initializeParameters(someIdentityParams)(conn)
      ingest(dtos, conn)
      updateLedgerEnd(offset(5L), 60L)(conn)
    }

    executeSql(
      backend.event.lastSynchronizerOffsetBeforeOrFirstAtRecordTime(
        someSynchronizerId,
        Timestamp.Epoch.add(Duration.ofSeconds(13)),
      )
    ) shouldBe Some(offset(4L))
  }

  it should "return larger of two offsets for record time before in transaction metadata for a synchronzier" in {
    val dtos = Vector(
      dtoTransactionMeta(
        offset = offset(2L),
        event_sequential_id_first = 10L,
        event_sequential_id_last = 20L,
        recordTime = Timestamp.Epoch.add(Duration.ofSeconds(10)),
      ),
      dtoTransactionMeta(
        offset = offset(4L),
        event_sequential_id_first = 10L,
        event_sequential_id_last = 20L,
        recordTime = Timestamp.Epoch.add(Duration.ofSeconds(13)),
      ),
      dtoTransactionMeta(
        offset = offset(5L),
        event_sequential_id_first = 10L,
        event_sequential_id_last = 20L,
        recordTime = Timestamp.Epoch.add(Duration.ofSeconds(13)),
        synchronizerId = someSynchronizerId,
      ),
      dtoTransactionMeta(
        offset = offset(5L),
        event_sequential_id_first = 10L,
        event_sequential_id_last = 20L,
        recordTime = Timestamp.Epoch.add(Duration.ofSeconds(20)),
        synchronizerId = someSynchronizerId,
      ),
    )

    executeSql { conn =>
      backend.parameter.initializeParameters(someIdentityParams)(conn)
      ingest(dtos, conn)
      updateLedgerEnd(offset(5L), 60L)(conn)
    }

    executeSql(
      backend.event.lastSynchronizerOffsetBeforeOrFirstAtRecordTime(
        someSynchronizerId,
        Timestamp.Epoch.add(Duration.ofSeconds(14)),
      )
    ) shouldBe Some(offset(5L))
  }

  it should "return smaller of two offsets for exact record time when one entry is transaction meta and another command completion" in {
    val dtos = Vector(
      dtoTransactionMeta(
        offset = offset(2L),
        event_sequential_id_first = 10L,
        event_sequential_id_last = 20L,
        recordTime = Timestamp.Epoch.add(Duration.ofSeconds(10)),
      ),
      dtoCompletion(
        offset = offset(4L),
        recordTime = Timestamp.Epoch.add(Duration.ofSeconds(13)),
      ),
      dtoTransactionMeta(
        offset = offset(5L),
        event_sequential_id_first = 10L,
        event_sequential_id_last = 20L,
        recordTime = Timestamp.Epoch.add(Duration.ofSeconds(13)),
        synchronizerId = someSynchronizerId,
      ),
    )

    executeSql { conn =>
      backend.parameter.initializeParameters(someIdentityParams)(conn)
      ingest(dtos, conn)
      updateLedgerEnd(offset(5L), 60L)(conn)
    }

    executeSql(
      backend.event.lastSynchronizerOffsetBeforeOrFirstAtRecordTime(
        someSynchronizerId,
        Timestamp.Epoch.add(Duration.ofSeconds(13)),
      )
    ) shouldBe Some(offset(4L))
  }

  it should "return larger of three offsets for record time before when the first on is transaction meta, second on command completion and the last is transaction meta" in {
    val dtos = Vector(
      dtoTransactionMeta(
        offset = offset(2L),
        event_sequential_id_first = 1L,
        event_sequential_id_last = 2L,
        recordTime = Timestamp.Epoch.add(Duration.ofSeconds(10)),
      ),
      dtoTransactionMeta(
        offset = offset(3L),
        event_sequential_id_first = 5L,
        event_sequential_id_last = 6L,
        recordTime = Timestamp.Epoch.add(Duration.ofSeconds(13)),
        synchronizerId = someSynchronizerId,
      ),
      dtoCompletion(
        offset = offset(4L),
        recordTime = Timestamp.Epoch.add(Duration.ofSeconds(13)),
      ),
      dtoTransactionMeta(
        offset = offset(5L),
        event_sequential_id_first = 10L,
        event_sequential_id_last = 20L,
        recordTime = Timestamp.Epoch.add(Duration.ofSeconds(13)),
        synchronizerId = someSynchronizerId,
      ),
      dtoTransactionMeta(
        offset = offset(6L),
        event_sequential_id_first = 10L,
        event_sequential_id_last = 20L,
        recordTime = Timestamp.Epoch.add(Duration.ofSeconds(20)),
        synchronizerId = someSynchronizerId,
      ),
    )

    executeSql { conn =>
      backend.parameter.initializeParameters(someIdentityParams)(conn)
      ingest(dtos, conn)
      updateLedgerEnd(offset(6L), 60L)(conn)
    }

    executeSql(
      backend.event.lastSynchronizerOffsetBeforeOrFirstAtRecordTime(
        someSynchronizerId,
        Timestamp.Epoch.add(Duration.ofSeconds(14)),
      )
    ) shouldBe Some(offset(5L))
  }
}

object StorageBackendTestsEvents {
  implicit class PaginationFromToOps(paginationFromTo: PaginationFromTo) {
    def reverse: PaginationFromTo =
      paginationFromTo.copy(descending = !paginationFromTo.descending)
  }
}
