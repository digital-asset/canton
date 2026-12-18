// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.store.backend

import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.config.CantonRequireTypes.String185
import com.digitalasset.canton.data.{CantonTimestamp, Offset}
import com.digitalasset.canton.ledger.api.ParticipantId
import com.digitalasset.canton.ledger.participant.state.index.IndexerPartyDetails
import com.digitalasset.canton.platform.Party
import com.digitalasset.canton.platform.store.PruningOffsetService
import com.digitalasset.canton.platform.store.backend.h2.H2StorageBackendFactory
import com.digitalasset.canton.platform.store.backend.localstore.{
  IdentityProviderStorageBackend,
  PartyRecordStorageBackend,
  UserManagementStorageBackend,
}
import com.digitalasset.canton.platform.store.backend.postgresql.PostgresStorageBackendFactory
import com.digitalasset.canton.platform.store.cache.MutableLedgerEndCache
import com.digitalasset.canton.platform.store.interning.{
  MockStringInterning,
  StringInternalizingBuilderForIndexing,
}
import com.digitalasset.canton.platform.store.testing.postgresql.PostgresAroundAll
import com.digitalasset.canton.topology.SynchronizerId
import com.digitalasset.daml.lf.data.Ref
import org.mockito.MockitoSugar.mock
import org.scalatest.Suite

import java.sql.Connection

/** Creates a database and a [[TestBackend]]. Used by [[StorageBackendSpec]] to run all
  * StorageBackend tests on different databases.
  */
trait StorageBackendProvider {
  protected def jdbcUrl: String
  protected def lockIdSeed: Int
  protected def backend: TestBackend
  protected implicit def builder: StringInternalizingBuilderForIndexing =
    backend.stringInterningSupport.internalizingBuilderForIndexing

  protected final def interning: MockStringInterning = backend.stringInterningSupport

  protected implicit class PartyInterning(party: Party) {
    def interned: Int = interning.party.internalize(party)
  }

  protected implicit class ParticipantInterning(participant: ParticipantId) {
    def interned: Int = interning.participantId.internalize(participant.unwrap)
  }

  protected implicit class SynchronizerInterning(synchronizerId: SynchronizerId) {
    def interned: Int = interning.synchronizerId.internalize(synchronizerId)
  }

  protected final def ingest(dbDtos: Vector[DbDto], connection: Connection): Unit = {
    def typeBoundIngest[T](ingestionStorageBackend: IngestionStorageBackend[T]): Unit =
      ingestionStorageBackend.insertBatch(
        connection,
        ingestionStorageBackend.batch(dbDtos),
      )
    typeBoundIngest(backend.ingestion)
  }

  protected final def updateLedgerEnd(
      ledgerEndOffset: Offset,
      ledgerEndSequentialId: Long,
      ledgerEndPublicationTime: CantonTimestamp = CantonTimestamp.now(),
  )(connection: Connection): Unit = {
    backend.parameter.updateLedgerEnd(
      LedgerEnd(
        ledgerEndOffset,
        ledgerEndSequentialId,
        0,
        ledgerEndPublicationTime,
        Map.empty,
      )
    )(
      connection
    ) // we do not care about the stringInterningId here
    updateLedgerEndCache(connection)
  }

  protected final def updateLedgerEnd(
      ledgerEnd: LedgerEnd
  )(connection: Connection): Unit = {
    backend.parameter.updateLedgerEnd(
      ledgerEnd
    )(
      connection
    )
    updateLedgerEndCache(connection)
  }

  protected val participantId: Ref.ParticipantId = Ref.ParticipantId.assertFromString("participant")

  protected final def updateLedgerEndCache(
      connection: Connection
  ): Unit =
    backend.ledgerEndCache.set(
      backend.parameter.ledgerEnd(connection)
    )

  protected final def knownPartiesAtLedgerEnd(
      fromExcl: Option[Party],
      filterString: Option[String185],
      maxResults: Int,
  )(connection: Connection): List[IndexerPartyDetails] =
    backend
      .ledgerEndCache()
      .fold(List.empty[IndexerPartyDetails])(ledgerEnd =>
        backend.party.knownParties(
          fromExcl,
          filterString,
          maxResults,
          ledgerEnd.lastEventSeqId,
        )(connection)
      )
}

trait StorageBackendProviderPostgres
    extends StorageBackendProvider
    with PostgresAroundAll
    with BaseTest {
  this: Suite =>
  override protected def jdbcUrl: String = postgresDatabase.url
  override protected val backend: TestBackend =
    TestBackend(
      participantId,
      PostgresStorageBackendFactory(disableMergeAndHashJoins = true, loggerFactory = loggerFactory),
    )
}

trait StorageBackendProviderH2 extends StorageBackendProvider with BaseTest { this: Suite =>
  override protected def jdbcUrl: String = "jdbc:h2:mem:storage_backend_provider;db_close_delay=-1"
  override protected def lockIdSeed: Int =
    throw new UnsupportedOperationException //  DB Locking is not supported for H2
  override protected val backend: TestBackend =
    TestBackend(participantId, H2StorageBackendFactory(loggerFactory))
}

final case class TestBackend(
    ingestion: IngestionStorageBackend[?],
    parameter: ParameterStorageBackend,
    pruningOffsetService: PruningOffsetService,
    party: PartyStorageBackend,
    completion: CompletionStorageBackend,
    contract: ContractStorageBackend,
    event: EventStorageBackend,
    dataSource: DataSourceStorageBackend,
    dbLock: DBLockStorageBackend,
    integrity: IntegrityStorageBackend,
    reset: ResetStorageBackend,
    stringInterning: StringInterningStorageBackend,
    ledgerEndCache: MutableLedgerEndCache,
    stringInterningSupport: MockStringInterning,
    userManagement: UserManagementStorageBackend,
    participantPartyStorageBackend: PartyRecordStorageBackend,
    identityProviderStorageBackend: IdentityProviderStorageBackend,
    pruningDtoQueries: PruningDtoQueries = new PruningDtoQueries,
)

object TestBackend {
  def apply(
      participantId: Ref.ParticipantId,
      storageBackendFactory: StorageBackendFactory,
  ): TestBackend = {
    val ledgerEndCache = MutableLedgerEndCache()
    val stringInterning = new MockStringInterning

    TestBackend(
      ingestion = storageBackendFactory.createIngestionStorageBackend,
      parameter = storageBackendFactory.createParameterStorageBackend(stringInterning),
      pruningOffsetService = mock[PruningOffsetService],
      party = storageBackendFactory.createPartyStorageBackend(
        participantId,
        ledgerEndCache,
        stringInterning,
      ),
      completion =
        storageBackendFactory.createCompletionStorageBackend(stringInterning, ledgerEndCache),
      contract =
        storageBackendFactory.createContractStorageBackend(stringInterning, ledgerEndCache),
      event = storageBackendFactory.createEventStorageBackend(ledgerEndCache, stringInterning),
      dataSource = storageBackendFactory.createDataSourceStorageBackend,
      dbLock = storageBackendFactory.createDBLockStorageBackend,
      integrity = storageBackendFactory.createIntegrityStorageBackend,
      reset = storageBackendFactory.createResetStorageBackend,
      stringInterning = storageBackendFactory.createStringInterningStorageBackend,
      ledgerEndCache = ledgerEndCache,
      stringInterningSupport = stringInterning,
      userManagement = storageBackendFactory.createUserManagementStorageBackend,
      participantPartyStorageBackend = storageBackendFactory.createPartyRecordStorageBackend,
      identityProviderStorageBackend =
        storageBackendFactory.createIdentityProviderConfigStorageBackend,
    )
  }

}
