// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.ledger.api

import cats.implicits.toBifunctorOps
import cats.syntax.eq.*
import com.digitalasset.canton.LedgerParticipantId
import com.digitalasset.canton.config.{DbConfig, StorageConfig}
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.participant.ledger.api.LedgerApiServer.{
  FailedToConfigureLedgerApiStorage,
  LedgerApiServerError,
}
import com.digitalasset.canton.util.ResourceUtil.withResource
import org.h2.jdbcx.JdbcDataSource

import java.util.UUID.randomUUID
import scala.concurrent.blocking

/** Configuration and actions for the ledger-api persistence, Actions are synchronous as they use
  * the underlying jdbc driver directly and there is no simple version of async calls available.
  * Given these are only used for one off rare actions this is currently sufficient. Just be aware
  * these operations will block.
  */
class LedgerApiStorage private[api] (
    val jdbcUrl: String,
    closeAction: String => Unit,
    val inMemoryCantonStore: Boolean,
) extends AutoCloseable {

  override def close(): Unit =
    blocking {
      closeAction(jdbcUrl)
    }
}

/** Different approaches for erasing and closing ledger-api persisted data */
private[api] object DbActions {

  /** It's in its own h2 instance so just shut it down */
  def shutdownH2(url: String): Unit = runSqlQuery(url, "shutdown")

  /** Do nothing. Useful comment. */
  def doNothing(url: String): Unit = ()

  /** Connect through H2's own `JdbcDataSource`, like the ledger API does when opening this
    * database. Previously we used `java.sql.DriverManager`, but that is prone to issues due to
    * classloader confusion (see issue #8294).
    *
    * `IFEXISTS=TRUE` ensures that the database exists, so that we don't silently create a new one
    * and immediately close it in case it does not.
    */
  private def runSqlQuery(url: String, query: String): Unit = {
    val dataSource = new JdbcDataSource()
    dataSource.setUrl(s"$url;IFEXISTS=true")
    withResource(dataSource.getConnection) { connection =>
      withResource(connection.createStatement())(_.execute(query))
    }.discard[Boolean]
  }
}

object LedgerApiStorage {

  def fromDbConfig(dbConfig: DbConfig): Either[LedgerApiServerError, LedgerApiStorage] =
    LedgerApiJdbcUrl
      .fromDbConfig(dbConfig)
      .leftMap(FailedToConfigureLedgerApiStorage.apply)
      // for h2 don't explicitly shut down on close as it could still be being used by canton
      .map(jdbcUrl =>
        new LedgerApiStorage(
          jdbcUrl.url,
          DbActions.doNothing,
          inMemoryCantonStore = false,
        )
      )

  def fromStorageConfig(
      config: StorageConfig,
      participantId: LedgerParticipantId,
  ): Either[LedgerApiServerError, LedgerApiStorage] =
    (config: @unchecked) match {
      // although canton is running using in-memory data structures, ledger-api still needs a sql database so allocate its own h2 instance
      case _: StorageConfig.Memory => allocateInMemoryH2Database(participantId)
      // reuse the configured database
      case dbConfig: DbConfig => fromDbConfig(dbConfig)
    }

  private def allocateInMemoryH2Database(
      participantId: LedgerParticipantId
  ): Either[LedgerApiServerError, LedgerApiStorage] = {
    val sanitizedParticipantId = (participantId + "_" + randomUUID.toString).filter { c =>
      (c.isLetterOrDigit || c === '_') && c.toInt <= 127
    }

    // we know ledger-api is the sole user of the database so can shutdown on close without negatively impacting canton
    Right(
      new LedgerApiStorage(
        s"jdbc:h2:mem:ledger_api_$sanitizedParticipantId;DB_CLOSE_DELAY=-1",
        DbActions.shutdownH2,
        inMemoryCantonStore = true,
      )
    )
  }
}
