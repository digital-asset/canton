// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.store.backend.common

import com.daml.metrics.api.MetricHandle
import com.digitalasset.canton.concurrent.DirectExecutionContext.directExecutionContext
import com.digitalasset.canton.data.Offset
import com.digitalasset.canton.logging.ErrorLoggingContext
import com.digitalasset.canton.platform.store.backend.EventStorageBackend.SequentialIdBatch
import com.digitalasset.canton.platform.store.backend.common.ComposableQuery.{
  CompositeSql,
  SqlStringInterpolation,
}
import com.digitalasset.canton.platform.store.dao.events.OffsetRange
import com.digitalasset.canton.util.ResourceUtil
import com.typesafe.scalalogging.Logger

import java.sql.{Connection, ResultSet}
import scala.annotation.unused

object QueryStrategy {

  /** This populates the following part of the query: SELECT ... WHERE ... ORDER BY ... [THIS PART]
    *
    * @param limit
    *   optional limit
    * @return
    *   the composable SQL
    */
  def limitClause(limit: Option[Int]): CompositeSql =
    limit
      .map(to => cSQL"fetch next $to rows only")
      .getOrElse(cSQL"")

  /** Would be used in column selectors in GROUP BY situations to see whether a boolean column had
    * true Example: getting all groups and see wheter they have someone who had covid: SELECT
    * group_name, booleanOrAggregationFunction(has_covid) GROUP BY group_name;
    *
    * @return
    *   the function name
    */
  def booleanOrAggregationFunction: String = "bool_or"

  /** Select a singleton element from some column based on max value of another column
    *
    * @param singletonColumn
    *   column whose value should be returned when the orderingColumn hits max
    * @param orderingColumn
    *   column used for sorting the input rows
    * @return
    *   an sql clause to be composed into the sql query
    */
  def lastByProxyAggregateFuction(singletonColumn: String, orderingColumn: String): String =
    s"(array_agg($singletonColumn ORDER BY $orderingColumn DESC))[1]"

  /** Constant boolean to be used in a SELECT clause */
  def constBooleanSelect(value: Boolean): String =
    if (value) "true" else "false"

  /** Constant boolean to be used in a WHERE clause */
  def constBooleanWhere(value: Boolean): String =
    if (value) "true" else "false"

  /** Expression for `(offset > startExclusive)`
    *
    * The offset column must only contain valid offsets (no NULLs)
    */
  def offsetIsGreater(
      nonNullableColumn: String,
      startExclusive: Option[Offset],
  ): CompositeSql = {
    import com.digitalasset.canton.platform.store.backend.Conversions.OffsetToStatement
    // Note: casing Offset.beforeBegin makes the resulting query simpler:
    startExclusive match {
      case None => cSQL"#${constBooleanWhere(true)}"
      case Some(start) => cSQL"#$nonNullableColumn > $start"
    }
  }

  /** Expression for `(offset <= endInclusive)`
    *
    * The offset column must only contain valid offsets (no NULLs)
    */
  def offsetIsLessOrEqual(
      nonNullableColumn: String,
      endInclusiveO: Option[Offset],
  ): CompositeSql = {
    import com.digitalasset.canton.platform.store.backend.Conversions.OffsetToStatement
    endInclusiveO match {
      case None => cSQL"#${constBooleanWhere(false)}"
      case Some(endInclusive) =>
        cSQL"#$nonNullableColumn <= $endInclusive"
    }
  }

  /** Expression for `(eventSeqId > limit)`
    *
    * The column must only contain valid integers (no NULLs)
    */
  def eventSeqIdIsGreater(
      nonNullableColumn: String,
      limitO: Option[Long],
  ): CompositeSql =
    limitO match {
      case None => cSQL"#${constBooleanWhere(true)}"
      case Some(limit) => cSQL"#$nonNullableColumn > $limit"
    }

  /** Expression for `(startInclusive <= offset <= endInclusive)`
    *
    * The offset column must only contain valid offsets (no NULLs)
    */
  def offsetIsBetween(
      nonNullableColumn: String,
      offsetRange: OffsetRange,
  ): CompositeSql = {
    import com.digitalasset.canton.platform.store.backend.Conversions.OffsetToStatement
    // Note: special casing Offset.firstOffset makes the resulting query simpler:
    if (offsetRange.startInclusive == Offset.firstOffset) {
      cSQL"#$nonNullableColumn <= ${offsetRange.endInclusive}"
    } else {
      cSQL"(#$nonNullableColumn >= ${offsetRange.startInclusive} and #$nonNullableColumn <= ${offsetRange.endInclusive})"
    }
  }

  def plainJdbcQuery[T](
      querySqlString: String
  )(parser: ResultSet => T)(connection: Connection): Vector[T] =
    ResourceUtil.withResource(connection.createStatement())(statement =>
      ResourceUtil.withResource(statement.executeQuery(querySqlString)) { resultSet =>
        Iterator
          .continually(resultSet.next())
          .takeWhile(identity)
          .map(_ => parser(resultSet))
          .toVector
      }
    )

  def withoutNetworkTimeout[T](
      f: => T
  )(implicit connection: Connection, logger: Logger): T =
    withNetworkTimeout(0)(f)

  def withNetworkTimeout[T](timeoutMillis: Int)(
      f: => T
  )(implicit connection: Connection, logger: Logger): T = {
    // The postgres jdbc driver ignores the execution context for the network timeout setting and uses its internal
    // query executor https://github.com/pgjdbc/pgjdbc/blob/release/42.7.x/pgjdbc/src/main/java/org/postgresql/jdbc/PgConnection.java#L1692 .
    // Even if it is not ignored in the future, it is beneficial to use a direct execution context since the thread which
    // will call the JDBC execute will close the connection. If an error with setting the network timeout arises, the
    // connection needs to be closed anyway and with direct execution context the same thread will be used.
    // The H2 driver does not support the network timeout setting altogether.
    val originalNetworkTimeout = connection.getNetworkTimeout
    try {
      connection.setNetworkTimeout(directExecutionContext, timeoutMillis)
      f
    } finally {
      try {
        connection.setNetworkTimeout(
          directExecutionContext,
          originalNetworkTimeout,
        ) // restore original timeout
      } catch {
        case cause: Throwable =>
          logger.info("Could not set back original timeout", cause)
      }
    }
  }

  final case class DbLockMeta(
      lockDescription: String,
      timeoutConfig: String,
      timeoutMillis: Int,
      timer: MetricHandle.Timer,
  ) {
    assert(timeoutMillis > 0)
  }
}

trait QueryStrategy {

  /** ANY SQL clause generation for a number of Long values
    */
  def anyOf(longs: Iterable[Long]): CompositeSql = {
    val longArray: Array[java.lang.Long] =
      longs.view.map(Long.box).toArray
    cSQL"= ANY($longArray)"
  }

  /** ANY SQL clause generation for a number of integer values
    */
  def anyOfInts(ints: Iterable[Int]): CompositeSql = {
    val intArray: Array[java.lang.Integer] =
      ints.view.map(Int.box).toArray
    cSQL"= ANY($intArray)"
  }

  /** ANY SQL clause generation for a number of smallint values
    */
  def anyOfSmallInts(ints: Iterable[Int]): CompositeSql = {
    val intArray: Array[java.lang.Integer] =
      ints.view.map(Int.box).toArray
    cSQL"= ANY($intArray)"
  }

  /** ANY SQL clause generation for a number of String values
    */
  def anyOfStrings(strings: Iterable[String]): CompositeSql = {
    val stringArray: Array[String] =
      strings.toArray
    cSQL"= ANY($stringArray)"
  }

  /** ANY SQL clause generation for a number of Binary values
    */
  def anyOfBinary(binaries: Iterable[Array[Byte]]): CompositeSql = {
    val binaryArray: Array[Array[Byte]] =
      binaries.toArray
    cSQL"= ANY($binaryArray)"
  }

  /** SQL clause to check if an element is in a given batch whether the batch is defined as a range
    * or a list of numbers
    */
  def inBatch(colName: String, batch: SequentialIdBatch): CompositeSql = batch match {
    case SequentialIdBatch.EventSeqIdRange(fromInclusive, toInclusive) =>
      cSQL"(#$colName >= $fromInclusive AND #$colName <= $toInclusive)"
    case SequentialIdBatch.Ids(ids) => cSQL"#$colName ${anyOf(ids)}"
  }

  def analyzeTable(tableName: String): CompositeSql

  def forceSynchronousCommitForCurrentTransactionForPostgreSQL(connection: Connection): Unit = ()

  def withMergeAndHashJoinsDisabledForPostgres[T](f: => T)(implicit
      @unused connection: Connection
  ): T =
    f

  def cleanTable(tableName: String)(implicit connection: Connection): Unit

  def vacuumTable(tableName: String)(implicit connection: Connection): Unit

  def reindexTableIfPossible(tableName: String)(implicit connection: Connection): Boolean

  /** WARNING: This should be executed outside a transaction! First the current transaction is
    * committed. Then (non-blocking) vacuuming will happen. Then in a new transaction ACCESS
    * EXCLUSIVE lock is attempted to be acquired on the table. If successful this is followed by
    * reindexing of the table. Finally, this transaction is committed.
    */
  def vacuumAndReindexTable(
      tableName: String
  )(implicit connection: Connection, errorLoggingContext: ErrorLoggingContext): Unit
}
