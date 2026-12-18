// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.tea.ingestion

import cats.syntax.either.*
import com.daml.ledger.api.v2.transaction.Transaction
import com.daml.ledger.api.v2.transaction_filter.CumulativeFilter.IdentifierFilter
import com.daml.ledger.api.v2.transaction_filter.TransactionShape.TRANSACTION_SHAPE_LEDGER_EFFECTS
import com.daml.ledger.api.v2.transaction_filter.{
  CumulativeFilter,
  EventFormat,
  Filters,
  InterfaceFilter,
}
import com.daml.ledger.api.v2.update_service.GetUpdatesResponse
import com.daml.ledger.api.v2.update_service.GetUpdatesResponse.Update
import com.daml.ledger.api.v2.value.Identifier
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.ledger.client.services.state.StateServiceClient
import com.digitalasset.canton.ledger.client.services.updates.UpdateServiceClient
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.platform.config.TopUpConfig
import com.digitalasset.canton.tea.TrafficEnforcementErrors.TopUpNotCredited
import com.digitalasset.canton.tea.credit.TrafficCreditRules.{
  Credit,
  CreditExercise,
  InvalidCredit,
  Rejection,
  UntrustedPaymaster,
  decode,
  subscriptionInterfaceId,
}
import com.digitalasset.canton.tea.daml.java.canton.api.traffic.creditv1.TrafficCreditReporter
import com.digitalasset.canton.tea.projection.{AccountDelta, ProjectionEvent, TrafficDelta}
import com.digitalasset.canton.topology.PartyId
import com.digitalasset.canton.tracing.SerializableTraceContextConverter.fromDamlProtoSafeOpt
import com.digitalasset.canton.tracing.{TraceContext, Traced}
import com.digitalasset.nonempty.NonEmpty
import org.apache.pekko.NotUsed
import org.apache.pekko.stream.scaladsl.Source

import scala.concurrent.Future

/** Builds the credit delta stream from PublishCredit exercises on the ledger.
  *
  * Restart and offset-resume are handled by the Pekko projection that consumes [[grpcSource]].
  */
final class TeaCreditIngestionService(
    updateServiceClient: UpdateServiceClient,
    stateServiceClient: StateServiceClient,
    topUpConfig: TopUpConfig.DamlCredit,
    override val loggerFactory: NamedLoggerFactory,
) extends NamedLogging {

  private val filter = CumulativeFilter(
    IdentifierFilter.InterfaceFilter(
      InterfaceFilter(
        Some(Identifier.fromJavaProto(subscriptionInterfaceId.toProto)),
        includeInterfaceView = false,
        includeCreatedEventBlob = false,
      )
    )
  )

  private val paymasters: Set[PartyId] = topUpConfig.paymasters.forgetNE

  private val eventFormat = EventFormat(
    filtersByParty = paymasters.map(_.toProtoPrimitive -> Filters(Seq(filter))).toMap,
    filtersForAnyParty = None,
    verbose = false,
    filtersByContractId = None,
  )

  /** Offset-resume aware source factory: builds the credit delta source starting from the offset
    * persisted by the projection, or from the configured offset or the participant pruned up to
    * offset.
    */
  def grpcSource(beginOffset: Option[Long]): Source[Traced[ProjectionEvent], NotUsed] =
    TraceContext.withNewTraceContext("tea-credit-ingestion") { implicit tc =>
      val offsetF = beginOffset
        .map(Future.successful)
        .orElse(topUpConfig.initialOffsetBeginExclusive.map(Future.successful))
        // Without a known offset or specific config, we start from the current participant
        // pruned up to offset, which is as far back as we can go.
        .getOrElse(stateServiceClient.getParticipantPrunedUpToOffset())

      Source
        .future(offsetF)
        .flatMap { offset =>
          logger.info(s"(Re)connecting top-up update stream at offset $offset")
          updateServiceClient
            .getUpdatesSource(
              begin = offset,
              eventFormat = eventFormat,
              transactionShape = TRANSACTION_SHAPE_LEDGER_EFFECTS,
            )
            .mapConcat(decodeUpdate)
        }
    }

  private[ingestion] def decodeUpdate(
      response: GetUpdatesResponse
  ): Option[Traced[ProjectionEvent]] = response.update match {
    case Update.Transaction(tx) =>
      implicit val tc: TraceContext =
        fromDamlProtoSafeOpt(noTracingLogger)(tx.traceContext).traceContext
      decodeTransaction(tx)

    case Update.OffsetCheckpoint(checkpoint) =>
      implicit val tc: TraceContext = TraceContext.empty
      logger.debug(s"Received a checkpoint at offset ${checkpoint.offset}")
      OffsetCheckpoints.toProjectionEvent(checkpoint)

    case Update.Empty | _: Update.Reassignment | _: Update.TopologyTransaction =>
      None
  }

  private def decodeTransaction(
      tx: Transaction
  )(implicit traceContext: TraceContext): Option[Traced[ProjectionEvent]] = {
    def describe(nodeId: Int, err: String): String =
      s"PublishCredit exercise at node $nodeId: $err"

    val topUps = TeaCreditIngestionService.decodeTopUps(tx, paymasters).flatMap {
      case (nodeId, Right(credit)) => Some(nodeId -> credit)
      case (nodeId, Left(UntrustedPaymaster(message))) =>
        logger.warn(
          s"Skipping top-up in transaction ${tx.updateId} at offset ${tx.offset}: ${describe(nodeId, message)}"
        )
        None
      case (nodeId, Left(InvalidCredit(message))) =>
        // This prints an ERROR to the log
        TopUpNotCredited.Reject(tx.updateId, tx.offset, describe(nodeId, message)).discard
        None
    }

    NonEmpty.from(topUps).map { nonEmptyTopUps =>
      val timestamp = tx.recordTime
        .toRight("missing recordTime")
        .flatMap(CantonTimestamp.fromProtoTimestamp(_).leftMap(_.toString))
        .valueOr(err =>
          throw new IllegalStateException(s"Invalid transaction ${tx.updateId}: $err")
        )
      Traced(
        ProjectionEvent.TopUps(
          offset = tx.offset,
          timestamp = timestamp,
          deltas = nonEmptyTopUps.map { case (nodeId, credit) =>
            nodeId ->
              AccountDelta(
                account = credit.account,
                delta = TrafficDelta.creditBalanceDelta(credit.amount.value),
              )
          }.toMap,
        )
      )
    }
  }
}

object TeaCreditIngestionService {

  /** Classpath resource of the canton-api-traffic-credit-v1 DAR that the generated bindings come
    * from.
    */
  val DarResourceFileName: String =
    s"dar/${TrafficCreditReporter.PACKAGE_NAME}-${TrafficCreditReporter.PACKAGE_VERSION}.dar"

  /** Decodes the credit exercises of `tx`, by node id. Other events are ignored, while invalid
    * credits or credits published by a paymaster that is not one of `paymasters` yield a `Left`.
    */
  private def decodeTopUps(
      tx: Transaction,
      paymasters: Set[PartyId],
  ): Seq[(Int, Either[Rejection, Credit])] =
    // The subscription delivers all events on templates implementing the interface, so other
    // choices are discarded first. The Ledger API only delivers well-formed exercises, so a credit
    // exercise that cannot be parsed is reported as an invalid credit.
    tx.events
      .flatMap(_.event.exercised)
      .flatMap(exercised =>
        CreditExercise
          .fromExercisedEvent(exercised)
          .map(exercised.nodeId -> decode(_, paymasters))
      )
}
