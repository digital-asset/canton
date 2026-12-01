// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.tea.projection

import com.digitalasset.canton.config.CantonRequireTypes.{
  LengthLimitedStringWrapper,
  LengthLimitedStringWrapperCompanion,
  String255,
}
import com.digitalasset.canton.config.RequireTypes.NonNegativeLong
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.tea.AccountId
import com.digitalasset.nonempty.NonEmpty
import slick.jdbc.{GetResult, SetParameter}

/** Core data model for traffic accounting used by the projection and its persistence layer.
  *
  * Everything is expressed as append-only deltas that are folded into a per-account state:
  *
  *   - [[TrafficDelta]] is the atomic change to apply. Rather than a single signed balance, it
  *     carries an [[EventType]] (credit vs debit) so that the same value can be routed to either
  *     the total credits or the total debits column (see `debitAndCreditDeltas`). This keeps
  *     credits and debits auditable independently while still allowing negative values (clawbacks /
  *     refunds).
  *   - [[DeltaEvent]] is a persisted event as read back from the store: a [[TrafficDelta]] with its
  *     CantonTimestamp and [[EventSource]] (where the event originated, e.g. Ledger API
  *     completions, Daml top-ups or the TEA API).
  *   - [[AccountDelta]] ties a [[TrafficDelta]] to an [[AccountId]]. Each account delta is
  *     persisted as one event.
  *   - [[ProjectionEvent]] represents an input stream element with its offset and timestamp.
  *     Top-ups include [[AccountDelta]]s, which are stored in the same transaction as the offset.
  *     Completions have no delta because the account comes from the stored submission correlation.
  *   - [[AccountState]] is the derived, cumulative view: total debits, total credits and the last
  *     update time for an account, with `balance = totalCredits - totalDebits`.
  */
object TrafficDelta extends PrettyPrintingCompanion[TrafficDelta] {
  override protected val pretty: Pretty[TrafficDelta] =
    prettyOfClass(
      param("value", _.value),
      param("eventType", _.eventType),
    )

  /** Constructs a TrafficDelta which value is to be added the [[AccountState.totalDebits]] balance
    * of the account.
    * @param value
    *   delta value by which to move the [[AccountState.totalDebits]] of the account. Can be
    *   negative.
    * @return
    *   a TrafficDelta
    */
  def debitBalanceDelta(value: Long): TrafficDelta = TrafficDelta(value, EventType.TotalDebitDelta)

  /** Constructs a TrafficDelta which value is to be added the [[AccountState.totalCredits]] balance
    * of the account.
    * @param value
    *   delta value by which to move the [[AccountState.totalCredits]] of the account. Can be
    *   negative.
    * @return
    *   a TrafficDelta
    */
  def creditBalanceDelta(value: Long): TrafficDelta =
    TrafficDelta(value, EventType.TotalCreditDelta)
}

/** A traffic delta to be applied to an account
  * @param value
  *   value to apply to the balance. Can be negative
  * @param eventType
  *   type of event: encodes how the event should be applied to the balance.
  */
final case class TrafficDelta(value: Long, eventType: EventType)
    extends PrettyPrintingFromCompanion {
  override def prettyCompanion: PrettyPrintingCompanion[TrafficDelta] = TrafficDelta

  def debitAndCreditDeltas: (Long, Long) = eventType match {
    case EventType.TotalCreditDelta => (0L, value)
    case EventType.TotalDebitDelta => (value, 0L)
  }
}

/** Persisted event that changed the balance of an account
  *
  * @param delta
  *   delta applied to the balance
  * @param timestamp
  *   timestamp of the event
  * @param eventSource
  *   source the event originated from
  */
final case class DeltaEvent(
    delta: TrafficDelta,
    timestamp: CantonTimestamp,
    eventSource: EventSource,
)

object DeltaEvent {
  implicit val getDeltaEvent: GetResult[DeltaEvent] = GetResult { r =>
    val delta = r.<<[Long]
    val updatedAt = r.<<[CantonTimestamp]
    val eventType = r.<<[EventType]
    val eventSource = r.<<[EventSource]

    DeltaEvent(TrafficDelta(delta, eventType), updatedAt, eventSource)
  }
}

/** Delta to apply to a single account
  * @param account
  *   account tied to the event
  * @param delta
  *   delta to apply to the balance
  */
final case class AccountDelta(account: AccountId, delta: TrafficDelta)

sealed trait ProjectionEvent extends Product with Serializable {

  /** offset of the event in the input stream */
  def offset: Long

  /** timestamp of the event */
  def timestamp: CantonTimestamp
}

object ProjectionEvent {

  final case class TopUps(
      offset: Long,
      timestamp: CantonTimestamp,
      deltas: NonEmpty[Map[Int, AccountDelta]],
  ) extends ProjectionEvent {
    def deltasWithEventIds(p: String): Seq[(AccountDelta, EventId)] =
      deltas.toSeq.map { case (k, d) => d -> EventId.tryCreate(s"$p-$offset-$k") }
  }

  final case class Checkpoint(offset: Long, timestamp: CantonTimestamp) extends ProjectionEvent

  /** The store looks up the account from the submission correlation when applying the completion.
    */
  final case class Completion(offset: Long, timestamp: CantonTimestamp, record: CompletionRecord)
      extends ProjectionEvent {
    def debitEventId(projectionId: String): EventId = EventId.tryCreate(s"$projectionId-$offset")
  }
}

/** State of an account at a given point
  * @param account
  *   account tied to the state
  * @param totalDebits
  *   total debits on the account at this time
  * @param totalCredits
  *   total credits on the account at this time
  * @param updatedAt
  *   timestamp at which the state was updated
  */
final case class AccountState(
    account: AccountId,
    totalDebits: NonNegativeLong,
    totalCredits: NonNegativeLong,
    updatedAt: CantonTimestamp,
) {

  /** Traffic balance
    */
  def balance: Long = totalCredits.value - totalDebits.value
}
object AccountState {
  def credits(
      account: AccountId,
      balance: NonNegativeLong,
      updatedAt: CantonTimestamp,
  ): AccountState =
    AccountState(
      account = account,
      totalDebits = NonNegativeLong.zero,
      totalCredits = balance,
      updatedAt = updatedAt,
    )

  def debits(
      account: AccountId,
      balance: NonNegativeLong,
      updatedAt: CantonTimestamp,
  ): AccountState =
    AccountState(
      account = account,
      totalDebits = balance,
      totalCredits = NonNegativeLong.zero,
      updatedAt = updatedAt,
    )

  implicit val getAccountStateResult: GetResult[AccountState] = GetResult { r =>
    val account = r.<<[AccountId]
    val totalDebits = r.<<[NonNegativeLong]
    val totalCredits = r.<<[NonNegativeLong]
    val updatedAt = r.<<[CantonTimestamp]
    AccountState(account, totalDebits, totalCredits, updatedAt)
  }
}

/** Indicates how an event should be applied to the account state and how it affects its balance.
  * @param code
  *   unique code per balance type
  */
sealed abstract class EventType(val code: Short) extends PrettyPrintingFromCompanion
object EventType {

  /** Event type that models a delta to be applied to the [[AccountState.totalCredits]] of the
    * account. Associated to a positive value, it is a standard debit (typically traffic credited to
    * the account): it ADDS to [[AccountState.totalCredits]] Associated to a negative value, it is a
    * credit clawback: it REMOVES from [[AccountState.totalCredits]]
    */
  case object TotalCreditDelta extends EventType(0) {
    override def prettyCompanion: PrettyPrintingCompanion[TotalCreditDelta.type] =
      TotalCreditDeltaPrettyPrintingCompanion
  }

  private object TotalCreditDeltaPrettyPrintingCompanion
      extends PrettyPrintingCompanion[TotalCreditDelta.type] {
    override protected val pretty: Pretty[TotalCreditDelta.type] =
      prettyOfString(_ => "credit_delta")
  }

  /** Event type that models a delta to be applied to the [[AccountState.totalDebits]] of the
    * account. Associated to a positive value, it is a standard debit (typically traffic consumed on
    * the account): it ADDS to [[AccountState.totalDebits]] Associated to a negative value, it is a
    * debit refund: it REMOVES from [[AccountState.totalDebits]]
    */
  case object TotalDebitDelta extends EventType(1) {
    override def prettyCompanion: PrettyPrintingCompanion[TotalDebitDelta.type] =
      TotalDebitDeltaPrettyPrintingCompanion
  }

  private object TotalDebitDeltaPrettyPrintingCompanion
      extends PrettyPrintingCompanion[TotalDebitDelta.type] {
    override protected val pretty: Pretty[TotalDebitDelta.type] =
      prettyOfString(_ => "debit_delta")
  }

  val values: Set[EventType] = Set(TotalCreditDelta, TotalDebitDelta)
  private def fromCode(code: Short): EventType =
    values
      .find(_.code == code)
      .getOrElse(
        throw new IllegalArgumentException(s"Unknown EventType code from DB: $code")
      )

  implicit val setEventType: SetParameter[EventType] =
    SetParameter { (eventType, positionedParameters) =>
      positionedParameters.setShort(eventType.code)
    }

  implicit val getEventType: GetResult[EventType] =
    GetResult { positionedResult =>
      EventType.fromCode(positionedResult.nextShort())
    }
}

/** Represents where the event came from.
  * @param code
  *   unique code per event source
  */
sealed abstract class EventSource(val code: Short)
object EventSource {

  /** Events coming from the Ledger API completions: records traffic consumed on an account from
    * ledger events.
    */
  case object LedgerAPICompletions extends EventSource(0)

  /** Events coming from the TEA API (UpdateAccount RPC)
    */
  case object TeaAPI extends EventSource(1)

  /** Events coming from the Daml TopUp contracts
    */
  case object DamlTopUp extends EventSource(2)

  val values: Set[EventSource] = Set(LedgerAPICompletions, TeaAPI, DamlTopUp)

  private def fromCode(code: Short): EventSource =
    values
      .find(_.code == code)
      .getOrElse(
        throw new IllegalArgumentException(s"Unknown EventSource code from DB: $code")
      )

  implicit val setEventSource: SetParameter[EventSource] =
    SetParameter { (eventSource, positionedParameters) =>
      positionedParameters.setShort(eventSource.code)
    }

  implicit val getEventSource: GetResult[EventSource] =
    GetResult { positionedResult =>
      EventSource.fromCode(positionedResult.nextShort())
    }
}

/** Event Id wrapper class
  * @param str
  *   event Id, limited to 255 characters
  */
final case class EventId(str: String255) extends LengthLimitedStringWrapper

object EventId extends LengthLimitedStringWrapperCompanion[String255, EventId] {
  override def instanceName: String = "EventId"
  override protected def companion: String255.type = String255
  override protected def factoryMethodWrapper(str: String255): EventId = EventId(str)
}
