// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.tea

import cats.data.EitherT
import cats.syntax.bifunctor.*
import cats.syntax.either.*
import cats.syntax.traverse.*
import com.digitalasset.base.error.RpcError
import com.digitalasset.canton.ProtoDeserializationError
import com.digitalasset.canton.ProtoDeserializationError.ProtoDeserializationFailure
import com.digitalasset.canton.config.NonNegativeFiniteDuration
import com.digitalasset.canton.config.RequireTypes.{NonNegativeLong, PositiveLong}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.platform.apiserver.services.metrics.TrafficEnforcementMetrics
import com.digitalasset.canton.platform.config.TopUpConfig
import com.digitalasset.canton.protocol.LfHash
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.tea.TrafficEnforcementErrors.UnsafeToPrune
import com.digitalasset.canton.tea.TrafficEnforcementService.SelfFunding
import com.digitalasset.canton.tea.credit.TrafficCreditRules
import com.digitalasset.canton.tea.projection.{
  CorrelationAccount,
  CorrelationKey,
  EventId,
  EventSource,
  ReservationCheck,
  SendReservation,
  SubmissionCorrelation,
  TeaTrafficStore,
  TrafficDelta,
}
import com.digitalasset.canton.tea.v1.RegisterSubmissionRequest.ChargedAccount.CoveredBy
import com.digitalasset.canton.tea.v1.{
  CheckEstimatedCostRequest,
  CheckEstimatedCostResponse,
  CreateRoutingBudgetRequest,
  CreateRoutingBudgetResponse,
  GetAccountRequest,
  GetAccountResponse,
  ListAccountsPageTokenPayload,
  ListAccountsRequest,
  ListAccountsResponse,
  PruneRequest,
  PruneResponse,
  RegisterSubmissionRequest,
  RegisterSubmissionResponse,
  ReleaseRoutingBudgetRequest,
  ReleaseRoutingBudgetResponse,
  ReleaseSubmissionRequest,
  ReleaseSubmissionResponse,
  TransactionExercise,
  UpdateAccountRequest,
  UpdateAccountResponse,
}
import com.digitalasset.canton.time.Clock
import com.digitalasset.canton.topology.PartyId
import com.digitalasset.canton.tracing.TraceContext

import java.nio.charset.StandardCharsets
import java.time.Duration
import java.util.{Base64, UUID}
import scala.concurrent.ExecutionContext
import scala.util.Try

/** Transport-agnostic Traffic Enforcement App (TEA) operations.
  */
class TrafficEnforcementService(
    store: TeaTrafficStore,
    clock: Clock,
    minimumPruningRetention: NonNegativeFiniteDuration,
    metrics: TrafficEnforcementMetrics,
    selfFunding: Option[SelfFunding],
    override val loggerFactory: NamedLoggerFactory,
)(implicit ec: ExecutionContext)
    extends NamedLogging {

  /** Return the requested account's balance (0 if it has none) and its reserved traffic. */
  def getAccount(request: GetAccountRequest)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Either[RpcError, GetAccountResponse]] = {

    val result = for {
      accountId <- parsed(AccountId.fromProtoPrimitive(request.accountId, "account_id"))
      balanceAndReserved <- store
        .balanceAndReserved(accountId, clock.now)
        .leftWiden[RpcError]
      (balance, reserved) = balanceAndReserved
    } yield GetAccountResponse(accountId.unwrap, balance, reserved.value)

    result.value
  }

  /** Record which account a submission is charged to, and reserve its cost. With a `balance_check`,
    * the store checks the available balance atomically with the insert. With `available_balance`
    * with a non-empty `exercises` and self-funded purchases enabled, the check also counts the
    * traffic that the send's exercises credit to the account. With `check_routing_budget`, the
    * store moves the cost out of the budget into the send's reservation without checking again.
    */
  def registerSubmission(request: RegisterSubmissionRequest)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Either[RpcError, RegisterSubmissionResponse]] = {
    val result = for {
      key <- parsed(parseCorrelationKey(request.changeIdHash, request.submissionId))
      registrationId <- parsed(parseRegistrationId(request.registrationId))
      accountAndCheck <- parsed(request.account.traverse { charged =>
        for {
          accountId <- parseNonEmptyAccountId(charged.accountId)
          cost <- ProtoConverter.parseNonNegativeLong("traffic_cost", charged.trafficCost)
          maxSequencingTime <- ProtoConverter.parseRequired(
            CantonTimestamp.fromProtoTimestamp,
            "max_sequencing_time",
            charged.maxSequencingTime,
          )
          reservation <- SendReservation
            .forSend(cost, maxSequencingTime)
            .leftMap(ProtoDeserializationError.ValueConversionError("max_sequencing_time", _))
          check <- reservationCheck(charged.coveredBy, accountId)
        } yield (CorrelationAccount.Account(accountId, reservation), check)
      })
      (account, check) = accountAndCheck.getOrElse[(CorrelationAccount, ReservationCheck)](
        (CorrelationAccount.NoAccountSelected, ReservationCheck.Unchecked)
      )
      insertedAt = clock.now
      _ <- store
        .registerCorrelation(
          SubmissionCorrelation(key, account, insertedAt, registrationId),
          check,
        )
        .leftWiden[RpcError]
    } yield RegisterSubmissionResponse()

    result.value
  }

  private def reservationCheck(
      coveredBy: CoveredBy,
      account: AccountId,
  )(implicit traceContext: TraceContext): ParsingResult[ReservationCheck] =
    coveredBy match {
      case CoveredBy.Empty => Right(ReservationCheck.Unchecked)
      case CoveredBy.CheckAvailable(check) => Right(checked(check.exercises, account))
      case CoveredBy.CheckRoutingBudget(budget) =>
        ProtoConverter.UuidConverter
          .fromProtoPrimitive(budget.budgetId, "budget_id")
          .map(ReservationCheck.FromBudget(_))
    }

  /** The check to run, counting what `exercisesO` credit to `account` if self-funded purchases are
    * enabled.
    */
  private def checked(
      exercises: Seq[TransactionExercise],
      account: AccountId,
  )(implicit traceContext: TraceContext): ReservationCheck.Checked = {
    def ownCredit(
        exercises: Seq[TransactionExercise],
        paymasters: Set[PartyId],
    ): Option[PositiveLong] = {
      val credited = TrafficCreditRules.credited(exercises, paymasters, account)
      // The transaction is not committed and may never be, so rejected credits are not errors.
      credited.rejections.foreach(rejection =>
        logger.debug(s"Not counting credit for account $account: ${rejection.message}")
      )
      credited.amount
    }

    val withCredit = for {
      funding <- selfFunding
      credit <- ownCredit(exercises, funding.paymasters)
    } yield ReservationCheck.CheckAvailableWithCredit(credit, funding.maxOverdraft)
    withCredit.getOrElse(ReservationCheck.CheckAvailable)
  }

  /** Check an estimated cost against the account's available balance, the same way
    * [[registerSubmission]] checks a send's cost, without storing anything. A passed check doesn't
    * hold the balance, so concurrent registrations can still use it up before this one registers.
    */
  def checkEstimatedCost(request: CheckEstimatedCostRequest)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Either[RpcError, CheckEstimatedCostResponse]] = {
    val result = for {
      accountId <- parsed(AccountId.fromProtoPrimitive(request.accountId, "account_id"))
      cost <- parsed(ProtoConverter.parseNonNegativeLong("traffic_cost", request.trafficCost))
      exercises <- parsed(request.coveredBy match {
        case CheckEstimatedCostRequest.CoveredBy.AvailableBalance(check) =>
          Right(check.exercises)
        case CheckEstimatedCostRequest.CoveredBy.Empty =>
          Left(ProtoDeserializationError.FieldNotSet("covered_by"))
      })
      check = checked(exercises, accountId)
      balanceAndReserved <- store
        .balanceAndReserved(accountId, clock.now)
        .leftWiden[RpcError]
      (balance, reserved) = balanceAndReserved
      _ <- EitherT.fromEither[FutureUnlessShutdown](
        ReservationCheck
          .refusal(check, balance, reserved.value, cost)
          .map(_.toEstimateError(accountId): RpcError)
          .toLeft(())
      )
    } yield CheckEstimatedCostResponse()

    result.value
  }

  /** Delete the correlation with this key and registration id, if it's still there. */
  def releaseSubmission(request: ReleaseSubmissionRequest)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Either[RpcError, ReleaseSubmissionResponse]] = {
    val result = for {
      key <- parsed(parseCorrelationKey(request.changeIdHash, request.submissionId))
      registrationId <- parsed(parseRegistrationId(request.registrationId))
      _ <- store.deleteCorrelation(key, registrationId).leftWiden[RpcError]
    } yield ReleaseSubmissionResponse()

    result.value
  }

  /** Reserve `amount` for a routed submission's sends, if it passes the same check as
    * [[checkEstimatedCost]].
    */
  def createRoutingBudget(request: CreateRoutingBudgetRequest)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Either[RpcError, CreateRoutingBudgetResponse]] = {
    val result = for {
      budgetId <- parsed(
        ProtoConverter.UuidConverter.fromProtoPrimitive(request.budgetId, "budget_id")
      )
      accountId <- parsed(parseNonEmptyAccountId(request.accountId))
      amount <- parsed(ProtoConverter.parseNonNegativeLong("amount", request.amount))
      exercises <- parsed(request.coveredBy match {
        case CreateRoutingBudgetRequest.CoveredBy.AvailableBalance(check) =>
          Right(check.exercises)
        case CreateRoutingBudgetRequest.CoveredBy.Empty =>
          Left(ProtoDeserializationError.FieldNotSet("covered_by"))
      })
      createdAt = clock.now
      _ <- store
        .createRoutingBudget(
          budgetId,
          accountId,
          amount,
          checked(exercises, accountId),
          createdAt = createdAt,
          expiresAt = createdAt.plus(TrafficEnforcementService.RoutingBudgetLifetime),
        )
        .leftWiden[RpcError]
    } yield CreateRoutingBudgetResponse()

    result.value
  }

  /** Delete what's left of the budget, if it's still there. */
  def releaseRoutingBudget(request: ReleaseRoutingBudgetRequest)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Either[RpcError, ReleaseRoutingBudgetResponse]] = {
    val result = for {
      budgetId <- parsed(
        ProtoConverter.UuidConverter.fromProtoPrimitive(request.budgetId, "budget_id")
      )
      _ <- store.deleteRoutingBudget(budgetId).leftWiden[RpcError]
    } yield ReleaseRoutingBudgetResponse()

    result.value
  }

  private def parseNonEmptyAccountId(accountId: String): ParsingResult[AccountId] =
    for {
      // Check this first so an empty id gets a clearer error.
      nonEmptyId <- Either.cond(
        accountId.nonEmpty,
        accountId,
        ProtoDeserializationError.ValueConversionError("account_id", "must not be empty"),
      )
      id <- AccountId.fromProtoPrimitive(nonEmptyId, "account_id")
    } yield id

  private def parseRegistrationId(registrationId: String): ParsingResult[UUID] =
    ProtoConverter.UuidConverter.fromProtoPrimitive(registrationId, "registration_id")

  private def parseCorrelationKey(
      changeIdHash: String,
      submissionId: String,
  ): ParsingResult[CorrelationKey] =
    for {
      hash <- LfHash
        .fromString(changeIdHash)
        .leftMap(ProtoDeserializationError.ValueConversionError("change_id_hash", _))
      submission <- Either.cond(
        submissionId.nonEmpty,
        submissionId,
        ProtoDeserializationError.FieldNotSet("submission_id"),
      )
    } yield CorrelationKey(hash, submission)

  /** Update the account state for the given account ID */
  def updateAccount(request: UpdateAccountRequest)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Either[RpcError, UpdateAccountResponse]] = {
    def processBalanceDelta(accountId: AccountId, balanceDelta: Long) = for {
      eventId <- parsed(EventId.fromProtoPrimitive(request.deduplicationId))
      // Reserved is only a snapshot, so a separate read is fine. We read first so a failed read
      // can't fail an update that already committed.
      reserved <- store.reservedAmounts(Set(accountId), clock.now).leftWiden[RpcError]
      newBalance <- store
        .persistTrafficDelta(
          accountId,
          eventId,
          EventSource.TeaAPI,
          // Use TrafficDelta.creditDelta regardless of the sign of balanceDelta, on purpose. This endpoint allows to move the
          // "totalCredit" value on the balance "up and down". It does not change the "totalDebit"
          // value, which is updated when traffic is consumed on Ledger and attributed to this account.
          // This also avoids getting the account stuck: if the absolute value of `balanceDelta` was added
          // to either "totalCredit" or "totalDebit" depending on its sign,
          // an `updateAccount(Long.MaxValue)` followed by a `updateAccount(-Long.MaxValue)` would max out both
          // totals and prevent further updates to the account
          TrafficDelta.creditBalanceDelta(balanceDelta),
          clock.now,
        )
        .leftWiden[RpcError]
    } yield UpdateAccountResponse(
      newBalance.map(accountState =>
        GetAccountResponse(
          accountState.account.unwrap,
          accountState.balance,
          reserved.getOrElse(accountId, NonNegativeLong.zero).value,
        )
      )
    )

    val result = for {
      accountId <- EitherT.fromEither[FutureUnlessShutdown](
        AccountId
          .fromProtoPrimitive(request.accountId, "account_id")
          .leftMap[RpcError](ProtoDeserializationFailure.Wrap(_))
      )
      response <- request.balanceDelta match {
        case Some(balanceDelta) => processBalanceDelta(accountId, balanceDelta)
        case None => EitherT.rightT[FutureUnlessShutdown, RpcError](UpdateAccountResponse(None))
      }
    } yield response

    result.value
  }

  /** List accounts with a stored balance, ordered by account ID. */
  def listAccounts(request: ListAccountsRequest)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Either[RpcError, ListAccountsResponse]] = {
    val result = for {
      pageSize <- parsed(TrafficEnforcementService.parsePageSize(request.pageSize))
      prefix <- parsed(
        request.accountIdPrefix
          .filter(_.nonEmpty)
          .traverse(AccountId.prefixFromProtoPrimitive(_, "account_id_prefix/accountIdPrefix"))
      )
      after <- parsed(TrafficEnforcementService.decodePageToken(request.pageToken))
      // Fetch one more for lookahead and decision on the nextPageToken
      fetched <- store.listBalances(prefix, after, pageSize + 1).leftWiden[RpcError]
      page = fetched.take(pageSize)
      reserved <- store
        .reservedAmounts(page.map(_.account).toSet, clock.now)
        .leftWiden[RpcError]
      nextPageToken = TrafficEnforcementService.encodePageToken(
        page.lastOption
          .filter(_ => fetched.sizeIs > pageSize)
          .map(_.account)
      )
    } yield ListAccountsResponse(
      accounts = page.map(state =>
        GetAccountResponse(
          state.account.unwrap,
          state.balance,
          reserved.getOrElse(state.account, NonNegativeLong.zero).value,
        )
      ),
      nextPageToken = nextPageToken,
    )

    result.value
  }

  def prune(request: PruneRequest)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Either[RpcError, PruneResponse]] = {

    val result: EitherT[FutureUnlessShutdown, RpcError, PruneResponse] = for {
      ts <- parsed(
        ProtoConverter
          .parseRequired(
            CantonTimestamp.fromProtoTimestamp,
            "before_or_at",
            request.beforeOrAt,
          )
      )
      safeBeforeOrAt = clock.now.minus(minimumPruningRetention.asJava)
      _ <- EitherT.cond[FutureUnlessShutdown](
        ts <= safeBeforeOrAt,
        (),
        UnsafeToPrune.Reject(ts, safeBeforeOrAt, minimumPruningRetention): RpcError,
      )
      pruneResult <- store.prune(ts).leftWiden[RpcError]
    } yield {
      metrics.markPrunedRows("events", pruneResult.events)
      metrics.markPrunedRows("correlations", pruneResult.correlations)
      metrics.markPrunedRows("uncharged_completions", pruneResult.unchargedCompletions)
      metrics.markPrunedRows("routing_budgets", pruneResult.routingBudgets)
      PruneResponse(
        prunedEventCount = pruneResult.events,
        prunedCorrelationCount = pruneResult.correlations,
        prunedUnchargedCompletionCount = pruneResult.unchargedCompletions,
      )
    }

    result.value
  }

  private def parsed[A](result: ParsingResult[A])(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, RpcError, A] =
    EitherT.fromEither[FutureUnlessShutdown](
      result.leftMap[RpcError](ProtoDeserializationFailure.Wrap(_))
    )
}

object TrafficEnforcementService {
  // Expiry only frees budgets that weren't released. Routing normally finishes well within
  // ten minutes. If it takes longer, later sends are reserved without a balance check.
  val RoutingBudgetLifetime: Duration = Duration.ofMinutes(10)

  val MaxListAccountsPageSize: Int = 1000
  private val DefaultListAccountsPageSize: Int = 100
  private val PageTokenField: String = "page_token/pageToken"
  private val PageSizeField: String = "page_size/pageSize"

  private[tea] def decodePageToken(pageTokenO: Option[String]): ParsingResult[Option[AccountId]] =
    pageTokenO.filter(_.nonEmpty).traverse { pageToken =>
      def invalid(details: String) =
        ProtoDeserializationError
          .ValueConversionError(PageTokenField, s"Invalid page token: $details")
      for {
        decodedBytes <- Try(
          Base64.getUrlDecoder.decode(pageToken.getBytes(StandardCharsets.UTF_8))
        ).toEither.leftMap(err => invalid(s"failed base64 decoding: ${err.getMessage}"))
        payload <- Try(ListAccountsPageTokenPayload.parseFrom(decodedBytes)).toEither
          .leftMap(err => invalid(s"failed proto decoding: ${err.getMessage}"))
        accountId <- AccountId
          .fromLegacyFormat(payload.accountIdLowerBoundExcl)
          .leftMap(err => invalid(err.message))
      } yield accountId
    }

  private[tea] def encodePageToken(lastAccountO: Option[AccountId]): Option[String] =
    lastAccountO.map { lastAccount =>
      Base64.getUrlEncoder.encodeToString(
        ListAccountsPageTokenPayload(accountIdLowerBoundExcl = lastAccount.unwrap).toByteArray
      )
    }

  private def parsePageSize(pageSizeO: Option[Int]): ParsingResult[Int] =
    pageSizeO
      .fold[ParsingResult[Int]](Right(DefaultListAccountsPageSize)) { pageSize =>
        Either.cond(
          pageSize > 0 && pageSize <= MaxListAccountsPageSize,
          pageSize,
          ProtoDeserializationError.ValueConversionError(
            PageSizeField,
            s"must be between 1 and the maximum allowed page size ($MaxListAccountsPageSize), but was $pageSize",
          ),
        )
      }

  final case class SelfFunding(paymasters: Set[PartyId], maxOverdraft: NonNegativeLong)

  object SelfFunding {
    def fromConfig(topUp: TopUpConfig): Option[SelfFunding] = topUp match {
      case damlCredit: TopUpConfig.DamlCredit if damlCredit.selfFundedPurchases.enabled =>
        Some(
          SelfFunding(
            damlCredit.paymasters.forgetNE,
            damlCredit.selfFundedPurchases.maxOverdraft,
          )
        )
      case _ => None
    }
  }
}
