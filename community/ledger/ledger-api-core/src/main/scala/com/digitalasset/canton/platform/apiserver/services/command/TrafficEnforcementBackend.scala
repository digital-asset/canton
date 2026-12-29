// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.apiserver.services.command

import cats.data.EitherT
import cats.syntax.bifunctor.*
import com.digitalasset.base.error.RpcError
import com.digitalasset.canton.LfPartyId
import com.digitalasset.canton.concurrent.ExecutionContextIdlenessExecutorService
import com.digitalasset.canton.config.CantonRequireTypes.InstanceName
import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.config.RequireTypes.{Port, PositiveDouble}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.ledger.participant.state.ChangeId
import com.digitalasset.canton.ledger.participant.state.SyncService.CostEstimateWithReassignments
import com.digitalasset.canton.lifecycle.{
  FlagCloseable,
  FutureUnlessShutdown,
  LifeCycle,
  UnlessShutdown,
}
import com.digitalasset.canton.logging.{ErrorLoggingContext, NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.metrics.*
import com.digitalasset.canton.networking.grpc.GrpcError
import com.digitalasset.canton.platform.apiserver.client.RichTrafficServiceClient
import com.digitalasset.canton.platform.apiserver.services.metrics.TrafficEnforcementMetrics
import com.digitalasset.canton.platform.config.{
  AccountSynchronizerRule,
  TopUpConfig,
  TrafficEnforcementServerConfig,
}
import com.digitalasset.canton.tea.v1.CheckEstimatedCostRequest.CoveredBy.AvailableBalance
import com.digitalasset.canton.tea.v1.RegisterSubmissionRequest.ChargedAccount
import com.digitalasset.canton.tea.v1.RegisterSubmissionRequest.ChargedAccount.CoveredBy
import com.digitalasset.canton.tea.v1.{
  AvailableBalanceCheck,
  CheckEstimatedCostRequest,
  CreateRoutingBudgetRequest,
  FromRoutingBudget,
  RegisterSubmissionRequest,
  ReleaseRoutingBudgetRequest,
  ReleaseSubmissionRequest,
  TransactionExercise,
}
import com.digitalasset.canton.tea.{AccountId, TrafficEnforcementErrors}
import com.digitalasset.canton.topology.PhysicalSynchronizerId
import com.digitalasset.canton.topology.client.TopologySnapshot
import com.digitalasset.canton.tracing.Spanning.SpanWrapper
import com.digitalasset.canton.tracing.{Spanning, TraceContext}
import com.digitalasset.canton.util.ShowUtil.*
import com.digitalasset.canton.util.{EitherTUtil, EitherUtil, MonadUtil}
import com.digitalasset.daml.lf.data.Ref
import com.digitalasset.nonempty.NonEmpty
import io.opentelemetry.api.trace.Tracer

import java.util.UUID
import scala.concurrent.ExecutionContext
import scala.util.control.NonFatal

trait TrafficEnforcementBackend {

  /** Stores the account to charge and reserves `trafficCost` until `maxSequencingTime` plus a
    * margin. When enforcement is enabled, TEA checks that the available balance covers the cost. If
    * the submission has a routing budget, TEA moves the cost out of that budget instead. Called
    * just before sending the confirmation request. TEA errors return as `Left`, not failed futures.
    *
    * Returns the registration id once TEA has stored the correlation, so the caller can release it.
    * Also returns it if we let the submission through after a failure where TEA might have stored
    * it. Returns `None` if we let the submission through after TEA refused the registration.
    */
  def registerSubmission(
      info: SubmissionAccountingInfo,
      trafficCost: Long,
      maxSequencingTime: CantonTimestamp,
      exercisesO: Option[SubmittedExercises],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, RpcError, Option[UUID]]

  /** Deletes the correlation with this registration id. We only log a warning on failure. */
  def releaseSubmission(
      changeId: ChangeId,
      submissionId: Ref.SubmissionId,
      registrationId: UUID,
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit]

  /** Checks if the selected account's available balance covers the request cost estimate, scaled
    * using [[scaleEstimate]], without storing anything. Used during interactive preparation. TEA
    * errors return as `Left`, not failed futures.
    */
  def checkEstimatedCost(
      accounting: SubmissionAccounting,
      estimate: CostEstimateWithReassignments,
      exercisesO: Option[SubmittedExercises],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, RpcError, Unit]

  /** Checks that the selected account's available balance covers the scaled request cost estimate
    * and reserves that amount for the transaction and its reassignments. Returns the routing budget
    * id so the caller can release any unused amount.
    */
  def reserveRoutingBudget(
      accounting: SubmissionAccounting,
      estimate: CostEstimateWithReassignments,
      exercisesO: Option[SubmittedExercises],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, RpcError, UUID]

  /** Deletes what's left of the routing budget. We only log a warning on failure. */
  def releaseRoutingBudget(budgetId: UUID)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Unit]

  /** Rejects the request if any of these synchronizers has traffic control enabled and the selected
    * account isn't allowed to use it, or if we can't check whether traffic control is enabled.
    * Requests using the admin fallback or no account always pass.
    */
  def checkAccountSynchronizerPermissions(
      accounting: SubmissionAccounting,
      synchronizers: Set[PhysicalSynchronizerId],
      trafficControlEnabled: PhysicalSynchronizerId => EitherT[
        FutureUnlessShutdown,
        String,
        Boolean,
      ],
  )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, RpcError, Unit]

  /** Whether we need to check the balance in [[checkEstimatedCost]] and [[reserveRoutingBudget]].
    * If not, callers can skip estimation.
    */
  def checksBalance(accounting: SubmissionAccounting): Boolean =
    enforceCostOnSubmissions && (accounting.selection match {
      case _: TrafficAccountSelection.Explicit | _: TrafficAccountSelection.FallbackParty => true
      case _: TrafficAccountSelection.AdminFallback | TrafficAccountSelection.NoAccount => false
    })

  /** Multiplies an estimated cost by the configured estimate multiplier, rounded up. */
  def scaleEstimate(cost: Long): Long

  def enforceCostOnSubmissions: Boolean

  def adminParty: LfPartyId

  def trafficServiceClient: RichTrafficServiceClient
}

/** Service used for enforcing user-level traffic limits on the participant node, as part of
  * submission requests in the Phase 1 of the Canton protocol.
  *
  * @param enforceCostOnSubmissions
  *   Whether to enforce traffic limits when registering a submission. When enabled, TEA checks the
  *   available balance or uses the submission's routing budget. When disabled, we still register
  *   the submission without either check.
  * @param rejectMultiPartySubmissions
  *   Whether to reject submissions without an account whose actAs has more than one party (or
  *   none), instead of registering them with a no-account marker.
  * @param allowSubmissionsOnDegradation
  *   Whether to let submissions proceed if account lookup or registration fails without a response
  *   from the traffic service. Correlation conflicts and refusals still fail the submission.
  *   No-account marker writes are always best effort.
  * @param estimateMultiplier
  *   Scales estimated costs before they're checked or returned to clients.
  * @param selfFundedPurchases
  *   Whether a transaction can pay for itself with the traffic it credits to the account. If TEA
  *   rejects a request for insufficient balance, we retry it with the transaction's exercises so
  *   TEA can take those credits into account.
  * @param trafficServiceClient
  *   The traffic service client used to communicate with the traffic enforcement server.
  * @param accountSynchronizerPermissions
  *   The synchronizers each account may submit to. Accounts without a rule are unrestricted.
  */
class TrafficEnforcementBackendImpl(
    override val enforceCostOnSubmissions: Boolean,
    rejectMultiPartySubmissions: Boolean,
    allowSubmissionsOnDegradation: Boolean,
    estimateMultiplier: PositiveDouble,
    selfFundedPurchases: Boolean,
    override val trafficServiceClient: RichTrafficServiceClient,
    override val adminParty: LfPartyId,
    accountSynchronizerPermissions: Map[AccountId, AccountSynchronizerRule],
    metrics: TrafficEnforcementMetrics,
    override val timeouts: ProcessingTimeout,
    override val loggerFactory: NamedLoggerFactory,
)(implicit ec: ExecutionContext, tracer: Tracer)
    extends TrafficEnforcementBackend
    with NamedLogging
    with FlagCloseable
    with Spanning {

  override def registerSubmission(
      info: SubmissionAccountingInfo,
      trafficCost: Long,
      maxSequencingTime: CantonTimestamp,
      exercisesO: Option[SubmittedExercises],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, RpcError, Option[UUID]] = {
    implicit val errorLoggingContext: ErrorLoggingContext =
      ErrorLoggingContext.fromTracedLogger(logger)
    metrics.enforcementCheckDuration.timeEitherFUSWithLabels(
      withSpan(TrafficEnforcementBackend.RegisterSubmissionSpanName) { spanTraceContext => span =>
        register(info, trafficCost, maxSequencingTime, exercisesO, span)(
          spanTraceContext,
          errorLoggingContext,
        )
      },
      labelMapping = TrafficEnforcementBackend.labelMapping,
      failedStatus = TrafficEnforcementOutcome.Failed,
    )
  }

  private def register(
      info: SubmissionAccountingInfo,
      trafficCost: Long,
      maxSequencingTime: CantonTimestamp,
      exercisesO: Option[SubmittedExercises],
      span: SpanWrapper,
  )(implicit
      traceContext: TraceContext,
      errorLoggingContext: ErrorLoggingContext,
  ): EitherT[FutureUnlessShutdown, RpcError, Option[UUID]] = {
    val registrationId = UUID.randomUUID()
    logger.debug(
      s"Registering submission ${info.submissionId} (registration $registrationId) with ${info.accounting.selection}, routingBudget: ${info.accounting.routingBudget}, trafficCost: $trafficCost, maxSequencingTime: $maxSequencingTime"
    )
    def send(
        accountId: Option[String],
        coveredBy: CoveredBy,
        outcome: String,
        reason: Option[String],
    ): EitherT[FutureUnlessShutdown, RpcError, Option[UUID]] =
      sendRegistration(
        info,
        registrationId,
        RegisterSubmissionRequest(
          changeIdHash = info.changeId.hash.toHexString,
          submissionId = info.submissionId,
          account = accountId.map(
            ChargedAccount(
              _,
              trafficCost,
              maxSequencingTime = Some(maxSequencingTime.toProtoTimestamp),
              coveredBy = coveredBy,
            )
          ),
          registrationId = registrationId.toString,
        ),
        exercisesO,
        span,
        outcome,
        reason,
      )

    def forAccount(
        accountId: String
    ): EitherT[FutureUnlessShutdown, RpcError, Option[UUID]] =
      if (enforceCostOnSubmissions)
        send(
          Some(accountId),
          info.accounting.routingBudget
            .map(budgetId => CoveredBy.CheckRoutingBudget(FromRoutingBudget(budgetId.toString)))
            .getOrElse(CoveredBy.CheckAvailable(AvailableBalanceCheck(Seq.empty))),
          TrafficEnforcementOutcome.Accepted,
          None,
        )
      else
        send(
          Some(accountId),
          CoveredBy.Empty,
          TrafficEnforcementOutcome.Skipped,
          Some(TrafficEnforcementOutcome.EnforcementDisabled),
        )

    info.accounting.selection match {
      case TrafficAccountSelection.Explicit(accountId) => forAccount(accountId.unwrap)
      case TrafficAccountSelection.FallbackParty(party) => forAccount(party)
      case TrafficAccountSelection.AdminFallback(admin) =>
        logger.debug(
          show"Skipping traffic enforcement validation for participant admin party: $admin"
        )
        send(
          Some(admin),
          CoveredBy.Empty,
          TrafficEnforcementOutcome.Skipped,
          Some(TrafficEnforcementOutcome.AdminParty),
        )
      case TrafficAccountSelection.NoAccount if rejectMultiPartySubmissions =>
        EitherT.leftT[FutureUnlessShutdown, Option[UUID]](
          rejectNoAccount(
            span,
            show"Traffic enforcement rejected submission with non-singleton actAs parties: ${info.changeId.actAs.toSeq}",
          ): RpcError
        )
      case TrafficAccountSelection.NoAccount =>
        logger.info(
          show"Skipping traffic enforcement validation due to non-singleton actAs parties: ${info.changeId.actAs.toSeq}"
        )
        send(
          None,
          CoveredBy.Empty,
          TrafficEnforcementOutcome.Skipped,
          Some(TrafficEnforcementOutcome.NonSingletonActAs),
        )
    }
  }

  private def sendRegistration(
      info: SubmissionAccountingInfo,
      registrationId: UUID,
      request: RegisterSubmissionRequest,
      exercisesO: Option[SubmittedExercises],
      span: SpanWrapper,
      successOutcome: String,
      successReason: Option[String],
  )(implicit
      traceContext: TraceContext,
      errorLoggingContext: ErrorLoggingContext,
  ): EitherT[FutureUnlessShutdown, RpcError, Option[UUID]] =
    EitherT(trafficServiceClient.registerSubmission(request).value.flatMap {
      case Right(_) =>
        recordOutcome(span, successOutcome, successReason)
        FutureUnlessShutdown.pure(Right(Some(registrationId)))
      case Left(grpcError) =>
        registrationFailure(info, registrationId, request, exercisesO, grpcError, span)
    })

  private def creditExercises(
      exercisesO: Option[SubmittedExercises]
  )(implicit traceContext: TraceContext): Option[NonEmpty[Seq[TransactionExercise]]] =
    exercisesO.flatMap { exercises =>
      exercises.toProto match {
        case Left(error) =>
          logger.warn(
            s"Skipping self-funded purchase retry because exercise serialization failed: $error"
          )
          None
        case Right(proto) => NonEmpty.from(proto)
      }
    }

  private def registrationFailure(
      info: SubmissionAccountingInfo,
      registrationId: UUID,
      request: RegisterSubmissionRequest,
      exercisesO: Option[SubmittedExercises],
      grpcError: GrpcError,
      span: SpanWrapper,
  )(implicit
      traceContext: TraceContext,
      errorLoggingContext: ErrorLoggingContext,
  ): FutureUnlessShutdown[Either[RpcError, Option[UUID]]] = {
    val teaErrorId = grpcError.decodedCantonError.map(_.code.id)
    val mightBeStored = TrafficEnforcementBackend.outcomeUnknown(grpcError)
    val degradedRegistration = Option.when(mightBeStored)(registrationId)

    def reject(
        outcome: String,
        reason: String,
    ): FutureUnlessShutdown[Either[RpcError, Option[UUID]]] = {
      recordOutcome(span, outcome, Some(reason))
      val release =
        if (mightBeStored)
          releaseSubmission(info.changeId, info.submissionId, registrationId)
        else FutureUnlessShutdown.unit
      release.map(_ => Left(RichTrafficServiceClient.normalizeTeaErrorToRpcError(grpcError)))
    }

    request.account.map(_.accountId) match {
      case _ if teaErrorId.contains(TrafficEnforcementErrors.CorrelationConflict.id) =>
        reject(TrafficEnforcementOutcome.Rejected, TrafficEnforcementOutcome.CorrelationConflict)
      case None =>
        // If the marker is lost, the completion only logs a missing-correlation warning.
        degrade(
          span,
          grpcError,
          TrafficEnforcementOutcome.MarkerWriteFailed,
          s"Failed to store the no-account marker for submission ${request.submissionId};" +
            " allowing the submission to proceed without it.",
        )
        FutureUnlessShutdown.pure(Right(degradedRegistration))
      case Some(_) if teaErrorId.contains(TrafficEnforcementErrors.InsufficientBalance.id) =>
        // Resubmit the request with its exercises if self-funded purchases are allowed.
        Option
          .when(selfFundedPurchases)(creditExercises(exercisesO))
          .flatten
          .fold(
            reject(
              TrafficEnforcementOutcome.Rejected,
              TrafficEnforcementOutcome.InsufficientBalance,
            )
          ) { exercises =>
            logger.debug(
              s"Registering submission ${request.submissionId} again with its exercises, " +
                s"since the available balance doesn't cover its cost"
            )
            sendRegistration(
              info = info,
              registrationId = registrationId,
              request = request.update(_.account.checkAvailable.exercises := exercises),
              exercisesO = None,
              span = span,
              successOutcome = TrafficEnforcementOutcome.Accepted,
              successReason = Some(TrafficEnforcementOutcome.SelfFundedPurchase),
            ).value
          }
      case Some(_) if teaErrorId.contains(TrafficEnforcementErrors.OverdraftLimitExceeded.id) =>
        reject(TrafficEnforcementOutcome.Rejected, TrafficEnforcementOutcome.OverdraftLimitExceeded)
      case Some(accountId)
          if TrafficEnforcementBackend.allowsSubmissionOnLookupFailure(
            allowSubmissionsOnDegradation,
            grpcError,
          ) =>
        degrade(
          span,
          grpcError,
          TrafficEnforcementOutcome.LookupUnavailable,
          s"Traffic enforcement submission registration failed for account $accountId;" +
            " degrading and allowing the submission to proceed without a balance check.",
        )
        FutureUnlessShutdown.pure(Right(degradedRegistration))
      case Some(_) =>
        span.recordException(grpcError.asRuntimeException)
        reject(TrafficEnforcementOutcome.Failed, TrafficEnforcementOutcome.LookupFailed)
    }
  }

  override def releaseSubmission(
      changeId: ChangeId,
      submissionId: Ref.SubmissionId,
      registrationId: UUID,
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] =
    warnOnReleaseFailure(
      s"Failed to release the traffic correlation of submission $submissionId (registration $registrationId); it stays until pruned."
    )(
      trafficServiceClient.releaseSubmission(
        ReleaseSubmissionRequest(
          changeIdHash = changeId.hash.toHexString,
          submissionId = submissionId,
          registrationId = registrationId.toString,
        )
      )
    )

  override def releaseRoutingBudget(budgetId: UUID)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Unit] =
    warnOnReleaseFailure(
      s"Failed to release routing budget $budgetId; it stops counting when it expires."
    )(trafficServiceClient.releaseRoutingBudget(ReleaseRoutingBudgetRequest(budgetId.toString)))

  /** A failed or aborted release must not hide the original submission result. */
  private def warnOnReleaseFailure[A](failureMessage: String)(
      release: EitherT[FutureUnlessShutdown, GrpcError, A]
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] =
    release
      .fold(
        grpcError => logger.warn(s"$failureMessage\n$grpcError"),
        _ => (),
      )
      .recover { case NonFatal(e) =>
        logger.warn(failureMessage, e)
        UnlessShutdown.unit
      }
      .transformOnShutdown(())

  private def degrade(
      span: SpanWrapper,
      grpcError: GrpcError,
      reason: String,
      message: String,
  )(implicit traceContext: TraceContext): Unit = {
    logger.warn(s"$message\n$grpcError")
    recordOutcome(span, TrafficEnforcementOutcome.Degraded, Some(reason))
    span.recordException(grpcError.asRuntimeException)
  }

  override def checkEstimatedCost(
      accounting: SubmissionAccounting,
      estimate: CostEstimateWithReassignments,
      exercisesO: Option[SubmittedExercises],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, RpcError, Unit] = {
    implicit val errorLoggingContext: ErrorLoggingContext =
      ErrorLoggingContext.fromTracedLogger(logger)
    val trafficCost = scaleEstimate(estimate.requestTotal.value)
    metrics.enforcementCheckDuration.timeEitherFUSWithLabels(
      withSpan(TrafficEnforcementBackend.CheckEstimatedCostSpanName) {
        implicit traceContext => span =>
          runBalanceCheck(accounting, exercisesO, span, new CheckEstimate(trafficCost))
      },
      labelMapping = TrafficEnforcementBackend.labelMapping,
      failedStatus = TrafficEnforcementOutcome.Failed,
    )
  }

  override def reserveRoutingBudget(
      accounting: SubmissionAccounting,
      estimate: CostEstimateWithReassignments,
      exercisesO: Option[SubmittedExercises],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, RpcError, UUID] = {
    implicit val errorLoggingContext: ErrorLoggingContext =
      ErrorLoggingContext.fromTracedLogger(logger)
    val operation = new ReserveBudget(scaleEstimate(estimate.requestTotal.value))
    metrics.enforcementCheckDuration.timeEitherFUSWithLabels(
      withSpan(TrafficEnforcementBackend.ReserveRoutingBudgetSpanName) {
        implicit traceContext => span =>
          runBalanceCheck(accounting, exercisesO, span, operation).map(_ => operation.budgetId)
      },
      labelMapping = TrafficEnforcementBackend.labelMapping,
      failedStatus = TrafficEnforcementOutcome.Failed,
    )
  }

  // Compute in decimal, because in Double 100 * 1.1 rounds up to 111.
  override def scaleEstimate(cost: Long): Long =
    (BigDecimal(cost) * BigDecimal(estimateMultiplier.value))
      .setScale(0, BigDecimal.RoundingMode.CEILING)
      .min(BigDecimal(Long.MaxValue))
      .toLong

  override def checkAccountSynchronizerPermissions(
      accounting: SubmissionAccounting,
      synchronizers: Set[PhysicalSynchronizerId],
      trafficControlEnabled: PhysicalSynchronizerId => EitherT[
        FutureUnlessShutdown,
        String,
        Boolean,
      ],
  )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, RpcError, Unit] = {
    implicit val errorLoggingContext: ErrorLoggingContext =
      ErrorLoggingContext.fromTracedLogger(logger)

    def checkTrafficControl(
        accountId: AccountId,
        psid: PhysicalSynchronizerId,
    ): EitherT[FutureUnlessShutdown, RpcError, Unit] = {
      def lookupFailed(reason: String, throwableO: Option[Throwable]): RpcError =
        TrafficEnforcementErrors.TrafficControlLookupFailed
          .Reject(psid.toProtoPrimitive, reason, throwableO)

      // We handle lookup failures here so the error log includes the synchronizer ID.
      EitherTUtil
        .liftFailedFuture(
          trafficControlEnabled(psid).leftMap(lookupFailed(_, None)).value,
          error => lookupFailed(error.toString, Some(error)),
        )
        .subflatMap(enabled =>
          EitherUtil.condUnit(
            !enabled,
            TrafficEnforcementErrors.AccountSynchronizerPermissionDenied
              .Reject(accountId.unwrap, psid.logical.toProtoPrimitive),
          )
        )
    }

    def checkAccount(accountId: AccountId): EitherT[FutureUnlessShutdown, RpcError, Unit] =
      accountSynchronizerPermissions.get(accountId) match {
        case None => EitherTUtil.unitUS
        case Some(rule) =>
          val excluded = synchronizers.view.filterNot(psid => rule.permits(psid.logical))
          MonadUtil.sequentialTraverse_(excluded)(checkTrafficControl(accountId, _))
      }

    accounting.selection match {
      case TrafficAccountSelection.Explicit(accountId) => checkAccount(accountId)
      case TrafficAccountSelection.FallbackParty(party) => checkAccount(AccountId.tryCreate(party))
      case _: TrafficAccountSelection.AdminFallback | TrafficAccountSelection.NoAccount =>
        EitherTUtil.unitUS
    }
  }

  private sealed trait BalanceCheck {
    def amount: Long
    def description: String

    def send(accountId: String, check: AvailableBalanceCheck)(implicit
        traceContext: TraceContext
    ): EitherT[FutureUnlessShutdown, GrpcError, Unit]

    def beforeReject(error: GrpcError)(implicit
        traceContext: TraceContext
    ): FutureUnlessShutdown[Unit]
  }

  private final class CheckEstimate(override val amount: Long) extends BalanceCheck {
    override val description: String = "check of the estimated cost"

    override def send(accountId: String, check: AvailableBalanceCheck)(implicit
        traceContext: TraceContext
    ): EitherT[FutureUnlessShutdown, GrpcError, Unit] =
      trafficServiceClient
        .checkEstimatedCost(CheckEstimatedCostRequest(accountId, amount, AvailableBalance(check)))
        .map(_ => ())

    override def beforeReject(error: GrpcError)(implicit
        traceContext: TraceContext
    ): FutureUnlessShutdown[Unit] = FutureUnlessShutdown.unit
  }

  private final class ReserveBudget(override val amount: Long) extends BalanceCheck {
    val budgetId: UUID = UUID.randomUUID()

    override val description: String = s"creation of routing budget $budgetId"

    override def send(accountId: String, check: AvailableBalanceCheck)(implicit
        traceContext: TraceContext
    ): EitherT[FutureUnlessShutdown, GrpcError, Unit] =
      trafficServiceClient
        .createRoutingBudget(
          CreateRoutingBudgetRequest(
            budgetId = budgetId.toString,
            accountId = accountId,
            amount = amount,
            coveredBy = CreateRoutingBudgetRequest.CoveredBy.AvailableBalance(check),
          )
        )
        .map(_ => ())

    /** We release the budget if TEA might have created it before the request failed. */
    override def beforeReject(error: GrpcError)(implicit
        traceContext: TraceContext
    ): FutureUnlessShutdown[Unit] =
      if (TrafficEnforcementBackend.outcomeUnknown(error)) releaseRoutingBudget(budgetId)
      else FutureUnlessShutdown.unit
  }

  private def runBalanceCheck(
      accounting: SubmissionAccounting,
      exercisesO: Option[SubmittedExercises],
      span: SpanWrapper,
      operation: BalanceCheck,
  )(implicit
      traceContext: TraceContext,
      errorLoggingContext: ErrorLoggingContext,
  ): EitherT[FutureUnlessShutdown, RpcError, Unit] = {
    logger.debug(
      s"Validating traffic enforcement for ${accounting.selection}, trafficCost: ${operation.amount}"
    )
    def validateBalance(accountId: String): EitherT[FutureUnlessShutdown, RpcError, Unit] =
      if (enforceCostOnSubmissions)
        EitherT(checkBalanceWithRetry(accountId, exercisesO, span, operation))
      else
        EitherT.pure(
          recordOutcome(
            span,
            TrafficEnforcementOutcome.Skipped,
            Some(TrafficEnforcementOutcome.EnforcementDisabled),
          )
        )

    accounting.selection match {
      case TrafficAccountSelection.AdminFallback(admin) =>
        logger.debug(
          show"Skipping traffic enforcement validation for participant admin party: $admin"
        )
        recordOutcome(
          span,
          TrafficEnforcementOutcome.Skipped,
          Some(TrafficEnforcementOutcome.AdminParty),
        )
        EitherT.pure(())
      case TrafficAccountSelection.Explicit(accountId) => validateBalance(accountId.unwrap)
      case TrafficAccountSelection.FallbackParty(party) => validateBalance(party)
      case TrafficAccountSelection.NoAccount if rejectMultiPartySubmissions =>
        EitherT.leftT[FutureUnlessShutdown, Unit](
          rejectNoAccount(
            span,
            "Traffic enforcement rejected submission with non-singleton actAs parties",
          ): RpcError
        )
      case TrafficAccountSelection.NoAccount =>
        logger.info(
          "Skipping traffic enforcement validation due to non-singleton actAs parties"
        )
        recordOutcome(
          span,
          TrafficEnforcementOutcome.Skipped,
          Some(TrafficEnforcementOutcome.NonSingletonActAs),
        )
        EitherT.pure(())
    }
  }

  private def rejectNoAccount(span: SpanWrapper, cause: String)(implicit
      errorLoggingContext: ErrorLoggingContext
  ): TrafficEnforcementErrors.MultiPartySubmissionRejected.Reject = {
    recordOutcome(
      span,
      TrafficEnforcementOutcome.Rejected,
      Some(TrafficEnforcementOutcome.MultiPartySubmission),
    )
    TrafficEnforcementErrors.MultiPartySubmissionRejected.Reject(cause)
  }

  private def checkBalanceWithRetry(
      accountId: String,
      exercisesO: Option[SubmittedExercises],
      span: SpanWrapper,
      operation: BalanceCheck,
  )(implicit
      traceContext: TraceContext,
      errorLoggingContext: ErrorLoggingContext,
  ): FutureUnlessShutdown[Either[RpcError, Unit]] = {
    def retryWithCreditsIfApplicable(grpcError: GrpcError) = {
      val shouldRetryWithCredit = selfFundedPurchases &&
        grpcError.decodedCantonError.exists(
          _.code.id == TrafficEnforcementErrors.InsufficientBalance.id
        )

      Option
        .when(shouldRetryWithCredit)(creditExercises(exercisesO))
        .flatten
        .fold(
          EitherT.leftT[FutureUnlessShutdown, Option[String]](grpcError)
        ) { exercises =>
          logger.debug(
            s"Retrying the ${operation.description} for account $accountId with the transaction's exercises, since the available balance doesn't cover it"
          )
          operation
            .send(accountId, AvailableBalanceCheck(exercises))
            .map[Option[String]](_ => Some(TrafficEnforcementOutcome.SelfFundedEstimate))
        }
    }

    operation
      .send(accountId, AvailableBalanceCheck(Seq.empty))
      .map[Option[String]](_ => None)
      .leftFlatMap(retryWithCreditsIfApplicable)
      .value
      .flatMap {
        case Right(reason) =>
          recordOutcome(span, TrafficEnforcementOutcome.Accepted, reason)
          FutureUnlessShutdown.pure(Right(()))
        case Left(grpcError) =>
          handleBalanceCheckFailure(accountId, grpcError, span, operation)
      }
  }

  private def handleBalanceCheckFailure(
      accountId: String,
      grpcError: GrpcError,
      span: SpanWrapper,
      operation: BalanceCheck,
  )(implicit
      traceContext: TraceContext,
      errorLoggingContext: ErrorLoggingContext,
  ): FutureUnlessShutdown[Either[RpcError, Unit]] = {
    val teaErrorId = grpcError.decodedCantonError.map(_.code.id)

    def reject(outcome: String, reason: String): FutureUnlessShutdown[Either[RpcError, Unit]] = {
      recordOutcome(span, outcome, Some(reason))
      operation
        .beforeReject(grpcError)
        .map(_ => Left(RichTrafficServiceClient.normalizeTeaErrorToRpcError(grpcError)))
    }

    teaErrorId match {
      case Some(TrafficEnforcementErrors.InsufficientBalance.id) =>
        reject(
          TrafficEnforcementOutcome.Rejected,
          TrafficEnforcementOutcome.InsufficientBalance,
        )
      case Some(TrafficEnforcementErrors.OverdraftLimitExceeded.id) =>
        reject(TrafficEnforcementOutcome.Rejected, TrafficEnforcementOutcome.OverdraftLimitExceeded)
      case _
          if TrafficEnforcementBackend.allowsSubmissionOnLookupFailure(
            allowSubmissionsOnDegradation,
            grpcError,
          ) =>
        degrade(
          span,
          grpcError,
          TrafficEnforcementOutcome.LookupUnavailable,
          s"Traffic enforcement ${operation.description} failed for account $accountId;" +
            " degrading and allowing the submission to proceed without a balance check.",
        )
        FutureUnlessShutdown.pure(Right(()))
      case _ =>
        span.recordException(grpcError.asRuntimeException)
        reject(TrafficEnforcementOutcome.Failed, TrafficEnforcementOutcome.LookupFailed)
    }
  }

  private def recordOutcome(
      span: SpanWrapper,
      outcome: String,
      reason: Option[String],
  ): Unit = {
    span.setAttribute(TrafficEnforcementOutcome.OutcomeAttribute, outcome)
    reason.foreach(span.setAttribute(TrafficEnforcementOutcome.ReasonAttribute, _))
    metrics.markDecision(outcome, reason)
  }

  override def onClosed(): Unit =
    LifeCycle.close(trafficServiceClient)(logger)
}

object TrafficEnforcementBackend {

  private[command] val RegisterSubmissionSpanName: String =
    "TrafficEnforcementBackend.registerSubmission"
  private[command] val CheckEstimatedCostSpanName: String =
    "TrafficEnforcementBackend.checkEstimatedCost"
  private[command] val ReserveRoutingBudgetSpanName: String =
    "TrafficEnforcementBackend.reserveRoutingBudget"

  /** Let the submission through only when the lookup could not produce an answer, never when the
    * traffic service produced one: a refusal is a deterministic answer, and a client cancellation
    * means there is no submission left to protect.
    */
  private[command] def allowsSubmissionOnLookupFailure(
      allowSubmissionsOnDegradation: Boolean,
      error: GrpcError,
  ): Boolean =
    allowSubmissionsOnDegradation && outcomeUnknown(error) && (error match {
      case gaveUp: GrpcError.GrpcClientGaveUp => !gaveUp.isClientCancellation
      case _ => true
    })

  /** Whether TEA might have stored the registration or routing budget despite the error. */
  private[command] def outcomeUnknown(error: GrpcError): Boolean = error match {
    case _: GrpcError.GrpcServiceUnavailable => true
    case _: GrpcError.GrpcServerError => true
    case _: GrpcError.GrpcClientGaveUp => true
    case _: GrpcError.GrpcClientError => false
    case _: GrpcError.GrpcRequestRefusedByServer => false
    case _: GrpcError.GrpcRequestRefusedAlreadyExists => false
  }

  /** A submission correlation stored by TEA that the caller can release. */
  final case class TrafficRegistration(
      changeId: ChangeId,
      submissionId: Ref.SubmissionId,
      registrationId: UUID,
  )

  def labelMapping[A](result: Either[RpcError, A]): String = result match {
    // Redacted statuses decode without an error id, so we label all internal failures the same.
    case Left(e) if e.code.category.redactDetails => TrafficEnforcementOutcome.Failed
    case Left(e) => e.code.id
    case Right(_) => "success"
  }

  def trafficControlEnabled(
      topologySnapshot: PhysicalSynchronizerId => Either[String, TopologySnapshot]
  )(implicit
      ec: ExecutionContext,
      traceContext: TraceContext,
  ): PhysicalSynchronizerId => EitherT[FutureUnlessShutdown, String, Boolean] =
    psid =>
      for {
        snapshot <- EitherT.fromEither[FutureUnlessShutdown](topologySnapshot(psid))
        parameters <- EitherT(snapshot.findDynamicSynchronizerParameters())
      } yield parameters.parameters.trafficControl.isDefined

  def registerIfEnabled(
      backendO: Option[TrafficEnforcementBackend],
      changeId: ChangeId,
      submissionId: Option[Ref.SubmissionId],
      accounting: SubmissionAccounting,
      trafficCost: Long,
      maxSequencingTime: CantonTimestamp,
      exercisesO: Option[SubmittedExercises],
  )(implicit
      errorLoggingContext: ErrorLoggingContext,
      ec: ExecutionContext,
  ): EitherT[FutureUnlessShutdown, RpcError, Option[TrafficRegistration]] =
    backendO.fold(
      EitherT.rightT[FutureUnlessShutdown, RpcError](Option.empty[TrafficRegistration])
    ) { backend =>
      for {
        info <- EitherT.fromEither[FutureUnlessShutdown](
          SubmissionAccountingInfo.create(changeId, submissionId, accounting).leftWiden[RpcError]
        )
        registrationId <- backend.registerSubmission(
          info,
          trafficCost,
          maxSequencingTime,
          exercisesO,
        )(
          errorLoggingContext.traceContext
        )
      } yield registrationId.map(TrafficRegistration(info.changeId, info.submissionId, _))
    }

  def apply(
      enforceCostOnSubmissions: Boolean,
      rejectMultiPartySubmissions: Boolean,
      allowSubmissionsOnDegradation: Boolean,
      estimateMultiplier: PositiveDouble,
      trafficEnforcementServerConfig: TrafficEnforcementServerConfig,
      accountSynchronizerPermissions: Map[AccountId, AccountSynchronizerRule],
      instanceName: InstanceName,
      ledgerApiPort: Port,
      adminParty: LfPartyId,
      processingTimeout: ProcessingTimeout,
      loggerFactory: NamedLoggerFactory,
      metrics: TrafficEnforcementMetrics,
  )(implicit
      ec: ExecutionContextIdlenessExecutorService,
      tracer: Tracer,
  ): TrafficEnforcementBackendImpl = {
    val trafficServiceClient = trafficEnforcementServerConfig match {
      case internal: TrafficEnforcementServerConfig.Internal =>
        RichTrafficServiceClient.toInternalServer(
          grpcChannelName = internal.processServerNameForInstance(instanceName, ledgerApiPort),
          timeout = processingTimeout,
          accountLookupTimeout = internal.accountLookupTimeout,
          loggerFactory = loggerFactory,
        )
    }

    val selfFundedPurchases = trafficEnforcementServerConfig match {
      case internal: TrafficEnforcementServerConfig.Internal =>
        internal.topUp match {
          case credit: TopUpConfig.DamlCredit => credit.selfFundedPurchases.enabled
          case TopUpConfig.Disabled => false
        }
    }

    new TrafficEnforcementBackendImpl(
      enforceCostOnSubmissions,
      rejectMultiPartySubmissions,
      allowSubmissionsOnDegradation,
      estimateMultiplier,
      selfFundedPurchases,
      trafficServiceClient,
      adminParty,
      accountSynchronizerPermissions,
      metrics,
      processingTimeout,
      loggerFactory,
    )
  }
}
