// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.sequencing.client

import cats.Monad
import cats.data.{EitherT, Nested}
import cats.implicits.catsSyntaxOptionId
import cats.syntax.alternative.*
import cats.syntax.either.*
import cats.syntax.eq.*
import cats.syntax.traverse.*
import com.daml.metrics.Timed
import com.daml.metrics.api.MetricsContext
import com.daml.metrics.api.MetricsContext.withExtraMetricLabels
import com.daml.nameof.NameOf.functionFullName
import com.digitalasset.canton.concurrent.FutureSupervisor
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveInt}
import com.digitalasset.canton.config.{LoggingConfig, ProcessingTimeout, TestingConfigInternal}
import com.digitalasset.canton.crypto.signer.SyncCryptoSigner.SigningTimestampOverrides
import com.digitalasset.canton.crypto.{
  HashPurpose,
  SyncCryptoApi,
  SyncCryptoClient,
  SynchronizerSnapshotSyncCryptoApi,
}
import com.digitalasset.canton.data.{CantonTimestamp, LogicalUpgradeTime, SynchronizerPredecessor}
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.error.FatalError
import com.digitalasset.canton.health.{
  CloseableHealthComponent,
  ComponentHealthState,
  DelegatingMutableHealthComponent,
  HealthComponent,
  HealthQuasiComponent,
}
import com.digitalasset.canton.lifecycle.*
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.LifeCycle.toCloseableOption
import com.digitalasset.canton.lifecycle.UnlessShutdown.{AbortedDueToShutdown, Outcome}
import com.digitalasset.canton.logging.pretty.{
  CantonPrettyPrinter,
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.logging.{
  ErrorLoggingContext,
  NamedLoggerFactory,
  NamedLogging,
  TracedLogger,
}
import com.digitalasset.canton.metrics.SequencerClientMetrics
import com.digitalasset.canton.protocol.DynamicSynchronizerParametersLookup
import com.digitalasset.canton.protocol.SynchronizerParameters.MaxRequestSize
import com.digitalasset.canton.protocol.SynchronizerParametersLookup.SequencerSynchronizerParameters
import com.digitalasset.canton.protocol.messages.DefaultOpenEnvelope
import com.digitalasset.canton.sequencing.*
import com.digitalasset.canton.sequencing.SequencerAggregator.MessageAggregationConfig
import com.digitalasset.canton.sequencing.SequencerAggregatorPekko.{
  HasSequencerSubscriptionFactoryPekko,
  SubscriptionControl,
}
import com.digitalasset.canton.sequencing.client.PeriodicAcknowledgements.FetchCleanTimestamp
import com.digitalasset.canton.sequencing.client.ReplayAction.{SequencerEvents, SequencerSends}
import com.digitalasset.canton.sequencing.client.SendAsyncClientError.SendAsyncClientResponseError
import com.digitalasset.canton.sequencing.client.SendTracker.{LatestAttempt, LatestAttemptRef}
import com.digitalasset.canton.sequencing.client.SequencerClient.{
  ConnectionContainer,
  SequencerTransports,
}
import com.digitalasset.canton.sequencing.client.SequencerClientImpl.SequencerClientTimeSourcesPool
import com.digitalasset.canton.sequencing.client.SequencerClientSend.SendRequestTimestamps
import com.digitalasset.canton.sequencing.client.SequencerClientSubscriptionError.*
import com.digitalasset.canton.sequencing.client.pool.SequencerConnectionPool.SequencerConnectionPoolConfig
import com.digitalasset.canton.sequencing.client.pool.SequencerPenalties.PenaltyKind
import com.digitalasset.canton.sequencing.client.pool.SequencerSubscriptionPool.SequencerSubscriptionPoolConfig
import com.digitalasset.canton.sequencing.client.pool.{
  HasAcceptableSequencers,
  SequencerConnection,
  SequencerConnectionPool,
  SequencerConnectionWithPekkoSubscribe,
  SequencerSubscriptionPool,
  SequencerSubscriptionPoolFactoryImpl,
  SequencerSubscriptionWrapperFactoryImpl,
  SubscriptionHandlerFactoryImpl,
}
import com.digitalasset.canton.sequencing.client.time.fetcher.SequencingTimeFetcher.TimeSourcesPool
import com.digitalasset.canton.sequencing.client.time.fetcher.{
  ExpiringInMemorySequencingTimeReadings,
  OneCallAtATimeSourcesAccessor,
  SequencingTimeFetcher,
}
import com.digitalasset.canton.sequencing.client.transports.replay.{
  NoOpSequencerSubscriptionWrapperFactory,
  ReplaySequencerSubscriptionWrapperFactory,
}
import com.digitalasset.canton.sequencing.handlers.{
  CleanSequencerCounterTracker,
  StoreSequencedEvent,
  ThrottlingApplicationEventHandler,
  TimeLimitingApplicationEventHandler,
}
import com.digitalasset.canton.sequencing.protocol.*
import com.digitalasset.canton.sequencing.traffic.{TrafficReceipt, TrafficStateController}
import com.digitalasset.canton.store.*
import com.digitalasset.canton.store.CursorPrehead.SequencerCounterCursorPrehead
import com.digitalasset.canton.store.SequencedEventStore.ProcessingSequencedEvent
import com.digitalasset.canton.time.{Clock, NonNegativeFiniteDuration, SynchronizerTimeTracker}
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.store.StoredTopologyTransaction.GenericStoredTopologyTransaction
import com.digitalasset.canton.tracing.{HasTraceContext, Spanning, TraceContext, Traced}
import com.digitalasset.canton.util.*
import com.digitalasset.canton.util.FutureInstances.*
import com.digitalasset.canton.util.FutureUtil.defaultStackTraceFilter
import com.digitalasset.canton.util.PekkoUtil.syntax.*
import com.digitalasset.canton.util.PekkoUtil.{CombinedKillSwitch, WithKillSwitch}
import com.digitalasset.canton.util.ShowUtil.*
import com.digitalasset.canton.util.Thereafter.syntax.ThereafterAsyncOps
import com.digitalasset.canton.util.TryUtil.*
import com.digitalasset.canton.util.collection.IterableUtil
import com.digitalasset.canton.{SequencerAlias, SequencerCounter, time}
import com.digitalasset.nonempty.NonEmpty
import com.google.common.annotations.VisibleForTesting
import io.grpc.Status
import io.opentelemetry.api.trace.Tracer
import org.apache.pekko.stream.scaladsl.{Flow, Keep, Sink, Source}
import org.apache.pekko.stream.{KillSwitch, KillSwitches, Materializer}
import org.apache.pekko.{Done, NotUsed}
import org.slf4j.event.Level

import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import scala.compat.java8.DurationConverters.FiniteDurationops
import scala.concurrent.*
import scala.concurrent.duration.*
import scala.jdk.DurationConverters.JavaDurationOps
import scala.util.{Failure, Success, Try}

trait SequencerClient extends SequencerClientSend with FlagCloseable {

  /** Configuration of this sequencer client
    */
  def config: SequencerClientConfig

  /** Provides an entry point to revoke all the authentication tokens for a member on a given
    * sequencer, and close the connection to that sequencer.
    */
  def logout()(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, Status, Unit]

  /** The sequencer client computes the cost of submission requests sent to the sequencer, and
    * update the traffic state when receiving confirmation that the event has been sequenced. This
    * is done via the traffic state controller.
    */
  def trafficStateController: Option[TrafficStateController]

  /** Create a subscription for sequenced events for this member, starting after the prehead in the
    * `sequencerCounterTrackerStore`.
    *
    * The `eventHandler` is monitored by
    * [[com.digitalasset.canton.sequencing.handlers.CleanSequencerCounterTracker]] so that the
    * `sequencerCounterTrackerStore` advances the prehead when (a batch of) events has been
    * successfully processed by the `eventHandler` (synchronously and asynchronously).
    *
    * @see
    *   subscribe for the description of the `eventHandler` and the `timeTracker`
    */
  def subscribeTracking(
      sequencerCounterTrackerStore: SequencerCounterTrackerStore,
      eventHandler: PossiblyIgnoredApplicationHandler[ClosedEnvelope],
      timeTracker: SynchronizerTimeTracker,
      onCleanHandler: Traced[SequencerCounterCursorPrehead] => Unit = _ => (),
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit]

  /** Create a subscription for sequenced events for this member, starting after the last event in
    * the [[com.digitalasset.canton.store.SequencedEventStore]] up to `priorTimestamp`. A sequencer
    * client can only have a single subscription - additional subscription attempts will throw an
    * exception. When an event is received, we will check the pending sends and invoke the provided
    * call-backs with the send result (which can be deliver or timeout) before invoking the
    * `eventHandler`.
    *
    * If the [[com.digitalasset.canton.store.SequencedEventStore]] contains events after
    * `priorTimestamp`, the handler is first fed with these events before the subscription is
    * established, starting at the last event found in the
    * [[com.digitalasset.canton.store.SequencedEventStore]].
    *
    * @param priorTimestamp
    *   The timestamp of the event prior to where the event processing starts. If [[scala.None$]],
    *   the subscription starts at the beginning.
    * @param cleanPreheadTsO
    *   The timestamp of the clean prehead sequencer counter, if known.
    * @param eventHandler
    *   A function handling the events.
    * @param timeTracker
    *   Tracker for operations requiring the current synchronizer time. Only updated with received
    *   events and not previously stored events.
    * @param fetchCleanTimestamp
    *   A function for retrieving the latest clean timestamp to use for periodic acknowledgements
    * @return
    *   The future completes after the subscription has been established or when an error occurs
    *   before that. In particular, synchronous processing of events from the
    *   [[com.digitalasset.canton.store.SequencedEventStore]] runs before the future completes.
    */
  def subscribeAfter(
      priorTimestamp: CantonTimestamp,
      cleanPreheadTsO: Option[CantonTimestamp],
      eventHandler: PossiblyIgnoredApplicationHandler[ClosedEnvelope],
      timeTracker: SynchronizerTimeTracker,
      fetchCleanTimestamp: PeriodicAcknowledgements.FetchCleanTimestamp,
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit]

  /** Acknowledge that we have successfully processed all events up to and including the given
    * timestamp. The client should then never subscribe for events from before this point.
    */
  def acknowledgeSigned(timestamp: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Boolean]

  /** Download the topology state for initializing the member (streaming version) */
  def streamTopologyStateForInit(maxRetries: Int, retryLogLevel: Option[Level])(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Source[GenericStoredTopologyTransaction, NotUsed]]

  /** Functionality to performing current sequencing time interrogations efficiently */
  def timeFetcher: SequencingTimeFetcher

  /** For participant nodes, the predecessor synchronizer if any.
    */
  protected def synchronizerPredecessor: Option[SynchronizerPredecessor]

  /** The timestamp for a subsription. If none, uses the previous upgrade time if defined or
    * fallback to MinValue.
    */
  protected def subscriptionTimestamp(ts: Option[CantonTimestamp]): CantonTimestamp =
    ts.orElse(synchronizerPredecessor.map(_.upgradeTime)).getOrElse(CantonTimestamp.MinValue)
}

trait RichSequencerClient extends SequencerClient {

  def healthComponent: CloseableHealthComponent

  def connectionPool: SequencerConnectionPool

  def getConnectionPoolHealthStatus: Seq[HealthQuasiComponent]

  def changeTransport(
      sequencerTransports: SequencerTransports,
      newConnectionPoolConfig: SequencerConnectionPoolConfig,
  )(implicit traceContext: TraceContext): Either[String, Unit]

  /** Future which is completed when the client is not functional any more and is ready to be
    * closed. The value with which the future is completed will indicate the reason for completion.
    */
  def completion: FutureUnlessShutdown[SequencerClient.CloseReason]

  /** Returns a future that completes after asynchronous processing has completed for all events
    * whose synchronous processing has been completed prior to this call. May complete earlier if
    * event processing has failed.
    */
  @VisibleForTesting
  def flush(): FutureUnlessShutdown[Unit]
}

abstract class SequencerClientImpl(
    val psid: PhysicalSynchronizerId,
    val member: Member,
    sequencerTransports: SequencerTransports,
    connectionPool: SequencerConnectionPool,
    val config: SequencerClientConfig,
    synchronizerParametersLookup: DynamicSynchronizerParametersLookup[
      SequencerSynchronizerParameters
    ],
    override val timeouts: ProcessingTimeout,
    clock: Clock,
    val requestSigner: RequestSigner,
    protected val sequencedEventStore: SequencedEventStore,
    sendTracker: SendTracker,
    metrics: SequencerClientMetrics,
    recorderO: Option[SequencerClientRecorder],
    replayEnabled: Boolean,
    syncCryptoClient: SyncCryptoClient[SyncCryptoApi],
    bftTopologyForInitDownloader: BftTopologyForInitDownloader,
    loggingConfig: LoggingConfig,
    exitOnTimeout: Boolean,
    val loggerFactory: NamedLoggerFactory,
    futureSupervisor: FutureSupervisor,
)(implicit executionContext: ExecutionContext, tracer: Tracer)
    extends SequencerClient
    with FlagCloseableAsync
    with NamedLogging
    with Spanning
    with HasCloseContext
    with HasAcceptableSequencers {
  import SequencerClientImpl.{LinkDetails, SentCopies}

  override def logout()(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, Status, Unit] =
    // Unbounded parallelism is deliberate: one logout per pool connection, and the pool size is
    // set by the configured sequencer connections.
    MonadUtil.parTraverseUnbounded_(connectionPool.getAllConnections)(_.logout())

  protected val sequencersTransportState: SequencersTransportState =
    new SequencersTransportState(sequencerTransports)

  private lazy val printer =
    new CantonPrettyPrinter(loggingConfig.api.maxStringLength, loggingConfig.api.maxMessageLines)

  override def prepareSend(
      batch: Batch[DefaultOpenEnvelope],
      currentSnapshotApproximation: Option[SynchronizerSnapshotSyncCryptoApi],
      timestamps: SendRequestTimestamps,
      messageId: MessageId,
      aggregationRule: Option[AggregationRule],
  )(implicit
      traceContext: TraceContext,
      metricsContext: MetricsContext,
  ): EitherT[FutureUnlessShutdown, SendAsyncClientError, SequencerClientSend.PreparedSubmission] =
    prepareSendInternal(
      batch,
      currentSnapshotApproximation,
      timestamps,
      messageId,
      aggregationRule,
      metricsContext,
    )

  private def checkRequestSize(
      request: SubmissionRequest,
      maxRequestSize: MaxRequestSize,
  ): Either[SendAsyncClientError, Unit] = {
    // We're ignoring the size of the SignedContent wrapper here.
    // TODO(#12320) Look into what we really want to do here
    val serializedRequestSize = request.toProtoVersioned.serializedSize
    for {
      _ <- Either.cond(
        serializedRequestSize <= maxRequestSize.unwrap,
        (),
        SendAsyncClientError.RequestInvalid(
          s"Batch size ($serializedRequestSize bytes) is exceeding maximum size ($maxRequestSize bytes) for synchronizer $psid"
        ),
      )
      _ <- checkUncompressedRequestSize(request, maxRequestSize)
      _ <- SubmissionRequestValidations
        .checkDeclaredDecompressedSize(request, maxRequestSize, protocolVersion)
        .leftMap(SendAsyncClientError.RequestInvalid(_))
    } yield ()
  }

  /** From protocol version 36 on, the receiving end decompresses the batch's envelopes within a
    * single cumulative budget of `maxRequestSize` bytes, so a request must also fit in
    * `maxRequestSize` in uncompressed form. Checking this here rejects an oversized request at the
    * sender instead of failing its decompression downstream.
    */
  private def checkUncompressedRequestSize(
      request: SubmissionRequest,
      maxRequestSize: MaxRequestSize,
  ): Either[SendAsyncClientError, Unit] =
    for {
      uncompressedBatch <- request.batch.toClosedUncompressedBatchResult.leftMap(err =>
        SendAsyncClientError.RequestInvalid(s"Unable to compute uncompressed batch size: $err")
      )
      // Cannot overflow: sums Ints into a Long
      uncompressedRequestSize = uncompressedBatch.envelopes
        .map(_.uncompressedByteSize.toLong)
        .sum
      _ <- Either.cond(
        uncompressedRequestSize <= maxRequestSize.unwrap.toLong,
        (),
        SendAsyncClientError.RequestInvalid(
          s"Uncompressed batch size ($uncompressedRequestSize bytes) is exceeding maximum size ($maxRequestSize bytes) for synchronizer $psid"
        ),
      )
    } yield ()

  private def prepareSendInternal(
      batch: Batch[DefaultOpenEnvelope],
      currentSnapshotApproximation: Option[SynchronizerSnapshotSyncCryptoApi],
      timestamps: SendRequestTimestamps,
      messageId: MessageId,
      aggregationRule: Option[AggregationRule],
      metricsContext: MetricsContext,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SendAsyncClientError, SequencerClientSend.PreparedSubmission] = {
    implicit val metricsContextImplicit: MetricsContext =
      metricsContext.withExtraLabels("synchronizer" -> psid.toString)
    withSpan("SequencerClient.sendAsync") { implicit traceContext => span =>
      def mkRequestE(
          cost: Option[SequencingSubmissionCost]
      ): Either[SendAsyncClientError.RequestInvalid, SubmissionRequest] = {
        val requestE = SubmissionRequest
          .create(
            member,
            messageId,
            Batch.closeEnvelopes(batch),
            timestamps.maxSequencingTime,
            aggregationRule,
            cost,
            SubmissionRequest.protocolVersionRepresentativeFor(protocolVersion),
          )
          .leftMap(err =>
            SendAsyncClientError.RequestInvalid(s"Unable to get submission request: $err")
          )

        if (loggingConfig.eventDetails) {
          requestE match {
            case Left(err) =>
              logger.debug(
                s"Will not send async batch ${printer.printAdHoc(batch)} because of invalid request: $err"
              )
            case Right(request) =>
              logger.debug(
                s"About to send async batch ${printer.printAdHoc(batch)} as request ${printer.printAdHoc(request)}"
              )
          }
        }
        requestE
      }

      span.setAttribute("member", member.show)
      span.setAttribute("message_id", messageId.unwrap)

      // avoid emitting a warning during the first sequencing of the topology snapshot
      val warnOnUsingDefaults = member match {
        case _: ParticipantId => true
        case _ => false
      }
      val synchronizerParamsF = EitherT.liftF(
        synchronizerParametersLookup.getApproximateOrDefaultValue(warnOnUsingDefaults)
      )

      // Snapshot used both for cost computation and signing the submission request
      val snapshotF = currentSnapshotApproximation.fold(
        syncCryptoClient.currentSnapshotApproximation
      )(FutureUnlessShutdown.pure)

      for {
        snapshot <- EitherT.liftF(snapshotF)
        cost <- EitherT.liftF(
          trafficStateController.flatTraverse(_.computeCost(batch, snapshot.ipsSnapshot))
        )
        request <- EitherT.fromEither[FutureUnlessShutdown](mkRequestE(cost))
        synchronizerParams <- synchronizerParamsF
        _ <- EitherT.fromEither[FutureUnlessShutdown](
          checkRequestSize(request, synchronizerParams.maxRequestSize)
        )
        prepared <-
          if (replayEnabled) {
            logger.debug(s"$messageId shortcut due to replay")
            EitherT.rightT[FutureUnlessShutdown, SendAsyncClientError](new ReplayPreparedSubmission)
          } else
            for {
              _ <- SubmissionRequestValidations
                .checkSenderAndRecipientsAreRegistered(request, snapshot.ipsSnapshot)
                .leftMap(_.toSendAsyncClientError)
              acceptableSequencersO <- EitherT.right[SendAsyncClientError](
                getAcceptableSequencers(snapshot.ipsSnapshot)
              )
            } yield new PreparedSubmissionImpl(
              messageId,
              request,
              snapshot,
              timestamps,
              acceptableSequencersO,
              cost.map(_.cost.unwrap),
            )
      } yield prepared
    }
  }

  private final class ReplayPreparedSubmission extends SequencerClientSend.PreparedSubmission {
    override def trafficCost: Option[Long] = None

    override def mayHaveSentMultipleCopies: Boolean = false

    override def sendAsync(
        callback: SendCallback,
        amplify: Boolean,
        useConfirmationResponseAmplificationParameters: Boolean,
    ): SendAsyncResult = {
      // Invoke the callback immediately, because it will not be triggered by replayed messages,
      // as they will very likely have mismatching message ids.
      val dummySendResult =
        SendResult.Success(
          Deliver.create(
            previousTimestamp = None,
            CantonTimestamp.now(),
            psid,
            messageIdO = None,
            Batch(List.empty, protocolVersion),
            Option.empty[TrafficReceipt],
            protocolVersion = protocolVersion,
          )
        )
      callback(UnlessShutdown.Outcome(dummySendResult))
      Nested(
        EitherT.pure[FutureUnlessShutdown, SendAsyncClientError](
          EitherTUtil.unitUS[SendAsyncClientError]
        )
      )
    }
  }

  private final class PreparedSubmissionImpl(
      messageId: MessageId,
      request: SubmissionRequest,
      snapshot: SyncCryptoApi,
      timestamps: SendRequestTimestamps,
      acceptableSequencersO: Option[Set[SequencerId]],
      override val trafficCost: Option[Long],
  )(implicit traceContext: TraceContext, metricsContext: MetricsContext)
      extends SequencerClientSend.PreparedSubmission {

    private val sentCopies = new SentCopies

    override def mayHaveSentMultipleCopies: Boolean = sentCopies.multiple

    override def sendAsync(
        callback: SendCallback,
        amplify: Boolean,
        useConfirmationResponseAmplificationParameters: Boolean,
    ): SendAsyncResult = {
      val sendResultPromise = PromiseUnlessShutdown.supervised[SendResult](
        s"send result for message ID $messageId",
        futureSupervisor,
      )
      val wrappedCallback: SendCallback = { result =>
        sendResultPromise.trySuccess(result).discard[Boolean]
        callback(result)
      }

      def trackSend: Either[SendAsyncClientError, LatestAttemptRef] =
        sendTracker
          .track(
            messageId,
            timestamps.maxSequencingTime,
            wrappedCallback,
          )
          .leftMap[SendAsyncClientError] { case SavePendingSendError.MessageIdAlreadyTracked =>
            // we're already tracking this message id
            SendAsyncClientError.DuplicateMessageId
          }

      def peekAtSendResult(): Option[UnlessShutdown[SendResult]] =
        sendResultPromise.future.value.map(_.valueOr { ex =>
          ErrorUtil.internalError(
            new IllegalStateException(
              s"The send result promise for message ID $messageId failed with an exception",
              ex,
            )
          )
        })

      val resF = for {
        latestAttemptRef <- EitherT.fromEither[FutureUnlessShutdown](trackSend)
        _ = recorderO.foreach(_.recordSubmission(request))
        res <- performSend(
          messageId,
          request,
          amplify = amplify,
          useConfirmationResponseAmplificationParameters =
            useConfirmationResponseAmplificationParameters,
          () => peekAtSendResult(),
          latestAttemptRef,
          sentCopies,
          snapshot,
          timestamps.approximateTimestampForSigning,
          acceptableSequencersO,
        ).value
      } yield res

      Nested(resF)
    }
  }

  private def getNextLink(
      requester: String,
      exclusions: Seq[SequencerId],
      acceptableO: Option[Set[SequencerId]],
      useConfirmationResponseAmplificationParameters: Boolean,
  )(implicit
      traceContext: TraceContext
  ): (Option[LinkDetails], Option[NonNegativeFiniteDuration]) = {
    // TODO(i27260): centralize configuration
    val (factor, patience) = sequencersTransportState.getSubmissionRequestAmplification.getActual(
      useConfirmationResponseAmplificationParameters
    )
    val patienceO = Option.when(exclusions.sizeIs < factor.value - 1)(patience)

    val linkDetailsO = connectionPool
      .getConnections(
        requester,
        PositiveInt.one,
        excluded = exclusions.toSet,
        acceptableO = acceptableO,
      )
      .headOption
      .orElse(
        // No connection available with exclusions -- try without exclusions
        connectionPool
          .getConnections(
            requester,
            PositiveInt.one,
            excluded = Set.empty,
            acceptableO = acceptableO,
          )
          .headOption
      )
      .map(connection =>
        LinkDetails(
          SequencerAlias.tryCreate(connection.config.name),
          connection.attributes.sequencerId,
          connection,
        )
      )

    (linkDetailsO, patienceO)
  }

  /** Perform the send, without any check.
    *
    * @param approximateTimestampForSigning
    *   The timestamp used during signing to compute the validity period of session signing keys.
    *   For submission requests, the topology is not yet fixed (i.e., only a topology snapshot
    *   approximation is available), so we override the signing timestamp to better reflect the
    *   signer’s current time. The current local clock is typically a suitable choice. On the
    *   verifier side, the current node time (e.g., sequencing time) must also be taken into account
    *   when validating both the signature and the session signing key.
    */
  private def performSend(
      messageId: MessageId,
      request: SubmissionRequest,
      amplify: Boolean,
      useConfirmationResponseAmplificationParameters: Boolean,
      peekAtSendResult: () => Option[UnlessShutdown[SendResult]],
      latestAttemptRef: LatestAttemptRef,
      sentCopies: SentCopies,
      topologySnapshot: SyncCryptoApi,
      approximateTimestampForSigning: CantonTimestamp,
      acceptableSequencersO: Option[Set[SequencerId]],
  )(implicit
      traceContext: TraceContext,
      metricsContext: MetricsContext,
  ): SendAsyncResult = {
    lazy val sendResult: SendAsyncResult = {
      val (linkDetailsO, patienceO) =
        getNextLink(
          messageId.toString,
          exclusions = Seq.empty,
          acceptableO = acceptableSequencersO,
          useConfirmationResponseAmplificationParameters,
        )

      // Do not add an aggregation rule for amplifiable requests if amplification has not been configured
      val amplifiableRequest =
        if (amplify && request.aggregationRule.isEmpty && patienceO.isDefined) {
          val aggregationRule = AggregationRule.senderDedup(protocolVersion)
          logger.debug(
            s"Adding aggregation rule $aggregationRule to submission request with message ID $messageId"
          )
          request.updateAggregationRule(aggregationRule)
        } else request

      val resF = requestSigner
        .signRequest(
          amplifiableRequest,
          HashPurpose.SubmissionRequestSignature,
          topologySnapshot,
          SigningTimestampOverrides
            .createOption(
              Some(approximateTimestampForSigning),
              Some(amplifiableRequest.maxSequencingTime),
            ),
        )
        .leftMap[SendAsyncClientError] { err =>
          val message = s"Error signing submission request $err"
          logger.error(message)
          SendAsyncClientError.RequestFailed(message)
        }
        .map { signedContent =>
          amplifiedSend(
            signedContent,
            linkDetailsO,
            if (amplify) patienceO else None,
            useConfirmationResponseAmplificationParameters,
            peekAtSendResult,
            latestAttemptRef,
            sentCopies,
            acceptableSequencersO,
          )
        }

      Nested(resF)
    }

    EitherTUtil
      .timed(metrics.submissions.sends) {
        sendResult
      }
      .thereafter {
        case scala.util.Success(UnlessShutdown.Outcome(Left(err))) =>
          processSyncRejection(messageId, err)

        // While debugging a weird issue where time-proofs piled up, I noticed
        // that depending on the error and the amplification state, we can get the
        // rejection as well on the second one of the nested Either.
        // The whole construction of the sequencer client send part with its amplification
        // logic and nested EitherT's would warrant a refactoring.
        case scala.util.Success(UnlessShutdown.Outcome(Right(result))) =>
          result match {
            case scala.util.Success(UnlessShutdown.Outcome(Left(err))) =>
              processSyncRejection(messageId, err)
            case scala.util.Success(UnlessShutdown.Outcome(Right(()))) =>
            case scala.util.Success(AbortedDueToShutdown) =>
            case scala.util.Failure(ex) =>
              logger.info(s"Send of $messageId failed (inner condition)", ex)
          }
        case scala.util.Success(AbortedDueToShutdown) =>
        case scala.util.Failure(ex) =>
          logger.info(s"Send of $messageId failed", ex)
      }

  }

  private def processSyncRejection(messageId: MessageId, error: SendAsyncClientError)(implicit
      traceContext: TraceContext
  ) = {
    val (typ, cause, warn) = error match {
      case SendAsyncClientError.RequestRefused(error) =>
        if (error.isOverload)
          metrics.submissions.overloaded.inc()
        ("refused", error.shortMessage, false)
      case SendAsyncClientError.RequestAlreadyExists(error) => ("already-exists", error, false)
      case SendAsyncClientError.RequestFailed(failed) => ("failed", failed, false)
      case SendAsyncClientError.DuplicateMessageId =>
        ("duplicate", "message id already registered with send tracker", true)
      case SendAsyncClientError.RequestInvalid(invalid) => ("invalid", invalid, true)
    }
    // cancel pending send now as we know the request will never cause a sequenced result
    def message =
      s"Cancelling the pending send as submission failed synchronously with $typ error: $cause"
    if (warn)
      logger.warn(message)
    else
      logger.debug(message)
    sendTracker.cancelPendingSend(messageId)
  }

  /** Send the `signedRequest` via `firstLinkDetailsO`, which may be undefined if there is currently
    * no connection available. If `firstPatienceO` is defined, continue sending the request to more
    * sequencers until the sequencer transport state returns no patience.
    */
  private def amplifiedSend(
      signedRequest: SignedContent[SubmissionRequest],
      firstLinkDetailsO: Option[LinkDetails],
      firstPatienceO: Option[NonNegativeFiniteDuration],
      useConfirmationResponseAmplificationParameters: Boolean,
      peekAtSendResult: () => Option[UnlessShutdown[SendResult]],
      latestAttemptRef: LatestAttemptRef,
      sentCopies: SentCopies,
      acceptableSequencersO: Option[Set[SequencerId]],
  )(implicit
      traceContext: TraceContext,
      metricsContext: MetricsContext,
  ): EitherT[FutureUnlessShutdown, SendAsyncClientError, Unit] = {
    val timeout = timeouts.networkSendRequest.duration
    val messageId = signedRequest.content.messageId

    import SequencerClientImpl.AmplifiedSendState as State

    def step(
        state: State
    ): FutureUnlessShutdown[Either[State, Either[SendAsyncClientError, Unit]]] = {
      val State(previousSequencers, linkDetailsO, patienceO, isFirstStep, sendInFlight) = state

      def nextState(sendInFlight: Boolean): State = {
        val sequencers = linkDetailsO.map(_.sequencerId).toList ++ previousSequencers
        val (nextLinkDetailsO, nextPatienceO) =
          getNextLink(
            messageId.toString,
            exclusions = sequencers,
            acceptableO = acceptableSequencersO,
            useConfirmationResponseAmplificationParameters,
          )
        State(
          sequencers,
          nextLinkDetailsO,
          nextPatienceO,
          isFirstStep = false,
          sendInFlight = sendInFlight,
        )
      }

      def recordSyncError(
          sequencerAlias: SequencerAlias,
          error: SendAsyncClientResponseError,
      ): Unit = {
        val errorCodeAsString = error match {
          case _: SendAsyncClientError.RequestFailed =>
            // We currently do not have proper error codes for this type of error
            "RequestFailed"
          case SendAsyncClientError.RequestAlreadyExists(_) =>
            "RequestAlreadyExists"
          case SendAsyncClientError.RequestRefused(SendAsyncError.SendAsyncErrorGrpc(grpcError)) =>
            grpcError.decodedCantonError.map(_.code.id).getOrElse("Unknown gRPC error")
          case SendAsyncClientError.RequestRefused(_: SendAsyncError.SendAsyncErrorDirect) =>
            // We currently do not have proper error codes for this type of error
            "SendAsyncErrorDirect"
        }

        withExtraMetricLabels(
          "sequencerAlias" -> sequencerAlias.toString,
          "error" -> errorCodeAsString,
        ) { metricsContext =>
          metrics.submissions.attemptSyncErrors.mark()(metricsContext)
        }
      }

      def handleSyncError(
          error: SendAsyncClientResponseError,
          sequencerId: SequencerId,
          sequencerAlias: SequencerAlias,
          connection: SequencerConnection,
      ): Either[State, Either[SendAsyncClientError, Unit]] = {
        recordSyncError(sequencerAlias, error)

        // Penalties
        error match {
          case SendAsyncClientError.RequestRefused(sendAsyncError) if sendAsyncError.isOverload =>
            connection.increasePenalty(
              PenaltyKind.SequencerOverloaded,
              "sequencer is overloaded",
            )
          case _ =>
        }

        error match {
          case _: SendAsyncClientError.RequestFailed =>
            // Immediately try the next sequencer because this was a problem talking to the chosen sequencer
            logger.debug(
              s"Failed to send request with message id $messageId to $sequencerId: $error"
            )
            Either.cond(
              patienceO.isEmpty,
              Left(error),
              nextState(sendInFlight = sendInFlight),
            )

          case SendAsyncClientError.RequestRefused(sendAsyncError)
              if sendAsyncError.isOverload && config.enableAmplificationImprovements =>
            logger.debug(
              s"Send request with message id $messageId was refused by $sequencerId because it is overloaded"
            )
            // Immediately try the next sequencer because the overload may be confined to that one sequencer
            Either.cond(
              patienceO.isEmpty,
              Left(error),
              nextState(sendInFlight = sendInFlight),
            )

          case SendAsyncClientError.RequestRefused(sendAsyncError)
              if sendAsyncError.isMaxSequencingTimeTooFar && config.amplifyOnMaxSequencingTimeTooFar =>
            logger.debug(
              s"Send request with message id $messageId was refused by $sequencerId because its max sequencing time is too far in the future compared to the sequencer's clock (the sequencer could be behind on processing and is catching up)."
            )
            // Immediately try the next sequencer because the MaxSequencingTimeTooFar is most likely due to
            // a particular sequencer being behind on processing and catching up, and requesting other sequencers may
            // very well succeed
            Either.cond(
              patienceO.isEmpty,
              Left(error),
              nextState(sendInFlight = sendInFlight),
            )

          case error: SendAsyncClientError.RequestRefused =>
            logger.debug(
              s"Send request with message id $messageId was refused by $sequencerId"
            )
            // Trust the single sequencer to determine whether the request should indeed be refused and give up.
            // TODO(#12377) Do not trust the sequencer and instead retry sensibly
            Right(Left(error))

          case _: SendAsyncClientError.RequestAlreadyExists =>
            logger.debug(
              s"Send request with message id $messageId was refused with already exists by $sequencerId"
            )
            // Trust the single sequencer to determine whether the request should indeed be refused and give up.
            // TODO(#12377) Do not trust the sequencer (I wouldn't retry but I would track the
            //   the request and track the failures associated to a sequencer, and use that
            //   to start proper blacklisting of sequencers
            Right(Left(error))

        }
      }

      def maybeResendAfterPatience(
          sendInFlight: Boolean
      ): FutureUnlessShutdown[Either[SendAsyncClientError, Unit]] =
        peekAtSendResult() match {
          case Some(Outcome(result)) =>
            noTracingLogger.whenDebugEnabled {
              result match {
                case SendResult.Success(deliver) =>
                  logger.debug(
                    s"Aborting amplification for message ID $messageId because it has been sequenced at ${deliver.timestamp}"
                  )
                case SendResult.Error(error) =>
                  // The BFT sequencer group has decided that the submission request shall not be sequenced.
                  // We accept this decision here because amplification is about overcoming individual faulty sequencer nodes,
                  // not about dealing with concurrent changes that might render the request valid later on (e.g., traffic top-ups)
                  logger.debug(
                    s"Aborting amplification for message ID $messageId because it has been rejected at ${error.timestamp}"
                  )
                case SendResult.Timeout(timestamp) =>
                  logger.debug(
                    s"Aborting amplification for message ID $messageId because the max sequencing time ${signedRequest.content.maxSequencingTime} has elapsed: observed time $timestamp"
                  )
              }
            }
            FutureUnlessShutdown.pure(Either.unit)
          case None =>
            // We're about to send a new attempt -- record that the previous sequencer (if any; there can be none if no
            // connection was available) hit amplification
            linkDetailsO.foreach { case LinkDetails(lastSequencerAlias, _, _) =>
              withExtraMetricLabels("sequencerAlias" -> lastSequencerAlias.toString) {
                metricsContext =>
                  metrics.submissions.amplifiedAttempts.mark()(metricsContext)
              }
            }

            Monad[FutureUnlessShutdown].tailRecM(nextState(sendInFlight = sendInFlight))(step)
          case Some(AbortedDueToShutdown) =>
            logger.debug(
              s"Aborting amplification for message ID $messageId due to shutdown"
            )
            FutureUnlessShutdown.abortedDueToShutdown
        }

      def scheduleAmplification(
          durationOfPreviousAttempt: FiniteDuration,
          sendInFlight: Boolean,
      ): Unit =
        patienceO match {
          case Some(patience) =>
            val durationToWait = if (config.enableAmplificationImprovements) {
              (patience.toScala - durationOfPreviousAttempt).max(Duration.Zero)
            } else patience.toScala

            logger.debug(
              s"Scheduling amplification for message ID $messageId ${if (durationToWait <= Duration.Zero) "immediately"
                else s"after ${LoggerUtil.roundDurationForHumans(durationToWait)}"}"
            )
            FutureUnlessShutdownUtil.doNotAwaitUnlessShutdown(
              clock
                .scheduleAfter(
                  _ => maybeResendAfterPatience(sendInFlight = sendInFlight),
                  s"${getClass.getName}: scheduling amplification",
                  durationToWait.toJava,
                )
                .flatten,
              s"Submission request amplification failed for message ID $messageId",
            )
          case None =>
            logger.debug(
              s"Not scheduling amplification for message ID $messageId"
            )
        }

      def sendCopy(
          link: LinkDetails
      ): FutureUnlessShutdown[Either[State, Either[SendAsyncClientError, Unit]]] = {
        val LinkDetails(sequencerAlias, sequencerId, connection) = link
        synchronizeWithClosingF(s"sending message $messageId to sequencer $sequencerId") {
          NonEmpty.from(previousSequencers) match {
            case None =>
              logger.debug(s"Sending message ID $messageId to sequencer $sequencerId")
            case Some(previousNE) =>
              logger.info(
                s"Amplifying submission request with message ID $messageId (attempt ${previousSequencers.size + 1}). Sending now to sequencer $sequencerId. Previous attempted sequencer ${previousNE.head1}."
              )
          }
          val submissionCostOrZero =
            signedRequest.content.submissionCost.map(_.cost.value).getOrElse(0L)
          metrics.trafficConsumption.trafficCostOfSubmittedEvent.mark(submissionCostOrZero)(
            metricsContext.withExtraLabels("target-sequencer" -> sequencerAlias.toString)
          )

          val startTimeOfAttempt = clock.now

          latestAttemptRef.set(
            // If there is already a send in flight, we don't track the following attempt durations
            Option.when(!sendInFlight)(LatestAttempt(sequencerAlias, System.nanoTime))
          )

          val sendResultETUS = connection.sendAsync(signedRequest, timeout)

          // We are treating a shutdown result in the same way as a normal result, instead of propagating it up.
          // Note that this is the shutdown of the transport, not the sequencer client (see `synchronizeWithClosingF` above).
          // It can happen outside a regular shutdown when closing a connection for a fatal reason.
          //
          // If this send attempt is happening outside the application handler (e.g. a confirmation request),
          // we don't want to abort amplification just because this particular transport has shut down, as others
          // might be fine.
          //
          // If the send attempt is happening within the application handler (e.g. a confirmation response), propagating
          // the shutdown has devastating consequences: the application handler will be marked as shutdown, and since
          // this information is global to the sequencer client, the reception of a new event on any sequencer subscription
          // will result in shutting down that subscription (because the handler has shut down), eventually leading to a
          // disconnect from the synchronizer when the trust threshold is no longer satisfied.
          sendResultETUS.value
            .onShutdown(Either.unit)
            .map(((clock.now - startTimeOfAttempt).toScala, _))
        }.map {
          case (durationOfAttempt, Right(())) =>
            // Do not await the patience. This would defeat the point of asynchronous send.
            scheduleAmplification(durationOfAttempt, sendInFlight = true)
            Right(Either.unit)
          case (_, Left(error)) =>
            error match {
              // The sequencer didn't accept this copy, so it can't be delivered.
              case _: SendAsyncClientError.RequestFailed | _: SendAsyncClientError.RequestRefused =>
                sentCopies.attemptNotSent()
              case _: SendAsyncClientError.RequestAlreadyExists =>
            }
            handleSyncError(error, sequencerId, sequencerAlias, connection)
        }
      }

      linkDetailsO match {
        case Some(link) =>
          // Count before checking the result, so every copy we send was counted before the
          // result was known.
          sentCopies.attemptStarted()
          peekAtSendResult() match {
            case None => sendCopy(link)
            case Some(result) =>
              sentCopies.attemptNotSent()
              logger.debug(
                s"Not sending message ID $messageId to sequencer ${link.sequencerId} because its send result is already known"
              )
              FutureUnlessShutdown.lift(result.map(_ => Right(Either.unit)))
          }

        case None if isClosing => FutureUnlessShutdown.abortedDueToShutdown

        case None =>
          // We don't have any connection available
          val result = if (isFirstStep && patienceO.isEmpty) {
            // We are at the first step for a non-amplifiable request -> fail
            Left(SendAsyncClientError.RequestFailed("No connection available"))
          } else {
            // Otherwise, skip this step and retry later
            metrics.submissions.noConnectionAvailable.mark()
            logger.debug(s"No connection available -- skip sending message $messageId")
            scheduleAmplification(Duration.Zero, sendInFlight = sendInFlight)
            Either.unit
          }

          FutureUnlessShutdown.pure(Right(result))
      }
    }

    val initialState =
      State(Seq.empty, firstLinkDetailsO, firstPatienceO, isFirstStep = true, sendInFlight = false)

    EitherT(
      Monad[FutureUnlessShutdown].tailRecM(initialState)(step)
    )
  }

  override def generateMaxSequencingTime(
      referenceTimestamp: CantonTimestamp
  ): CantonTimestamp =
    referenceTimestamp.add(config.defaultMaxSequencingTimeOffset.asJava)

  override def generateMessageId: MessageId = MessageId.randomMessageId()

  /** Create a subscription for sequenced events for this member, starting after the prehead in the
    * `sequencerCounterTrackerStore`.
    *
    * The `eventHandler` is monitored by
    * [[com.digitalasset.canton.sequencing.handlers.CleanSequencerCounterTracker]] so that the
    * `sequencerCounterTrackerStore` advances the prehead when (a batch of) events has been
    * successfully processed by the `eventHandler` (synchronously and asynchronously).
    *
    * @see
    *   subscribe for the description of the `eventHandler` and the `timeTracker`
    */
  def subscribeTracking(
      sequencerCounterTrackerStore: SequencerCounterTrackerStore,
      eventHandler: PossiblyIgnoredApplicationHandler[ClosedEnvelope],
      timeTracker: SynchronizerTimeTracker,
      onCleanHandler: Traced[SequencerCounterCursorPrehead] => Unit = _ => (),
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] =
    sequencerCounterTrackerStore.preheadSequencerCounter.flatMap { cleanPrehead =>
      // Sequencer client will feed events right after this ts to the handler.
      val priorTimestamp = subscriptionTimestamp(cleanPrehead.map(_.timestamp))

      val cleanSequencerCounterTracker = new CleanSequencerCounterTracker(
        sequencerCounterTrackerStore,
        onCleanHandler,
        loggerFactory,
      )
      subscribeAfter(
        priorTimestamp,
        cleanPrehead.map(_.timestamp),
        cleanSequencerCounterTracker(eventHandler),
        timeTracker,
        PeriodicAcknowledgements.fetchCleanCounterFromStore(sequencerCounterTrackerStore),
      )
    }

  /** Create a subscription for sequenced events for this member, starting after the last event in
    * the [[com.digitalasset.canton.store.SequencedEventStore]] up to `priorTimestamp`. A sequencer
    * client can only have a single subscription - additional subscription attempts will throw an
    * exception. When an event is received, we will check the pending sends and invoke the provided
    * call-backs with the send result (which can be deliver or timeout) before invoking the
    * `eventHandler`.
    *
    * If the [[com.digitalasset.canton.store.SequencedEventStore]] contains events after
    * `priorTimestamp`, the handler is first fed with these events before the subscription is
    * established, starting at the last event found in the
    * [[com.digitalasset.canton.store.SequencedEventStore]].
    *
    * @param priorTimestamp
    *   The timestamp of the event prior to where the event processing starts. If [[scala.None$]],
    *   the subscription starts at the [[com.digitalasset.canton.data.CounterCompanion.Genesis]].
    * @param cleanPreheadTsO
    *   The timestamp of the clean prehead sequencer counter, if known.
    * @param eventHandler
    *   A function handling the events.
    * @param timeTracker
    *   Tracker for operations requiring the current synchronizer time. Only updated with received
    *   events and not previously stored events.
    * @param fetchCleanTimestamp
    *   A function for retrieving the latest clean timestamp to use for periodic acknowledgements
    * @return
    *   The future completes after the subscription has been established or when an error occurs
    *   before that. In particular, synchronous processing of events from the
    *   [[com.digitalasset.canton.store.SequencedEventStore]] runs before the future completes.
    */
  def subscribeAfter(
      priorTimestamp: CantonTimestamp,
      cleanPreheadTsO: Option[CantonTimestamp],
      eventHandler: PossiblyIgnoredApplicationHandler[ClosedEnvelope],
      timeTracker: SynchronizerTimeTracker,
      fetchCleanTimestamp: PeriodicAcknowledgements.FetchCleanTimestamp,
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = {
    val timeLimittedEventHandler = new TimeLimitingApplicationEventHandler(
      timeouts.sequencedEventProcessingBound,
      clock,
      exitOnTimeout,
      loggerFactory,
    ).timeLimit(eventHandler)

    subscribeAfterInternal(
      priorTimestamp,
      cleanPreheadTsO,
      timeLimittedEventHandler,
      timeTracker,
      fetchCleanTimestamp,
    )
  }

  protected def subscribeAfterInternal(
      priorTimestamp: CantonTimestamp,
      cleanPreheadTsO: Option[CantonTimestamp],
      nonThrottledEventHandler: PossiblyIgnoredApplicationHandler[ClosedEnvelope],
      timeTracker: SynchronizerTimeTracker,
      fetchCleanTimestamp: PeriodicAcknowledgements.FetchCleanTimestamp,
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit]

  /** Acknowledge that we have successfully processed all events up to and including the given
    * timestamp. The client should then never subscribe for events from before this point.
    */
  def acknowledgeSigned(timestamp: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Boolean] = {
    def acknowledge(
        signedRequest: SignedContent[AcknowledgeRequest],
        acceptableSequencersO: Option[Set[SequencerId]],
    ): EitherT[FutureUnlessShutdown, String, Boolean] = {
      val connectionO = connectionPool
        .getConnections(
          "acknowledge",
          PositiveInt.one,
          excluded = Set.empty,
          acceptableO = acceptableSequencersO,
        )
        .headOption

      connectionO match {
        case Some(connection) =>
          connection.acknowledgeSigned(signedRequest, timeouts.network.duration)
        case None =>
          logger.info("No connection available to send acknowledgement")
          EitherT.pure(false)
      }
    }

    def ack(
        request: AcknowledgeRequest,
        approximateSnapshot: SyncCryptoApi,
    ): EitherT[FutureUnlessShutdown, String, Boolean] = for {
      signedRequest <- requestSigner.signRequest(
        request,
        HashPurpose.AcknowledgementSignature,
        approximateSnapshot,
        // Acknowledgements are signed and verified using the same `fixed` timestamp - the timestamp
        // being acknowledged.
        signingTimestampOverrides = None,
      )
      acceptableSequencersO <- EitherT.right(
        getAcceptableSequencers(approximateSnapshot.ipsSnapshot)
      )
      ackRes <- acknowledge(signedRequest, acceptableSequencersO)
    } yield ackRes

    if (LogicalUpgradeTime.canProcessKnowingPredecessor(synchronizerPredecessor, timestamp)) {
      val request = AcknowledgeRequest(member, timestamp, protocolVersion)
      for {
        snapshot <- EitherT.liftF(syncCryptoClient.snapshot(timestamp))
        synchronizerSuccessor <- EitherT
          .liftF(snapshot.ipsSnapshot.announcedLsu())
          .map(_.map { case (successor, _) => successor })

        result <-
          if (LogicalUpgradeTime.canProcessKnowingSuccessor(synchronizerSuccessor, timestamp)) {
            ack(request, snapshot)
          } else {
            logger.debug(
              s"Not acknowledging the timestamp $timestamp past the upgrade time (${synchronizerSuccessor
                  .map(_.upgradeTime)}) from the current synchronizer to ${synchronizerSuccessor.map(_.psid)}."
            )
            EitherT.rightT[FutureUnlessShutdown, String](true)
          }
      } yield result
    } else {
      logger.debug(
        s"Not acknowledging timestamp the $timestamp that is before the upgrade time (${synchronizerPredecessor
            .map(_.upgradeTime)}) to the current synchronizer."
      )
      EitherT.pure(true)
    }
  }

  override def streamTopologyStateForInit(maxRetries: Int, retryLogLevel: Option[Level])(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Source[GenericStoredTopologyTransaction, NotUsed]] = {
    val request = TopologyStateForInitRequest(member)

    for {
      syncCryptoApi <- EitherT.liftF(syncCryptoClient.currentSnapshotApproximation)
      acceptableSequencersO <- EitherT.liftF(getAcceptableSequencers(syncCryptoApi.ipsSnapshot))
      source <- bftTopologyForInitDownloader.streamAndVerifyTopologyTxs(
        topologyStateStream,
        maxRetries,
        retryLogLevel,
        retryDelay = 1.second,
        request,
        acceptableSequencersO,
        protocolVersion,
      )
    } yield source
  }

  override val timeFetcher =
    new SequencingTimeFetcher(
      new SequencerClientTimeSourcesPool(connectionPool),
      new OneCallAtATimeSourcesAccessor(
        clock,
        new ExpiringInMemorySequencingTimeReadings(
          clock,
          config.timeReadingsRetention.toInternal,
          loggerFactory,
        ),
        loggerFactory,
        closeContext,
      ),
      clock,
      loggerFactory,
    )

  protected val periodicAcknowledgementsRef =
    new AtomicReference[Option[PeriodicAcknowledgements]](None)

  private val topologyStateStream = new TopologyStateStream {
    override def getBftInitTopologyStateHash(
        request: TopologyStateForInitRequest,
        acceptableSequencersO: Option[Set[SequencerId]],
    )(implicit
        traceContext: TraceContext
    ): EitherT[FutureUnlessShutdown, String, TopologyStateForInitHashResponse] = NonEmpty
      .from(
        connectionPool.getOneConnectionPerSequencer(
          "init-topology-state-hash",
          acceptableO = acceptableSequencersO,
        )
      )
      .fold(
        EitherT.leftT[FutureUnlessShutdown, TopologyStateForInitHashResponse](
          "No connection available to get initial topology state hash"
        )
      )(sequencerConnections =>
        BftSender
          .makeRequest(
            "init-topology-state-hash",
            futureSupervisor,
            logger,
            sequencerConnections,
            sequencerTransports.sequencerTrustThreshold,
          )(
            _.downloadTopologyStateForInitHash(request, timeouts.network.duration)
          )(identity)
          .leftMap(err => s"Failed to get initial topology state hash: $err")
      )

    override def streamTopologyState(
        request: TopologyStateForInitRequest,
        acceptableSequencersO: Option[Set[SequencerId]],
    )(implicit
        traceContext: TraceContext
    ): Either[String, Source[GenericStoredTopologyTransaction, NotUsed]] = {
      // We ignore the amplification part
      val (linkDetailsO, _) =
        getNextLink(
          "stream-snapshot",
          exclusions = Seq.empty,
          acceptableO = acceptableSequencersO,
          useConfirmationResponseAmplificationParameters = false,
        )

      val resultE = linkDetailsO match {
        case Some(LinkDetails(_, sequencerId, connection)) =>
          logger.debug(
            s"Attempting to download topology state for init from $sequencerId"
          )
          connection
            .streamTopologyStateForInit(request, timeouts.network.duration)
            .map(_.mapConcat(_.topologyTransactions.unwrap.result))

        case None =>
          Left[String, Source[GenericStoredTopologyTransaction, NotUsed]](
            "No connection available to download topology state for init"
          )
      }

      resultE
    }
  }
}

object SequencerClientImpl {

  private final case class LinkDetails(
      sequencerAlias: SequencerAlias,
      sequencerId: SequencerId,
      connection: SequencerConnection,
  )

  /** @param isFirstStep
    *   Indicates this is the very first attempt to submit a request.
    * @param sendInFlight
    *   Indicates that there is a send attempt in flight, i.e. a request submitted to a sequencer
    *   that has not returned a synchronous error.
    */
  private final case class AmplifiedSendState(
      previousSequencers: Seq[SequencerId],
      nextLinkDetailsO: Option[LinkDetails],
      nextPatienceO: Option[NonNegativeFiniteDuration],
      isFirstStep: Boolean,
      sendInFlight: Boolean,
  )

  /** Counts the copies of a request that may have reached a sequencer. */
  private final class SentCopies {
    private val count = new AtomicInteger(0)

    def attemptStarted(): Unit = count.incrementAndGet().discard

    def attemptNotSent(): Unit = count.decrementAndGet().discard

    def multiple: Boolean = count.get() > 1
  }

  private final class SequencerClientTimeSourcesPool(
      connectionPool: SequencerConnectionPool
  )(implicit executionContext: ExecutionContext)
      extends TimeSourcesPool {

    override def readTrustThreshold(): PositiveInt = connectionPool.config.trustThreshold

    override def timeSources(count: PositiveInt, exclusions: Set[SequencerId])(implicit
        traceContext: TraceContext
    ): Seq[
      (SequencerId, time.PositiveFiniteDuration => FutureUnlessShutdown[Option[CantonTimestamp]])
    ] = {
      val sequencerIdToEitherTTimeSource =
        connectionPool
          .getConnections(
            "SequencingTimeClient",
            count,
            excluded = exclusions,
            // We don't have a topology snapshot at hand to restrict sequencers.
            // This might need to be revisited when work on `GetTime` is picked back up.
            acceptableO = None,
          )
          .map { connection =>
            connection.attributes.sequencerId -> ((timeout: time.PositiveFiniteDuration) =>
              connection.getTime(timeout.duration.toScala)
            )
          }
      sequencerIdToEitherTTimeSource.view
        .filterNot { case (sequencerId, _) => exclusions.contains(sequencerId) }
        .map { case (sequencerId, lazyEitherTFUS) =>
          sequencerId -> ((timeout: time.PositiveFiniteDuration) =>
            lazyEitherTFUS(timeout).value.map(_.toOption.flatten)
          )
        }
        .toSeq
    }
  }
}

/** The sequencer client facilitates access to the individual synchronizer sequencer. A client
  * centralizes the message signing operations, as well as the handling and storage of message
  * receipts and delivery proofs, such that this functionality does not have to be duplicated
  * throughout the participant node.
  */
class RichSequencerClientImpl(
    override val psid: PhysicalSynchronizerId,
    override val synchronizerPredecessor: Option[SynchronizerPredecessor],
    member: Member,
    sequencerTransports: SequencerTransports,
    override val connectionPool: SequencerConnectionPool,
    config: SequencerClientConfig,
    testingConfig: TestingConfigInternal,
    synchronizerParametersLookup: DynamicSynchronizerParametersLookup[
      SequencerSynchronizerParameters
    ],
    timeouts: ProcessingTimeout,
    eventValidatorFactory: SequencedEventValidatorFactory,
    override protected[canton] val clock: Clock,
    requestSigner: RequestSigner,
    sequencedEventStore: SequencedEventStore,
    sendTracker: SendTracker,
    metrics: SequencerClientMetrics,
    recorderO: Option[SequencerClientRecorder],
    replayConfigO: Option[ReplayConfig],
    syncCryptoClient: SyncCryptoClient[SyncCryptoApi],
    bftTopologyForInitDownloader: BftTopologyForInitDownloader,
    loggingConfig: LoggingConfig,
    override val trafficStateController: Option[TrafficStateController],
    exitOnFatalErrors: Boolean,
    loggerFactory: NamedLoggerFactory,
    futureSupervisor: FutureSupervisor,
)(implicit override protected val executionContext: ExecutionContext, tracer: Tracer)
    extends SequencerClientImpl(
      psid,
      member,
      sequencerTransports,
      connectionPool,
      config,
      synchronizerParametersLookup,
      timeouts,
      clock,
      requestSigner,
      sequencedEventStore,
      sendTracker,
      metrics,
      recorderO,
      replayConfigO.isDefined,
      syncCryptoClient,
      bftTopologyForInitDownloader,
      loggingConfig,
      exitOnFatalErrors,
      loggerFactory,
      futureSupervisor,
    )
    with RichSequencerClient
    with FlagCloseableAsync
    with HasFlushFuture
    with Spanning
    with HasCloseContext {

  import RichSequencerClientImpl.EventBatchProcessor

  private val sequencerSubscriptionPoolRef = new SingleUseCell[SequencerSubscriptionPool]
  private val postAggregationHandlerRef = new SingleUseCell[PostAggregationHandler]
  private val sequencerAggregatorRef = new SingleUseCell[SequencerAggregator]

  private lazy val deferredSubscriptionHealthSubPool =
    new DelegatingMutableHealthComponent[Int](
      loggerFactory,
      SequencerClient.healthName,
      timeouts,
      states => states.getOrElse(0, ComponentHealthState.NotInitializedState),
      ComponentHealthState.failed("Disconnected from synchronizer"),
    )

  val healthComponent: CloseableHealthComponent = deferredSubscriptionHealthSubPool

  /** Stash for storing the failure that comes out of an application handler, either synchronously
    * or asynchronously. If non-empty, no further events should be sent to the application handler.
    */
  private val applicationHandlerFailure: SingleUseCell[ApplicationHandlerFailure] =
    new SingleUseCell[ApplicationHandlerFailure]

  override def getConnectionPoolHealthStatus: Seq[HealthQuasiComponent] = {
    val (connectionPoolHealth, connectionsHealth) =
      (connectionPool.health, connectionPool.getConnectionsHealthStatus)

    sequencerSubscriptionPoolRef.get.fold(connectionPoolHealth +: connectionsHealth) {
      subscriptionPool =>
        Seq(
          connectionPoolHealth,
          subscriptionPool.health,
        ) ++ connectionsHealth ++ subscriptionPool.getSubscriptionsHealthStatus
    }
  }

  override protected def subscribeAfterInternal(
      priorTimestamp: CantonTimestamp,
      cleanPreheadTsO: Option[CantonTimestamp],
      nonThrottledEventHandler: PossiblyIgnoredApplicationHandler[ClosedEnvelope],
      timeTracker: SynchronizerTimeTracker,
      fetchCleanTimestamp: PeriodicAcknowledgements.FetchCleanTimestamp,
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = {
    val throttledEventHandler = new ThrottlingApplicationEventHandler(loggerFactory).throttle(
      config.maximumInFlightEventBatches,
      nonThrottledEventHandler,
      metrics,
    )
    val subscriptionF = synchronizeWithClosing(functionFullName) {
      for {
        initialPriorEventO <-
          sequencedEventStore
            .find(SequencedEventStore.LatestUpto(priorTimestamp))
            .toOption
            .value

        _ = if (initialPriorEventO.isEmpty) {
          logger.info(s"No event found up to $priorTimestamp. Resubscribing from the beginning.")
        }
        _ = cleanPreheadTsO.zip(initialPriorEventO).fold(()) {
          case (cleanPreheadTs, initialPriorEvent) =>
            ErrorUtil.requireArgument(
              initialPriorEvent.timestamp <= cleanPreheadTs,
              s"The initial prior event's timestamp ${initialPriorEvent.timestamp} is after the clean prehead at $cleanPreheadTs.",
            )
        }

        // bulk-feed the event handler with everything that we already have in the SequencedEventStore
        replayStartTimeInclusive <- ErrorUtil.invalidStateOnLeftAsyncShutdown(
          subscriptionTimestamp(initialPriorEventO.map(_.timestamp)).safeImmediateSuccessor
        )("Cannot determine the replay start time")
        _ = logger.info(
          s"Processing events from the SequencedEventStore from $replayStartTimeInclusive on"
        )

        replayEvents <- sequencedEventStore
          .findRange(
            SequencedEventStore
              .ByTimestampRange(replayStartTimeInclusive, CantonTimestamp.MaxValue),
            limit = None,
          )
          .valueOr { overlap =>
            ErrorUtil.internalError(
              new IllegalStateException(
                s"Sequenced event store's pruning at ${overlap.pruningStatus.timestamp} is at or after the resubscription at $replayStartTimeInclusive."
              )
            )
          }
        subscriptionStartsAt = replayEvents.headOption.fold(
          cleanPreheadTsO.fold(SubscriptionStart.FreshSubscription: SubscriptionStart)(
            SubscriptionStart.CleanHeadResubscriptionStart.apply
          )
        )(replayEv =>
          SubscriptionStart.ReplayResubscriptionStart(replayEv.timestamp, cleanPreheadTsO)
        )
        _ = replayEvents.lastOption
          .orElse(initialPriorEventO)
          .foreach(event => timeTracker.subscriptionResumesAfter(event.timestamp))
        _ <- throttledEventHandler.subscriptionStartsAt(subscriptionStartsAt)

        eventBatches = replayEvents.grouped(config.eventInboxSize.unwrap)
        _ <-
          MonadUtil
            .sequentialTraverse_(eventBatches)(processEventBatch(throttledEventHandler, _))
            .valueOr(err => throw SequencerClientSubscriptionException(err))

      } yield {
        val preSubscriptionEvent = replayEvents.lastOption.orElse(initialPriorEventO)
        val monotonicityCheckerPreviousTimestamp = preSubscriptionEvent.map(_.timestamp)
        logger.debug(
          s"Monotonicity checker initialized with timestamp $monotonicityCheckerPreviousTimestamp"
        )
        val monotonicityChecker = new SequencedEventMonotonicityChecker(
          monotonicityCheckerPreviousTimestamp,
          loggerFactory,
        )
        val applicationHandler = monotonicityChecker.handler(
          StoreSequencedEvent(sequencedEventStore, psid, loggerFactory).apply(
            timeTracker.wrapHandler(throttledEventHandler)
          )
        )

        val subscriptionPoolConfig =
          SequencerSubscriptionPoolConfig.fromSequencerTransports(sequencerTransports)
        val eventBatchProcessor = new EventBatchProcessor {
          override def process(
              eventBatch: Seq[SequencedSerializedEvent]
          ): EitherT[FutureUnlessShutdown, ApplicationHandlerFailure, Unit] =
            processEventBatch(applicationHandler, eventBatch)
        }

        val postAggregationHandler = new PostAggregationHandlerImpl(
          addToFlushAndLogError _,
          config.eventInboxSize,
          eventBatchProcessor,
          hasSynchronizeWithClosing = this,
          loggerFactory,
        )
        postAggregationHandlerRef
          .putIfAbsent(postAggregationHandler)
          .foreach(_ => ErrorUtil.invalidState("Post aggregation handler already exists"))

        val sequencerAggregator = SequencerAggregator.create(
          config.useNewAggregator,
          postAggregationHandler,
          syncCryptoClient.pureCrypto,
          psid.protocolVersion,
          config.eventInboxSize,
          config.pastEventsCacheSize,
          loggerFactory,
          MessageAggregationConfig.fromSequencerTransports(sequencerTransports),
          updateSendTracker = sendTracker.update,
          notifyNewEvent =
            event => sequencerSubscriptionPoolRef.get.foreach(_.checkLiveness(event)),
          timeouts,
          futureSupervisor,
        )
        sequencerAggregatorRef
          .putIfAbsent(sequencerAggregator)
          .foreach(_ => ErrorUtil.invalidState("Sequencer aggregator already exists"))

        val subscriptionWrapperFactory = replayConfigO match {
          case Some(ReplayConfig(recordingConfig, SequencerEvents)) =>
            logger.debug(s"using ReplaySequencerSubscription due to replay action SequencerEvents")
            new ReplaySequencerSubscriptionWrapperFactory(
              eventValidatorFactory,
              recordingConfig.fullFilePath,
              timeouts,
              loggerFactory,
            )

          case Some(ReplayConfig(_recordingConfig, _action: SequencerSends)) =>
            logger.debug(s"using NullSequencerSubscription due to replay action SequencerSends")
            new NoOpSequencerSubscriptionWrapperFactory(timeouts, loggerFactory)

          case None =>
            // Regular subscription factory
            new SequencerSubscriptionWrapperFactoryImpl(
              eventValidatorFactory,
              timeouts,
              loggerFactory,
            )
        }

        val subscriptionHandlerFactory = new SubscriptionHandlerFactoryImpl(
          clock,
          metrics,
          applicationHandlerFailure,
          recorderO,
          sequencerAggregator,
          eventDelay,
          timeouts,
        )

        val sequencerSubscriptionPoolFactory = new SequencerSubscriptionPoolFactoryImpl(
          subscriptionWrapperFactory,
          subscriptionHandlerFactory,
          metrics.connectionPool,
          connectionPool.metricsContext,
          timeouts,
          loggerFactory,
        )

        val sequencerSubscriptionPool = sequencerSubscriptionPoolFactory.create(
          subscriptionPoolConfig,
          connectionPool,
          member,
          preSubscriptionEvent,
          sequencerAggregator,
          config.useNewAggregator,
        )
        sequencerSubscriptionPoolRef
          .putIfAbsent(sequencerSubscriptionPool)
          .foreach(_ => ErrorUtil.invalidState("Sequencer subscription pool already exists"))

        subscriptionPoolCompletePromise.completeWith(sequencerSubscriptionPool.completion)
        sequencerSubscriptionPool.completion.onComplete { closeReason =>
          noTracingLogger.debug(
            s"The sequencer subscription pool has been closed. Closing sequencer client. Close reason: $closeReason"
          )
          close()
        }

        deferredSubscriptionHealthSubPool.set(0, sequencerSubscriptionPool.health)

        sequencerSubscriptionPool.start()

        // periodically acknowledge that we've successfully processed up to the clean counter
        // We only need to it setup once; the sequencer client will direct the acknowledgements to the
        // right transport.
        periodicAcknowledgementsRef.set(
          PeriodicAcknowledgements
            .create(
              interval = config.acknowledgementInterval.underlying,
              isHealthy = deferredSubscriptionHealthSubPool.getState.isAlive,
              client = RichSequencerClientImpl.this,
              fetchCleanTimestamp = fetchCleanTimestamp,
              clock,
              timeouts,
              loggerFactory,
            )
            .some
        )
      }
    }
    FutureUnlessShutdownUtil.logOnFailureUnlessShutdown(
      subscriptionF,
      "Sequencer subscription failed",
    )
  }

  private val eventDelay: DelaySequencedEvent = {
    val first = testingConfig.testSequencerClientFor.find(elem =>
      elem.memberName === member.identifier.unwrap &&
        elem.synchronizerName === psid.logical.identifier.unwrap
    )

    first match {
      case Some(value) =>
        DelayedSequencerClient.registerAndCreate(
          value.environmentId,
          psid,
          member.uid.toString,
        )
      case None => NoDelay
    }
  }

  // overridable for testing to avoid exiting the jvm in tests
  protected def exitOnFatalError(message: String, logger: TracedLogger)(implicit
      traceContext: TraceContext
  ): Unit = FatalError.exitOnFatalError(message, logger)

  /** If the returned future fails, contains a [[scala.Left$]] or
    * [[com.digitalasset.canton.lifecycle.UnlessShutdown.AbortedDueToShutdown]] then
    * [[applicationHandlerFailure]] contains an error.
    */
  private def processEventBatch[
      Box[+B <: GenBatch[?]] <: ProcessingSequencedEvent[B],
      Env <: Envelope[?],
  ](
      eventHandler: UnthrottledApplicationHandler[Lambda[
        `+X <: Envelope[_]` => Traced[Seq[Box[Batch[X]]]]
      ], Env],
      eventBatch: Seq[Box[Batch[Env]]],
  ): EitherT[FutureUnlessShutdown, ApplicationHandlerFailure, Unit] =
    NonEmpty
      .from(eventBatch)
      .fold(EitherT.pure[FutureUnlessShutdown, ApplicationHandlerFailure](())) { eventBatchNE =>
        applicationHandlerFailure.get.fold {
          implicit val batchTraceContext: TraceContext =
            TraceContext.ofBatch("process_event_batch")(eventBatch)(logger)
          val lastTimestamp = eventBatchNE.last1.timestamp
          val firstEvent = eventBatchNE.head1
          val firstTimestamp = firstEvent.timestamp
          import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.TimerOnShutdownSyntax
          metrics.handler.numEvents.inc(eventBatch.size.toLong)(MetricsContext.Empty)
          logger.debug(
            s"Passing ${eventBatch.size} events to the application handler ${eventHandler.name}."
          )
          // Measure only the synchronous part of the application handler so that we see how much the application handler
          // contributes to the sequential processing bottleneck.
          val asyncResultFT =
            Try(
              Timed
                .futureUS(metrics.handler.applicationHandle, eventHandler(Traced(eventBatch)))
            )

          def putApplicationHandlerFailure(
              failure: ApplicationHandlerFailure
          ): ApplicationHandlerFailure = {
            val alreadyCompleted = applicationHandlerFailure.putIfAbsent(failure)
            alreadyCompleted.foreach { earlierFailure =>
              logger.debug(show"Another event processing has previously failed: $earlierFailure")
            }
            logger.debug("Clearing the receivedEvents queue to unblock the subscription.")
            // Clear the receivedEvents queue, because the thread that inserts new events to the queue may block.
            // Clearing the queue is potentially dangerous, because it may result in data loss.
            // To prevent that, clear the queue only after setting applicationHandlerFailure.
            // - Once the applicationHandlerFailure has been set, any subsequent invocations of this method won't invoke
            //   the application handler.
            // - Ongoing invocations of this method are not affected by clearing the queue,
            //   because the events processed by the ongoing invocation have been drained from the queue before clearing.
            sequencerAggregatorRef.get.foreach(_.clearEventQueue())
            failure
          }

          def handleException(error: Throwable, eventType: String): ApplicationHandlerFailure =
            error match {
              case _ if isClosing =>
                logger.info(
                  s"$eventType event processing failed for event batch with sequencing timestamps $firstTimestamp to $lastTimestamp, most likely due to an ongoing shutdown",
                  error,
                )
                putApplicationHandlerFailure(ApplicationHandlerShutdown)

              case _ =>
                logger.error(
                  s"$eventType event processing failed for event batch with sequencing timestamps $firstTimestamp to $lastTimestamp.",
                  error,
                )
                putApplicationHandlerFailure(
                  ApplicationHandlerException(error, firstTimestamp, lastTimestamp)
                )
            }

          def handleAsyncResult(
              asyncResultF: FutureUnlessShutdown[AsyncResult[UnthrottledAsync]]
          ): EitherT[FutureUnlessShutdown, ApplicationHandlerFailure, Unit] =
            EitherT(asyncResultF.transformIntoSuccess {
              case Success(UnlessShutdown.Outcome(result)) =>
                val asyncSignalledF = result.unwrap.transformWith {
                  case Success(Outcome(UnthrottledImmediate)) =>
                    FutureUnlessShutdown.unit
                  // If there's an UnthrottledAsync computation, make sure to fail the sequencer client
                  // if it failed
                  case Success(Outcome(UnthrottledAsyncF(future))) =>
                    future.transformIntoSuccess { innerResult =>
                      innerResult match {
                        case Success(value) =>
                          value.onShutdown(
                            putApplicationHandlerFailure(ApplicationHandlerShutdown).discard
                          )
                        case Failure(error) =>
                          handleException(error, eventType = "Unthrottled").discard
                      }
                      UnlessShutdown.unit
                    }
                  case Success(AbortedDueToShutdown) =>
                    FutureUnlessShutdown
                      .pure(putApplicationHandlerFailure(ApplicationHandlerShutdown).discard)
                  case Failure(error) =>
                    FutureUnlessShutdown
                      .pure(handleException(error, eventType = "Asynchronous").discard)
                } // note, we are adding our async processing to the flush future, so we know once the async processing has finished
                addToFlushAndLogErrorUS(
                  s"asynchronous event processing for event batch with sequencing timestamps $firstTimestamp to $lastTimestamp."
                )(asyncSignalledF)
                // we do not wait for the async results to finish, we are done here once the synchronous part is done
                UnlessShutdown.Outcome(Either.unit)

              case Success(UnlessShutdown.AbortedDueToShutdown) =>
                putApplicationHandlerFailure(ApplicationHandlerShutdown).discard
                UnlessShutdown.Outcome(Left(ApplicationHandlerShutdown))
              case Failure(ex) =>
                val failure = handleException(ex, eventType = "Synchronous")
                UnlessShutdown.Outcome(Left(failure))
            })

          // note, here, we created the asyncResultF, which means we've completed the synchronous processing part.
          asyncResultFT.fold(
            error =>
              EitherT
                .leftT[FutureUnlessShutdown, Unit](
                  handleException(error, eventType = "Synchronous")
                ),
            handleAsyncResult,
          )
        }(EitherT.leftT[FutureUnlessShutdown, Unit](_))
      }

  override def changeTransport(
      sequencerTransports: SequencerTransports,
      newConnectionPoolConfig: SequencerConnectionPoolConfig,
  )(implicit traceContext: TraceContext): Either[String, Unit] =
    for {
      _ <- connectionPool
        .updateConfig(newConnectionPoolConfig)
        .leftMap(error => s"Failed to update connection pool configuration: $error")
    } yield {
      sequencerSubscriptionPoolRef.get.foreach { subscriptionPool =>
        val newSubscriptionPoolConfig =
          SequencerSubscriptionPoolConfig.fromSequencerTransports(sequencerTransports)
        subscriptionPool.updateConfig(newSubscriptionPoolConfig)
      }
      sequencerAggregatorRef.get.foreach(
        _.changeMessageAggregationConfig(
          MessageAggregationConfig.fromSequencerTransports(sequencerTransports)
        )
      )
      sequencersTransportState.changeTransport(sequencerTransports)
    }

  private val subscriptionPoolCompletePromise = Promise[SequencerClient.CloseReason]()

  /** Future which is completed when the client is not functional any more and is ready to be
    * closed. The value with which the future is completed will indicate the reason for completion.
    */
  def completion: FutureUnlessShutdown[SequencerClient.CloseReason] =
    FutureUnlessShutdown.outcomeF(subscriptionPoolCompletePromise.future)

  private def waitForHandlerToComplete(): Unit = {
    import TraceContext.Implicits.Empty.*
    logger.trace(s"Wait for the handler to become idle")
    // This logs a warning if the handle does not become idle within 60 seconds.
    // This happens because the handler is not making progress, for example due to a db outage.
    val fut = postAggregationHandlerRef.get.map(_.handlerIsIdleF).getOrElse(Future.unit)
    valueOrLog(
      FutureUnlessShutdown.outcomeF(fut),
      timeoutMessage = s"Clean close of the sequencer subscriptions timed out",
      timeout = timeouts.shutdownProcessing.unwrap,
    ).discard
  }

  override protected def closeAsync(): Seq[AsyncOrSyncCloseable] =
    Seq(
      SyncCloseable(
        "sequencer-subscription-pool",
        toCloseableOption(sequencerSubscriptionPoolRef.get).close(),
      ),
      SyncCloseable("connection-pool", connectionPool.close()),
      SyncCloseable("sequencer-aggregator", toCloseableOption(sequencerAggregatorRef.get).close()),
      SyncCloseable("sequencer-send-tracker", sendTracker.close()),
      // see comments above why we need two flushes
      flushCloseable("sequencer-client-flush-sync", timeouts.shutdownProcessing),
      flushCloseable("sequencer-client-flush-async", timeouts.shutdownProcessing),
      SyncCloseable("handler-becomes-idle", waitForHandlerToComplete()),
      SyncCloseable(
        "sequencer-client-periodic-ack",
        toCloseableOption(periodicAcknowledgementsRef.get).close(),
      ),
      SyncCloseable("sequencer-client-recorder", recorderO.foreach(_.close())),
      SyncCloseable("deferred-subscription-health", deferredSubscriptionHealthSubPool.close()),
    )

  /** Returns a future that completes after asynchronous processing has completed for all events
    * whose synchronous processing has been completed prior to this call. May complete earlier if
    * event processing has failed.
    */
  @VisibleForTesting
  def flush(): FutureUnlessShutdown[Unit] = FutureUnlessShutdown.outcomeF(doFlush())

  /** Await the completion of `future`. Log a message if the future does not complete within
    * `timeout`. If the `future` fails with an exception within `timeout`, this method rethrows the
    * exception.
    *
    * Instead of using this method, you should use the respective method on one of the
    * ProcessingTimeouts
    *
    * @return
    *   Optionally the completed value of `future` if it successfully completes in time.
    */
  private def valueOrLog[T](
      future: FutureUnlessShutdown[T],
      timeoutMessage: => String,
      timeout: Duration,
      level: Level = Level.WARN,
      stackTraceFilter: Thread => Boolean = defaultStackTraceFilter,
  )(implicit loggingContext: ErrorLoggingContext): Option[T] = {
    // Use Await.ready instead of Await.result to be able to tell the difference between the awaitable throwing a
    // TimeoutException and a TimeoutException being thrown because the awaitable is not ready.
    val ready = Try(Await.ready(future.unwrap, timeout))
    ready match {
      case Success(awaited) =>
        val result = awaited.value.getOrElse(
          throw new RuntimeException(s"Future $future not completed after successful Await.ready.")
        )
        Some(
          result.fold(throw _, _.onShutdown(throw new RuntimeException("Aborted due to shutdown")))
        )

      case Failure(timeoutExc: TimeoutException) =>
        val stackTraces = StackTraceUtil.formatStackTrace(stackTraceFilter)
        if (stackTraces.isEmpty)
          LoggerUtil.logThrowableAtLevel(level, timeoutMessage, timeoutExc)
        else
          LoggerUtil.logThrowableAtLevel(
            level,
            s"$timeoutMessage\nStack traces:\n$stackTraces",
            timeoutExc,
          )
        None

      case Failure(exc) => ErrorUtil.internalError(exc)
    }
  }
}

object RichSequencerClientImpl {
  trait EventBatchProcessor {
    def process(
        eventBatch: Seq[SequencedSerializedEvent]
    ): EitherT[FutureUnlessShutdown, ApplicationHandlerFailure, Unit]
  }
}

/** This sequencer client implementation is specialized for a direct connection by a sequencer to
  * itself. It only supports a single direct connection for a subscription.
  */
class SequencerClientImplPekko[E: Pretty](
    psid: PhysicalSynchronizerId,
    member: Member,
    connectionContainer: ConnectionContainer[E],
    sequencerTransports: SequencerTransports,
    connectionPool: SequencerConnectionPool,
    config: SequencerClientConfig,
    synchronizerParametersLookup: DynamicSynchronizerParametersLookup[
      SequencerSynchronizerParameters
    ],
    timeouts: ProcessingTimeout,
    eventValidatorFactory: SequencedEventValidatorFactory,
    override protected[canton] val clock: Clock,
    requestSigner: RequestSigner,
    sequencedEventStore: SequencedEventStore,
    sendTracker: SendTracker,
    metrics: SequencerClientMetrics,
    recorderO: Option[SequencerClientRecorder],
    replayEnabled: Boolean,
    syncCryptoClient: SyncCryptoClient[SyncCryptoApi],
    bftTopologyForInitDownloader: BftTopologyForInitDownloader,
    loggingConfig: LoggingConfig,
    override val trafficStateController: Option[TrafficStateController],
    exitOnTimeout: Boolean,
    loggerFactory: NamedLoggerFactory,
    futureSupervisor: FutureSupervisor,
)(implicit
    override protected val executionContext: ExecutionContext,
    tracer: Tracer,
    materializer: Materializer,
) extends SequencerClientImpl(
      psid,
      member,
      sequencerTransports,
      connectionPool,
      config,
      synchronizerParametersLookup,
      timeouts,
      clock,
      requestSigner,
      sequencedEventStore,
      sendTracker,
      metrics,
      recorderO,
      replayEnabled,
      syncCryptoClient,
      bftTopologyForInitDownloader,
      loggingConfig,
      exitOnTimeout,
      loggerFactory,
      futureSupervisor,
    ) {

  override protected def synchronizerPredecessor: Option[SynchronizerPredecessor] = None

  import SequencerClientImplPekko.*

  private val subscriptionHandle: AtomicReference[Option[SubscriptionHandle]] =
    new AtomicReference[Option[SubscriptionHandle]](None)
  override protected def subscribeAfterInternal(
      priorTimestamp: CantonTimestamp,
      cleanPreheadTsO: Option[CantonTimestamp],
      nonThrottledEventHandler: PossiblyIgnoredApplicationHandler[ClosedEnvelope],
      timeTracker: SynchronizerTimeTracker,
      fetchCleanTimestamp: FetchCleanTimestamp,
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = {
    val throttledEventHandler =
      new ThrottlingApplicationEventHandler(loggerFactory).throttle(
        config.maximumInFlightEventBatches,
        nonThrottledEventHandler,
        metrics,
      )
    val subscriptionF = synchronizeWithClosing(functionFullName) {
      for {
        initialPriorEventO <-
          sequencedEventStore
            .find(SequencedEventStore.LatestUpto(priorTimestamp))
            .toOption
            .value

        _ = if (initialPriorEventO.isEmpty) {
          logger.info(s"No event found up to $priorTimestamp. Resubscribing from the beginning.")
        }
        _ = cleanPreheadTsO.zip(initialPriorEventO).fold(()) {
          case (cleanPreheadTs, initialPriorEvent) =>
            ErrorUtil.requireArgument(
              initialPriorEvent.timestamp <= cleanPreheadTs,
              s"The initial prior event's timestamp ${initialPriorEvent.timestamp} is after the clean prehead at $cleanPreheadTs.",
            )
        }

        // bulk-feed the event handler with everything that we already have in the SequencedEventStore
        replayStartTimeInclusive <- ErrorUtil.invalidStateOnLeftAsyncShutdown(
          subscriptionTimestamp(initialPriorEventO.map(_.timestamp)).safeImmediateSuccessor
        )("Cannot determine the replay start time")
        _ = logger.info(
          s"Processing events from the SequencedEventStore from $replayStartTimeInclusive on"
        )

        replayEvents <- sequencedEventStore
          .findRange(
            SequencedEventStore
              .ByTimestampRange(replayStartTimeInclusive, CantonTimestamp.MaxValue),
            limit = None,
          )
          .valueOr { overlap =>
            ErrorUtil.internalError(
              new IllegalStateException(
                s"Sequenced event store's pruning at ${overlap.pruningStatus.timestamp} is at or after the resubscription at $replayStartTimeInclusive."
              )
            )
          }

        subscriptionStartsAt = replayEvents.headOption.fold(
          cleanPreheadTsO.fold(SubscriptionStart.FreshSubscription: SubscriptionStart)(
            SubscriptionStart.CleanHeadResubscriptionStart.apply
          )
        )(replayEv =>
          SubscriptionStart.ReplayResubscriptionStart(replayEv.timestamp, cleanPreheadTsO)
        )
        _ = replayEvents.lastOption
          .orElse(initialPriorEventO)
          .foreach(event => timeTracker.subscriptionResumesAfter(event.timestamp))
        _ <- throttledEventHandler.subscriptionStartsAt(subscriptionStartsAt)
      } yield {
        val preSubscriptionEvent = replayEvents.lastOption
          .map { event =>
            logger.debug(s"Using the last replay event for pre-subscription: $event")
            event
          }
          .orElse {
            logger.debug(
              s"Using the initial prior event for pre-subscription: $initialPriorEventO"
            )
            initialPriorEventO
          }
        val startingTimestamp = preSubscriptionEvent.map(_.timestamp)
        val initialTimestampOrPriorEvent = preSubscriptionEvent.toRight(startingTimestamp)
        lazy val subscriptionStartLogMessage = initialTimestampOrPriorEvent match {
          case Left(timestampO) =>
            val timestampString =
              timestampO.map(timestamp => s"the timestamp $timestamp").getOrElse("the beginning")
            s"Subscription starts without prior event at $timestampString"
          case Right(event) =>
            s"Subscription starts at prior event at ${event.timestamp}"
        }
        logger.debug(subscriptionStartLogMessage)

        val aggregator = new SequencerAggregatorPekko(
          psid,
          eventValidatorFactory.create(_),
          bufferSize = PositiveInt.one,
          syncCryptoClient.pureCrypto,
          loggerFactory,
          // TODO(#13789) wire this up
          enableInvariantCheck = false,
        )

        val replayCompleted = mkPromise[Unit]("replay-of-sequenced-events", futureSupervisor)

        val batchedReplayedEvents = replayEvents
          .grouped(config.eventInboxSize.unwrap)
          .map { batch =>
            val batchTraceContext = TraceContext.ofBatch("replay_sequenced_events")(batch)(logger)
            WithPromise(Traced(batch)(batchTraceContext))()
          }
          .toSeq
        // Zip together all the completions of the replayed events.
        // Unbounded parallelism is deliberate: this only waits on promises that are completed
        // elsewhere. It starts no work, so there is nothing to limit.
        val replayCompletion =
          MonadUtil.parTraverseUnbounded_(batchedReplayedEvents)(_.promise.future)
        replayCompleted.completeWithUS(FutureUnlessShutdown.outcomeF(replayCompletion)).discard

        val replayedEventsSource =
          Source(batchedReplayedEvents).map(Right(_)).viaMat(KillSwitches.single)(Keep.right)

        val connection = connectionContainer.connection
        val sequencerId = connection.attributes.sequencerId
        val subscriptionFactory = SequencerSubscriptionFactoryPekko.fromConnection(
          sequencerId,
          connection,
          member,
          protocolVersion,
        )

        val sequencerConnectionConfig =
          OrderedBucketMergeConfig[SequencerId, HasSequencerSubscriptionFactoryPekko[E]](
            sequencerTransports.sequencerTrustThreshold,
            NonEmpty(Map, sequencerId -> subscriptionFactory),
          )

        val configSource = Source
          .single(sequencerConnectionConfig)
          .concat(Source.never)
          .viaMat(KillSwitches.single)(Keep.right)

        val monotonicityCheckerPreviousTimestamp = preSubscriptionEvent.map(_.timestamp)
        logger.debug(
          s"Monotonicity checker initialized with timestamp $monotonicityCheckerPreviousTimestamp"
        )
        val monotonicityChecker = new SequencedEventMonotonicityChecker(
          previousEventTimestamp = monotonicityCheckerPreviousTimestamp,
          loggerFactory,
        )
        val storeSequencedEvent =
          StoreSequencedEvent(sequencedEventStore, psid, loggerFactory)

        val aggregatorFlow = aggregator.aggregateFlow(initialTimestampOrPriorEvent)
        val subscriptionSource = configSource
          .viaMat(aggregatorFlow)(Keep.both)
          .injectKillSwitch { case (killSwitch, _) => killSwitch }
          .via(monotonicityChecker.flow)
          .map(_.value)
          .via(batchFlow)
          .map { controlOrEvent =>
            controlOrEvent.map { tracedEvents =>
              sendTracker.update(tracedEvents.value)
              tracedEvents
            }
          }
          .map(_.map(eventBatch => WithPromise(eventBatch)()))

        type F1[+A] = Either[SubscriptionControl[E], WithPromise[A]]
        implicit val singletonTraverseT: SingletonTraverse.Aux[F1, Promise[Unit]] =
          SingletonTraverse[Either[SubscriptionControl[E], *]]
            .composeWith(SingletonTraverse[WithPromise])(Keep.right)
        val persistedSubscriptionSource = subscriptionSource
          .via(storeSequencedEvent.flow[F1])
          .via(timeTracker.flow[F1, ClosedEnvelope])

        val eventSource: Source[
          Either[SubscriptionControl[E], WithPromise[Traced[
            Seq[PossiblyIgnoredSerializedEvent]
          ]]],
          (KillSwitch, FutureUnlessShutdown[Done], HealthComponent),
        ] = replayedEventsSource.concatLazyMat(persistedSubscriptionSource) {
          (replayedKillSwitch, subscriptionMat) =>
            val (subscriptionKillSwitch, (doneF, health)) = subscriptionMat
            val combinedKillSwitch =
              new CombinedKillSwitch(replayedKillSwitch, subscriptionKillSwitch)
            (combinedKillSwitch, FutureUnlessShutdown.recoverFromAbortException(doneF), health)
        }

        type F2[+X] = WithKillSwitch[F1[X]]
        implicit val singletonTraverseF: SingletonTraverse.Aux[F2, (KillSwitch, Promise[Unit])] =
          SingletonTraverse[WithKillSwitch].composeWith(SingletonTraverse[F1])(Keep.both)

        val applicationHandlerPekko = new ApplicationHandlerPekko[F2, (KillSwitch, Promise[Unit])](
          throttledEventHandler,
          metrics,
          loggerFactory,
          { case (killSwitch, _) => killSwitch },
        )

        val stream = eventSource
          .injectKillSwitch { case (killSwitch, _, _) => killSwitch }
          .via(applicationHandlerPekko.asFlow(config.maximumInFlightEventBatches))
          // Mark that the application handler has finished a given batch of promises.
          .map(_.map(_.map { withPromise =>
            val completion = withPromise.value match {
              case Outcome(Left(error)) => Failure(SequencerClientSubscriptionException(error))
              case _ => TryUtil.unit

            }
            withPromise.promise.tryComplete(completion).discard[Boolean]
            withPromise
          }))
          .collect {
            // Discard AbortedDueToShutdown and normal asynchronous results:
            // AbortedDueToShutdown may originate from asynchronous processing,
            // but the root cause of the shutdown could be a failure in the synchronous processing,
            // possibly for a later event.
            // So a regular shutdown will appear as a normal completion of the stream.
            //
            // Also discard control messages (Left).
            //  TODO(#13789) This may change when we support dynamic transport changes
            case WithKillSwitch(Right(WithPromise(Outcome(Left(error))))) =>
              error
          }
          .toMat(Sink.lastOption) { (matEventSource, lastF) =>
            val extractedFailureF = FutureUnlessShutdown.recoverFromAbortException(lastF).flatMap {
              case None =>
                logger.debug("sequencer subscription stream terminated normally")
                FutureUnlessShutdown.abortedDueToShutdown
              case Some(error) =>
                logger.debug(s"sequencer subscription stream terminated abnormally: $error")
                FutureUnlessShutdown.pure(error)
            }
            matEventSource -> extractedFailureF
          }

        val ((killSwitch, subscriptionDoneF, health), completion) =
          PekkoUtil.runSupervised(
            stream,
            errorLogMessagePrefix = "Sequencer subscription failed",
            reportExceptionAtInfo = UnlessShutdown.isAbortedDueToShutdownException,
          )
        val handle = SubscriptionHandle(killSwitch, subscriptionDoneF, completion)
        subscriptionHandle.getAndSet(Some(handle)).foreach { _ =>
          // TODO(#13789) Clean up the error logging.
          ErrorUtil.invalidState(s"The sequencer client already has a running subscription")
        }

        // periodically acknowledge that we've successfully processed up to the clean counter
        // We only need to it setup once; the sequencer client will direct the acknowledgements to the
        // right transport.
        periodicAcknowledgementsRef.set(
          PeriodicAcknowledgements
            .create(
              config.acknowledgementInterval.underlying,
              isHealthy = health.getState.isAlive,
              this,
              fetchCleanTimestamp,
              clock,
              timeouts,
              loggerFactory,
            )
            .some
        )

        replayCompleted.futureUS
      }
    }
    // we may have actually not created a subscription if we have been closed
    val loggedAbortF = subscriptionF.flatten

    FutureUnlessShutdownUtil.logOnFailureUnlessShutdown(
      loggedAbortF,
      "Sequencer subscription failed",
    )
  }

  private def batchFlow[A, B <: HasTraceContext](implicit
      traceContext: TraceContext
  ): Flow[Either[A, B], Either[A, Traced[Seq[B]]], NotUsed] =
    Flow[Either[A, B]]
      .batchNForMaxBatchSize(maxBatchSize = config.eventInboxSize.unwrap, maxBatchCount = 1)
      .mapConcat { batchBuffer =>
        val batchesOrError =
          IterableUtil.spansBy(batchBuffer.toSeq)(_.isRight).flatMap { case (_, block) =>
            val (lefts, rights) = block.forgetNE.separate
            ErrorUtil.requireState(
              lefts.isEmpty || rights.isEmpty,
              "spansBy returned Lefts and Rights in the same block",
            )
            if (lefts.isEmpty) {
              val batchTraceContext = TraceContext.ofBatch("batch_flow")(rights)(logger)
              Seq(Right(Traced(rights)(batchTraceContext)))
            } else lefts.map(left => Left(left))
          }
        batchesOrError
      }

  override protected def closeAsync(): Seq[AsyncOrSyncCloseable] =
    subscriptionHandle.get.toList.flatMap { handle =>
      import com.digitalasset.canton.tracing.TraceContext.Implicits.Empty.*

      Seq(
        SyncCloseable("subscription kill switch", handle.killSwitch.shutdown()),
        AsyncCloseable(
          "subscription completion",
          handle.sourceCompletion.unwrap,
          timeouts.shutdownProcessing,
        ),
        AsyncCloseable(
          "application handler completion",
          handle.applicationHandlerCompletion.unwrap,
          timeouts.shutdownProcessing,
        ),
      )
    } ++ Seq(
      SyncCloseable("sequencer-send-tracker", sendTracker.close()),
      SyncCloseable("connection-pool", connectionPool.close()),
    )
}

object SequencerClientImplPekko {
  private final case class WithPromise[+A](override val value: A)(
      val promise: Promise[Unit] = Promise[Unit]()
  ) extends WithGeneric[A, Promise[Unit], WithPromise] {
    override protected def added: Promise[Unit] = promise
    override protected def update[AA](value: AA): WithPromise[AA] = copy(value)(promise)
  }
  private object WithPromise extends WithGenericCompanion {
    implicit val singletonTraverseWithPromise: SingletonTraverse.Aux[WithPromise, Promise[Unit]] =
      singletonTraverseWithGeneric[Promise[Unit], WithPromise]
  }

  private final case class SubscriptionHandle(
      killSwitch: KillSwitch,
      sourceCompletion: FutureUnlessShutdown[Done],
      applicationHandlerCompletion: FutureUnlessShutdown[ApplicationHandlerError],
  )

  private sealed trait BatchCounterRange
      extends Product
      with Serializable
      with PrettyPrintingFromCompanion
  private case object EmptyBatch extends BatchCounterRange {
    override def prettyCompanion: PrettyPrintingCompanion[EmptyBatch.type] =
      EmptyBatchPrettyPrintingCompanion
  }
  private object EmptyBatchPrettyPrintingCompanion
      extends PrettyPrintingCompanion[EmptyBatch.type] {
    override protected val pretty: Pretty[EmptyBatch.type] = prettyOfObject[EmptyBatch.type]
  }
  private final case class NonEmptyBatchCounterRange(start: SequencerCounter, end: SequencerCounter)
      extends BatchCounterRange {
    override def prettyCompanion: PrettyPrintingCompanion[NonEmptyBatchCounterRange] =
      NonEmptyBatchCounterRange
  }
  private object NonEmptyBatchCounterRange
      extends PrettyPrintingCompanion[NonEmptyBatchCounterRange] {
    override protected val pretty: Pretty[NonEmptyBatchCounterRange] =
      prettyInfix(_.start, "->", _.end)
  }
  private object BatchCounterRange {
    def apply(
        batch: Traced[Seq[PossiblyIgnoredSerializedEvent]]
    ): BatchCounterRange =
      NonEmpty.from(batch.value) match {
        case None => EmptyBatch
        case Some(batchNE) =>
          NonEmptyBatchCounterRange(batchNE.head1.counter, batchNE.last1.counter)
      }
  }
}

object SequencerClient {
  val healthName: String = "sequencer-client"

  final case class ConnectionContainer[E](
      connection: SequencerConnectionWithPekkoSubscribe.Aux[E]
  )

  final case class SequencerTransports private (
      sequencerTrustThreshold: PositiveInt,
      sequencerLivenessMargin: NonNegativeInt,
      submissionRequestAmplification: SubmissionRequestAmplification,
      sequencerConnectionPoolDelays: SequencerConnectionPoolDelays,
      subscriptionLivenessLimits: SubscriptionLivenessLimits,
  )

  object SequencerTransports {
    def from(
        sequencerSignatureThreshold: PositiveInt,
        sequencerLivenessMargin: NonNegativeInt,
        submissionRequestAmplification: SubmissionRequestAmplification,
        sequencerConnectionPoolDelays: SequencerConnectionPoolDelays,
        subscriptionLivenessLimits: SubscriptionLivenessLimits,
    ): SequencerTransports =
      SequencerTransports(
        sequencerTrustThreshold = sequencerSignatureThreshold,
        sequencerLivenessMargin = sequencerLivenessMargin,
        submissionRequestAmplification = submissionRequestAmplification,
        sequencerConnectionPoolDelays = sequencerConnectionPoolDelays,
        subscriptionLivenessLimits = subscriptionLivenessLimits,
      )

    def default: SequencerTransports =
      SequencerTransports(
        sequencerTrustThreshold = PositiveInt.one,
        sequencerLivenessMargin = NonNegativeInt.zero,
        SubmissionRequestAmplification.NoAmplification,
        SequencerConnectionPoolDelays.default,
        SubscriptionLivenessLimits.default,
      )
  }

  def wrapConnection[E](
      connection: SequencerConnectionWithPekkoSubscribe.Aux[E]
  ): ConnectionContainer[E] =
    ConnectionContainer(connection)

  sealed trait CloseReason

  object CloseReason {

    trait ErrorfulCloseReason

    final case class PermissionDenied(cause: String) extends CloseReason

    final case class UnrecoverableError(cause: String) extends ErrorfulCloseReason with CloseReason

    final case class UnrecoverableException(throwable: Throwable)
        extends ErrorfulCloseReason
        with CloseReason

    case object ClientShutdown extends CloseReason
  }

  def loggerFactoryWithSequencerAlias(
      loggerFactory: NamedLoggerFactory,
      sequencerAlias: SequencerAlias,
  ): NamedLoggerFactory =
    loggerFactory.append("sequencerAlias", sequencerAlias.unwrap)

  def loggerFactoryWithSequencerId(
      loggerFactory: NamedLoggerFactory,
      sequencerId: SequencerId,
  ): NamedLoggerFactory =
    loggerFactory.append("sequencerId", sequencerId.uid.toString)
}
