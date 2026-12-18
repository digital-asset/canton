// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.sequencing.client

import cats.data.EitherT
import cats.syntax.either.*
import cats.syntax.eq.*
import cats.syntax.foldable.*
import cats.syntax.traverse.*
import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.crypto.{
  HashPurpose,
  SignatureCheckError,
  SyncCryptoApi,
  SyncCryptoClient,
}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.error.CantonError
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{
  CloseContext,
  FlagCloseable,
  FutureUnlessShutdown,
  HasCloseContext,
  UnlessShutdown,
}
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.logging.{
  ErrorLoggingContext,
  HasLoggerName,
  NamedLoggerFactory,
  NamedLogging,
  NamedLoggingContext,
}
import com.digitalasset.canton.protocol.{
  DynamicSynchronizerParametersWithValidity,
  SynchronizerLimits,
}
import com.digitalasset.canton.sequencing.client.SequencedEventValidationError.UpstreamSubscriptionError
import com.digitalasset.canton.sequencing.client.SequencedEventValidator.decompressEvent
import com.digitalasset.canton.sequencing.protocol.DecompressionPolicy.Cumulative
import com.digitalasset.canton.sequencing.protocol.{
  Batch,
  ClosedEnvelope,
  DecompressedSequencedEvent,
  DecompressionPolicy,
  SequencedEvent,
}
import com.digitalasset.canton.sequencing.{
  ConnectionSerializedEvent,
  MaybeCompressedSerializedEvent,
  OrdinarySerializedEvent,
  ProcessingSerializedEvent,
  SequencedSerializedEvent,
}
import com.digitalasset.canton.store.SequencedEventStore.{
  ConnectionSequencedEvent,
  IgnoredSequencedEvent,
  SequencedEventWithTraceContext,
}
import com.digitalasset.canton.time.NonNegativeFiniteDuration
import com.digitalasset.canton.topology.{PhysicalSynchronizerId, SequencerId}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.PekkoUtil.WithKillSwitch
import com.digitalasset.canton.util.PekkoUtil.syntax.*
import com.digitalasset.canton.util.{ErrorUtil, MaxBytesToDecompress}
import com.digitalasset.canton.version.ProtocolVersionValidation
import com.digitalasset.nonempty.NonEmpty
import pprint.Tree

import scala.concurrent.ExecutionContext

sealed trait SequencedEventValidationError[+E]
    extends Product
    with Serializable
    with PrettyPrintingFromCompanion
object SequencedEventValidationError {
  final case class UpstreamSubscriptionError[+E: Pretty](error: E)
      extends SequencedEventValidationError[E] {
    override def prettyCompanion: PrettyPrintingCompanion[UpstreamSubscriptionError[?]] =
      UpstreamSubscriptionError
    // A pretty-printing tree of the error. The evidence for
    // `E` is only available here, so the shared companion prints through this.
    private[client] def errorPrintTree: Tree = Pretty.PrettyOps(error).toTree
  }
  object UpstreamSubscriptionError extends PrettyPrintingCompanion[UpstreamSubscriptionError[?]] {
    override protected val pretty: Pretty[UpstreamSubscriptionError[?]] =
      prettyOfParam(_.errorPrintTree)
  }
  final case class BadSynchronizerId(
      expected: PhysicalSynchronizerId,
      received: PhysicalSynchronizerId,
  ) extends SequencedEventValidationError[Nothing] {
    override def prettyCompanion: PrettyPrintingCompanion[BadSynchronizerId] = BadSynchronizerId
  }
  object BadSynchronizerId extends PrettyPrintingCompanion[BadSynchronizerId] {
    override protected val pretty: Pretty[BadSynchronizerId] = prettyOfClass(
      param("expected", _.expected),
      param("received", _.received),
    )
  }
  final case class PreviousTimestampMismatch(
      receivedPreviousTimestamp: Option[CantonTimestamp],
      expectedPreviousTimestamp: Option[CantonTimestamp],
  ) extends SequencedEventValidationError[Nothing] {
    override def prettyCompanion: PrettyPrintingCompanion[PreviousTimestampMismatch] =
      PreviousTimestampMismatch
  }
  object PreviousTimestampMismatch extends PrettyPrintingCompanion[PreviousTimestampMismatch] {
    override protected val pretty: Pretty[PreviousTimestampMismatch] = prettyOfClass(
      param("received previous event timestamp", _.receivedPreviousTimestamp),
      param("expected previous event timestamp", _.expectedPreviousTimestamp),
    )
  }
  final case class NonIncreasingTimestamp(
      newTimestamp: CantonTimestamp,
      newPreviousTimestamp: Option[CantonTimestamp],
      oldTimestamp: CantonTimestamp,
      oldPreviousTimestamp: Option[CantonTimestamp],
  ) extends SequencedEventValidationError[Nothing] {
    override def prettyCompanion: PrettyPrintingCompanion[NonIncreasingTimestamp] =
      NonIncreasingTimestamp
  }
  object NonIncreasingTimestamp extends PrettyPrintingCompanion[NonIncreasingTimestamp] {
    override protected val pretty: Pretty[NonIncreasingTimestamp] = prettyOfClass(
      param("new timestamp", _.newTimestamp),
      param("new previous event timestamp", _.newPreviousTimestamp),
      param("old timestamp", _.oldTimestamp),
      param("old previous event timestamp", _.oldPreviousTimestamp),
    )
  }
  final case class ForkHappened(
      sequencingTimestamp: CantonTimestamp,
      suppliedEvent: DecompressedSequencedEvent[ClosedEnvelope],
      expectedEvent: Option[DecompressedSequencedEvent[ClosedEnvelope]],
  )(implicit
      val loggingContext: ErrorLoggingContext
  ) extends CantonError.Impl(
        cause =
          "The sequencer responded with a different message for the same sequencing timestamp, which means the sequencer forked."
      )(SequencerSubscriptionError.ForkHappened)
      with SequencedEventValidationError[Nothing] {
    override def prettyCompanion: PrettyPrintingCompanion[ForkHappened] = ForkHappened
  }
  object ForkHappened extends PrettyPrintingCompanion[ForkHappened] {
    override protected val pretty: Pretty[ForkHappened] = prettyOfClass(
      param("sequencing timestamp", _.sequencingTimestamp),
      param("supplied event", _.suppliedEvent),
      paramIfDefined("expected event", _.expectedEvent),
    )
  }
  final case class SignatureInvalid(
      sequencedTimestamp: CantonTimestamp,
      usedTimestamp: CantonTimestamp,
      error: SignatureCheckError,
  ) extends SequencedEventValidationError[Nothing] {
    override def prettyCompanion: PrettyPrintingCompanion[SignatureInvalid] = SignatureInvalid
  }
  object SignatureInvalid extends PrettyPrintingCompanion[SignatureInvalid] {
    override protected val pretty: Pretty[SignatureInvalid] = prettyOfClass(
      unnamedParam(_.error),
      param("sequenced timestamp", _.sequencedTimestamp),
      param("used timestamp", _.usedTimestamp),
    )
  }
  final case class InvalidTopologyTimestamp(
      sequencedTimestamp: CantonTimestamp,
      declaredTopologyTimestamp: CantonTimestamp,
      reason: SequencedEventValidator.TopologyTimestampVerificationError,
  ) extends SequencedEventValidationError[Nothing] {
    override def prettyCompanion: PrettyPrintingCompanion[InvalidTopologyTimestamp] =
      InvalidTopologyTimestamp
  }
  object InvalidTopologyTimestamp extends PrettyPrintingCompanion[InvalidTopologyTimestamp] {
    override protected val pretty: Pretty[InvalidTopologyTimestamp] = prettyOfClass(
      param("sequenced timestamp", _.sequencedTimestamp),
      param("declared topology timestamp", _.declaredTopologyTimestamp),
      param("reason", _.reason),
    )
  }
  final case class TimestampOfSigningKeyNotAllowed(
      sequencedTimestamp: CantonTimestamp,
      declaredSigningKeyTimestamp: CantonTimestamp,
  ) extends SequencedEventValidationError[Nothing] {
    override def prettyCompanion: PrettyPrintingCompanion[TimestampOfSigningKeyNotAllowed] =
      TimestampOfSigningKeyNotAllowed
  }
  object TimestampOfSigningKeyNotAllowed
      extends PrettyPrintingCompanion[TimestampOfSigningKeyNotAllowed] {
    override protected val pretty: Pretty[TimestampOfSigningKeyNotAllowed] = prettyOfClass(
      param("sequenced timestamp", _.sequencedTimestamp),
      param("declared signing key timestamp", _.declaredSigningKeyTimestamp),
    )
  }
  final case class DecompressionFailed(
      sequencedTimestamp: CantonTimestamp,
      reason: String,
  ) extends SequencedEventValidationError[Nothing] {
    override def prettyCompanion: PrettyPrintingCompanion[DecompressionFailed] = DecompressionFailed
  }
  object DecompressionFailed extends PrettyPrintingCompanion[DecompressionFailed] {
    override protected val pretty: Pretty[DecompressionFailed] = prettyOfClass(
      param("sequenced timestamp", _.sequencedTimestamp),
      param("reason", _.reason.unquoted),
    )
  }
}

/** Validate whether a received event is valid for processing. */
trait SequencedEventValidator extends AutoCloseable {

  /** Validates that the supplied event is suitable for processing from the prior event. If the
    * event is successfully validated it becomes the event that the event in a following call will
    * be validated against. We currently assume this is safe to do as if the event fails to be
    * handled by the application then the sequencer client will halt and will need recreating to
    * restart event processing.
    *
    * @return
    *   the validated event with its batch decompressed (decompression is deferred to here, where
    *   the topology snapshot used for validation provides the bound).
    */
  def validate(
      priorEvent: Option[ProcessingSerializedEvent],
      event: MaybeCompressedSerializedEvent,
      sequencerId: SequencerId,
  )(implicit
      traceContext: TraceContext
  ): EitherT[
    FutureUnlessShutdown,
    SequencedEventValidationError[Nothing],
    ConnectionSerializedEvent,
  ]

  /** Validates a sequenced event when we reconnect against the prior event supplied to
    * [[SequencedEventValidatorFactory.create]]
    *
    * @return
    *   the validated event with its batch decompressed (decompression is deferred to here, where
    *   the topology snapshot used for validation provides the bound).
    */
  def validateOnReconnect(
      priorEvent: Option[ProcessingSerializedEvent],
      reconnectEvent: MaybeCompressedSerializedEvent,
      sequencerId: SequencerId,
  )(implicit
      traceContext: TraceContext
  ): EitherT[
    FutureUnlessShutdown,
    SequencedEventValidationError[Nothing],
    ConnectionSerializedEvent,
  ]

  /** Add event validation to the given
    * [[com.digitalasset.canton.sequencing.client.SequencerSubscriptionPekko]]. Stuttering is
    * interpreted as reconnection and validated accordingly.
    *
    * The returned [[com.digitalasset.canton.sequencing.client.SequencerSubscriptionPekko]]
    * completes after the first event validation failure or the first subscription error. It does
    * not stutter any more.
    *
    * @param priorReconnectEvent
    *   The sequenced event at which the reconnection happens. If [[scala.Some$]], the first
    *   received event must be the same
    */
  def validatePekko[E: Pretty](
      subscription: SequencerSubscriptionPekko[E],
      priorReconnectEvent: Option[SequencedSerializedEvent],
      sequencerId: SequencerId,
  )(implicit
      traceContext: TraceContext
  ): SequencerSubscriptionPekko[SequencedEventValidationError[E]]
}

object SequencedEventValidator extends HasLoggerName {

  /** Supplies the [[com.digitalasset.canton.sequencing.protocol.DecompressionPolicy]] used to
    * decompress an event, e.g. derived from the current synchronizer parameters.
    */
  type DecompressionPolicyProvider = TraceContext => FutureUnlessShutdown[DecompressionPolicy]

  object DecompressionPolicyProvider {

    /** Always yields the given policy. */
    def fixed(policy: DecompressionPolicy): DecompressionPolicyProvider =
      _ => FutureUnlessShutdown.pure(policy)
  }

  /** Skips signature and ordering checks. Events that arrive compressed are still decompressed
    * within the limit from `decompressionPolicyProvider`.
    */
  private final class NoValidation(decompressionPolicyProvider: DecompressionPolicyProvider)(
      implicit ec: ExecutionContext
  ) extends SequencedEventValidator {
    @SuppressWarnings(Array("com.digitalasset.canton.NoProtocolVersionValidation"))
    override def validate(
        priorEvent: Option[ProcessingSerializedEvent],
        event: MaybeCompressedSerializedEvent,
        sequencerId: SequencerId,
    )(implicit
        traceContext: TraceContext
    ): EitherT[
      FutureUnlessShutdown,
      SequencedEventValidationError[Nothing],
      ConnectionSerializedEvent,
    ] =
      // Decompress within the limit; an event exceeding it fails with DecompressionFailed.
      EitherT
        .right[SequencedEventValidationError[Nothing]](decompressionPolicyProvider(traceContext))
        .subflatMap { decompressionPolicy =>
          decompressEvent(
            event,
            ProtocolVersionValidation.NoValidation,
            decompressionPolicy,
            SynchronizerLimits.default,
          )
        }

    override def validateOnReconnect(
        priorEvent: Option[ProcessingSerializedEvent],
        reconnectEvent: MaybeCompressedSerializedEvent,
        sequencerId: SequencerId,
    )(implicit
        traceContext: TraceContext
    ): EitherT[
      FutureUnlessShutdown,
      SequencedEventValidationError[Nothing],
      ConnectionSerializedEvent,
    ] =
      validate(priorEvent, reconnectEvent, sequencerId)

    // No size limit here: Pekko subscriptions deliver events that are already decoded. In
    // production only the sequencer uses them, to read its own store, and every envelope in that
    // store was checked against `maxRequestSize` before it was written.
    override def validatePekko[E: Pretty](
        subscription: SequencerSubscriptionPekko[E],
        priorReconnectEvent: Option[SequencedSerializedEvent],
        sequencerId: SequencerId,
    )(implicit
        traceContext: TraceContext
    ): SequencerSubscriptionPekko[SequencedEventValidationError[E]] =
      SequencerSubscriptionPekko(
        subscription.source.map(_.map(_.leftMap(UpstreamSubscriptionError(_)))),
        subscription.health,
      )

    override def close(): Unit = ()
  }

  /** Decompresses the batch of a (possibly still compressed) serialized event using the given
    * bound, yielding a fully decompressed [[ConnectionSerializedEvent]]. Decompression failure
    * (e.g. the batch exceeds `maxBytesToDecompress`) is reported as a validation error.
    */
  private[client] def decompressEvent(
      event: MaybeCompressedSerializedEvent,
      pvv: ProtocolVersionValidation,
      decompressionPolicy: DecompressionPolicy,
      synchronizerLimits: SynchronizerLimits,
  ): Either[SequencedEventValidationError[Nothing], ConnectionSerializedEvent] =
    event.signedEvent
      .traverse(SequencedEvent.decompress(_, pvv, decompressionPolicy, synchronizerLimits))
      .bimap(
        err => SequencedEventValidationError.DecompressionFailed(event.timestamp, err.toString),
        signedEvent => ConnectionSequencedEvent(signedEvent)(event.traceContext),
      )

  /** Do not validate sequenced events (signatures, ordering). Only use it in case of a programming
    * error and the need to unblock a deployment or if you blindly trust the sequencer.
    *
    * @param decompressionPolicyProvider
    *   limits the decompression of events that arrive compressed.
    * @param warn
    *   whether to log a warning when used
    */
  def noValidation(
      synchronizerId: PhysicalSynchronizerId,
      decompressionPolicyProvider: DecompressionPolicyProvider,
      warn: Boolean = true,
  )(implicit
      loggingContext: NamedLoggingContext,
      ec: ExecutionContext,
  ): SequencedEventValidator = {
    if (warn) {
      loggingContext.warn(
        s"You have opted to skip event validation for synchronizer $synchronizerId. You should not do this unless you know what you are doing."
      )
    }
    new NoValidation(decompressionPolicyProvider)
  }

  /** Validates the requested topology timestamp against the sequencing timestamp and the
    * [[com.digitalasset.canton.protocol.DynamicSynchronizerParameters.sequencerTopologyTimestampTolerance]]
    * of the synchronizer parameters valid at the requested topology timestamp.
    *
    * @param latestTopologyClientTimestamp
    *   The timestamp of an earlier event sent to the topology client such that no topology update
    *   has happened between this timestamp (exclusive) and the sequencing timestamp (exclusive).
    * @param warnIfApproximate
    *   Whether to emit a warning if an approximate topology snapshot is used
    * @return
    *   [[scala.Left$]] if the topology timestamp is after the sequencing timestamp or the
    *   sequencing timestamp is after the topology timestamp by more than the
    *   [[com.digitalasset.canton.protocol.DynamicSynchronizerParameters.sequencerTopologyTimestampTolerance]]
    *   valid at the topology timestamp. [[scala.Right$]] the topology snapshot that can be used for
    *   signing the event and verifying the signature on the event;
    */
  def validateTopologyTimestamp(
      syncCryptoApi: SyncCryptoClient[SyncCryptoApi],
      topologyTimestamp: CantonTimestamp,
      sequencingTimestamp: CantonTimestamp,
      latestTopologyClientTimestamp: Option[CantonTimestamp],
      warnIfApproximate: Boolean,
      getTolerance: DynamicSynchronizerParametersWithValidity => NonNegativeFiniteDuration,
  )(implicit
      loggingContext: NamedLoggingContext,
      executionContext: ExecutionContext,
      closeContext: CloseContext,
  ): EitherT[FutureUnlessShutdown, TopologyTimestampVerificationError, SyncCryptoApi] = {
    implicit val traceContext: TraceContext = loggingContext.traceContext

    def snapshotF: FutureUnlessShutdown[SyncCryptoApi] = SyncCryptoClient.getSnapshotForTimestamp(
      syncCryptoApi,
      // As we use topologyTimestamp here (as opposed to sequencingTimestamp),
      // a valid topologyTimestamp can be used until topologyTimestamp + tolerance.
      // So a change of tolerance does not negatively impact pending requests.
      topologyTimestamp,
      latestTopologyClientTimestamp,
      warnIfApproximate,
    )

    def validateWithSnapshot(
        snapshot: SyncCryptoApi
    ): FutureUnlessShutdown[Either[TopologyTimestampVerificationError, SyncCryptoApi]] =
      closeContext.context
        .synchronizeWithClosing("get-dynamic-parameters")(
          snapshot.ipsSnapshot.findDynamicSynchronizerParameters()(traceContext)
        )
        .map { dynamicSynchronizerParametersE =>
          for {
            dynamicSynchronizerParameters <- dynamicSynchronizerParametersE.leftMap(
              NoDynamicSynchronizerParameters.apply
            )
            tolerance = getTolerance(dynamicSynchronizerParameters)
            withinSigningTolerance = {
              import scala.Ordered.orderingToOrdered
              tolerance.unwrap >= sequencingTimestamp - topologyTimestamp
            }
            _ <- Either.cond(withinSigningTolerance, (), TopologyTimestampTooOld(tolerance))
          } yield snapshot
        }

    if (topologyTimestamp > sequencingTimestamp) {
      EitherT.leftT[FutureUnlessShutdown, SyncCryptoApi](TopologyTimestampAfterSequencingTime)
    } else if (topologyTimestamp === sequencingTimestamp) {
      // If the signing timestamp is the same as the sequencing timestamp,
      // we don't need to check the tolerance because it is always non-negative.
      EitherT.right[TopologyTimestampVerificationError](snapshotF)
    } else {
      EitherT(snapshotF.flatMap(validateWithSnapshot))
    }
  }

  sealed trait TopologyTimestampVerificationError
      extends Product
      with Serializable
      with PrettyPrintingFromCompanion
  case object TopologyTimestampAfterSequencingTime extends TopologyTimestampVerificationError {
    override def prettyCompanion: PrettyPrintingCompanion[TopologyTimestampAfterSequencingTime] =
      TopologyTimestampAfterSequencingTimePrettyPrintingCompanion
  }
  type TopologyTimestampAfterSequencingTime = TopologyTimestampAfterSequencingTime.type

  private object TopologyTimestampAfterSequencingTimePrettyPrintingCompanion
      extends PrettyPrintingCompanion[TopologyTimestampAfterSequencingTime] {
    override protected val pretty: Pretty[TopologyTimestampAfterSequencingTime] =
      prettyOfObject[TopologyTimestampAfterSequencingTime]
  }

  final case class TopologyTimestampTooOld(tolerance: NonNegativeFiniteDuration)
      extends TopologyTimestampVerificationError {
    override def prettyCompanion: PrettyPrintingCompanion[TopologyTimestampTooOld] =
      TopologyTimestampTooOld
  }

  object TopologyTimestampTooOld extends PrettyPrintingCompanion[TopologyTimestampTooOld] {
    override protected val pretty: Pretty[TopologyTimestampTooOld] = prettyOfClass(
      param("tolerance", _.tolerance)
    )
  }

  final case class NoDynamicSynchronizerParameters(error: String)
      extends TopologyTimestampVerificationError {
    override def prettyCompanion: PrettyPrintingCompanion[NoDynamicSynchronizerParameters] =
      NoDynamicSynchronizerParameters
  }

  object NoDynamicSynchronizerParameters
      extends PrettyPrintingCompanion[NoDynamicSynchronizerParameters] {
    override protected val pretty: Pretty[NoDynamicSynchronizerParameters] = prettyOfClass(
      param("error", _.error.unquoted)
    )
  }
}

trait SequencedEventValidatorFactory {

  /** Creates a new [[SequencedEventValidator]] to be used for a subscription with the given
    * parameters.
    */
  def create(loggerFactory: NamedLoggerFactory)(implicit
      traceContext: TraceContext
  ): SequencedEventValidator
}

object SequencedEventValidatorFactory {

  /** Factory for [[SequencedEventValidator.noValidation]]; see there for when to use it and for the
    * parameters.
    */
  def noValidation(
      synchronizerId: PhysicalSynchronizerId,
      decompressionPolicyProvider: SequencedEventValidator.DecompressionPolicyProvider,
      warn: Boolean = true,
  )(implicit ec: ExecutionContext): SequencedEventValidatorFactory =
    new SequencedEventValidatorFactory {
      override def create(loggerFactory: NamedLoggerFactory)(implicit
          traceContext: TraceContext
      ): SequencedEventValidator =
        SequencedEventValidator.noValidation(synchronizerId, decompressionPolicyProvider, warn)(
          NamedLoggingContext(loggerFactory, traceContext),
          ec,
        )
    }
}

/** Validate whether a received event is valid for processing. */
class SequencedEventValidatorImpl(
    psid: PhysicalSynchronizerId,
    syncCryptoApi: SyncCryptoClient[SyncCryptoApi],
    protected val loggerFactory: NamedLoggerFactory,
    override val timeouts: ProcessingTimeout,
)(implicit executionContext: ExecutionContext)
    extends SequencedEventValidator
    with FlagCloseable
    with HasCloseContext
    with NamedLogging {

  import SequencedEventValidationError.*
  import SequencedEventValidatorImpl.*

  /** Validates that the supplied event is suitable for processing from the prior event. Currently
    * the signature not being valid is not considered an error but its validity is returned to the
    * caller to allow them to choose what to do with the event. If the event is successfully
    * validated (regardless of the signature check) it becomes the event that the event in a
    * following call will be validated against. We currently assume this is safe to do as if the
    * event fails to be handled by the application then the sequencer client will halt and will need
    * recreating to restart event processing. This method must not be called concurrently as it will
    * corrupt the prior event state.
    */
  override def validate(
      priorEventO: Option[ProcessingSerializedEvent],
      event: MaybeCompressedSerializedEvent,
      sequencerId: SequencerId,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SequencedEventValidationError[
    Nothing
  ], ConnectionSerializedEvent] = {
    val expectedPreviousTimestamp = priorEventO.map(_.timestamp).orElse(None)
    val newTimestamp = event.timestamp

    def checkPreviousTimestamp: ValidationResult =
      Either.cond(
        event.previousTimestamp === expectedPreviousTimestamp,
        (),
        PreviousTimestampMismatch(
          event.previousTimestamp,
          expectedPreviousTimestamp,
        ),
      )

    def checkTimestampIncreases: ValidationResult =
      priorEventO.traverse_ { prior =>
        val oldTimestamp = prior.timestamp
        Either.cond(
          newTimestamp > oldTimestamp,
          (),
          NonIncreasingTimestamp(
            newTimestamp,
            event.previousTimestamp,
            oldTimestamp,
            prior.previousTimestamp,
          ),
        )
      }

    // TODO(M99): dishonest sequencer: Check that the node is listed as a recipient on all envelopes in the batch

    logger.debug(s"Validating event:\n$event\nagainst prior event from ${priorEventO
        .map(c => (c.timestamp, c.traceContext))}")

    for {
      _ <- EitherT.fromEither[FutureUnlessShutdown](
        checkSynchronizerId(event)
      )
      _ <- EitherT.fromEither[FutureUnlessShutdown](
        checkPreviousTimestamp
      )
      _ <- EitherT.fromEither[FutureUnlessShutdown](
        checkTimestampIncreases
      )
      _ = logger.debug(
        s"Successfully checked synchronizer id (${event.signedEvent.content.synchronizerId}), " +
          s"and increasing timestamp (old = ${priorEventO.map(_.timestamp)}, new = $newTimestamp)"
      )
      decompressed <- verifySignatureAndDecompress(priorEventO, event, sequencerId)
    } yield decompressed
  }

  override def validateOnReconnect(
      priorEvent0: Option[ProcessingSerializedEvent],
      reconnectEvent: MaybeCompressedSerializedEvent,
      sequencerId: SequencerId,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SequencedEventValidationError[
    Nothing
  ], ConnectionSerializedEvent] = {
    implicit val traceContext: TraceContext = reconnectEvent.traceContext
    val priorEvent = priorEvent0.getOrElse(
      ErrorUtil.internalError(
        new IllegalStateException(
          s"No prior event known even though the sequencer client resubscribes to $sequencerId at sequencing timestamp ${reconnectEvent.timestamp}"
        )
      )
    )

    // The fork check compares the decompressed `SequencedEvent` contents against the prior event.
    def checkFork(
        decompressed: ConnectionSerializedEvent
    ): Either[SequencedEventValidationError[Nothing], Unit] = {
      val newSequencedEvent = decompressed.signedEvent.content
      // We compare the contents of the `SequencedEvent` rather than their serialization
      // because the SequencerReader serializes the `SequencedEvent` afresh upon each resubscription
      // and the serialization may therefore differ from time to time. This is fine for auditability
      // because the sequencer also delivers a new signature on the new serialization.
      def checkSameContent(
          oldSequencedEvent: SequencedEvent[Batch[ClosedEnvelope]]
      ): Either[SequencedEventValidationError[Nothing], Unit] =
        Either.cond(
          oldSequencedEvent === newSequencedEvent,
          (),
          ForkHappened(oldSequencedEvent.timestamp, newSequencedEvent, Some(oldSequencedEvent)),
        )
      priorEvent match {
        case ConnectionSequencedEvent(signedEvent) => checkSameContent(signedEvent.content)
        case SequencedEventWithTraceContext(signedEvent) => checkSameContent(signedEvent.content)
        case ordinaryPrior: OrdinarySerializedEvent =>
          checkSameContent(ordinaryPrior.signedEvent.content)
        case ignored: IgnoredSequencedEvent[Batch[ClosedEnvelope]] =>
          // If the event should be ignored, we nevertheless check the timestamp
          Either.cond(
            ignored.timestamp === reconnectEvent.timestamp,
            (),
            ForkHappened(
              ignored.timestamp,
              newSequencedEvent,
              ignored.underlying.map(_.content),
            ),
          )
      }
    }

    for {
      _ <- EitherT.fromEither[FutureUnlessShutdown](
        checkSynchronizerId(reconnectEvent)
      )
      decompressed <- verifySignatureAndDecompress(Some(priorEvent), reconnectEvent, sequencerId)
      _ <- EitherT.fromEither[FutureUnlessShutdown](
        checkFork(decompressed)
      )
    } yield decompressed
    // do not update the priorEvent because if it was ignored, then it was ignored for a reason.
  }

  private def checkSynchronizerId(event: MaybeCompressedSerializedEvent): ValidationResult = {
    val receivedSynchronizerId = event.signedEvent.content.synchronizerId
    Either.cond(
      receivedSynchronizerId === psid,
      (),
      BadSynchronizerId(psid, receivedSynchronizerId),
    )
  }

  /** Resolves and validates the topology snapshot at the event's topology timestamp. Only used for
    * non-fresh subscriptions, where a prior event tells us the latest topology client timestamp.
    */
  private def resolveTopologySnapshot(
      priorEventO: Option[ProcessingSerializedEvent],
      event: MaybeCompressedSerializedEvent,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SequencedEventValidationError[Nothing], SyncCryptoApi] = {
    val signingTs = event.signedEvent.content.timestampOfSigningKey
    for {
      _ <- EitherT.fromEither[FutureUnlessShutdown](checkNoTimestampOfSigningKey(event))
      _ = logger.debug("Successfully checked that there's no timestamp of signing key")
      snapshot <- SequencedEventValidator
        .validateTopologyTimestamp(
          syncCryptoApi,
          signingTs,
          event.timestamp,
          lastTopologyClientTimestamp(priorEventO),
          warnIfApproximate = priorEventO.nonEmpty,
          _.sequencerTopologyTimestampTolerance,
        )
        .leftMap[SequencedEventValidationError[Nothing]](
          InvalidTopologyTimestamp(event.timestamp, signingTs, _)
        )
      _ = logger.debug(s"Successfully validated the event topology timestamp ${event.timestamp}")
    } yield snapshot
  }

  /** Verifies the event signature against the given topology snapshot. */
  protected def verifySignature(
      snapshot: SyncCryptoApi,
      event: MaybeCompressedSerializedEvent,
      sequencerId: SequencerId,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SequencedEventValidationError[Nothing], Unit] = {
    val signingTs = event.signedEvent.content.timestampOfSigningKey
    event.signedEvent
      .verifySignature(snapshot, sequencerId, HashPurpose.SequencedEventSignature)
      .leftMap[SequencedEventValidationError[Nothing]](
        SignatureInvalid(event.timestamp, signingTs, _)
      )
  }

  /** Derives the [[com.digitalasset.canton.sequencing.protocol.DecompressionPolicy]] to use when
    * decompressing the event's batch.
    */
  private def decompressionPolicy(
      snapshot: SyncCryptoApi
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[DecompressionPolicy] =
    // Guard with the validator's close context: an in-flight lookup is drained before close, and a
    // later one short-circuits to AbortedDueToShutdown instead of racing the closing storage layer.
    synchronizeWithClosing("decompression-bound")(
      snapshot.ipsSnapshot
        .findDynamicSynchronizerParametersOrDefault(psid.protocolVersion)
        .map(parameters => Cumulative(MaxBytesToDecompress(parameters.maxRequestSize.value)))
    )

  /** Verifies the event's signature against the resolved topology snapshot and decompresses its
    * batch within the [[com.digitalasset.canton.sequencing.protocol.DecompressionPolicy]] derived
    * from that snapshot. On a fresh subscription (no prior event yet) there is no topology snapshot
    * available, so signature verification is skipped and the batch is decompressed within the
    * [[com.digitalasset.canton.sequencing.protocol.DecompressionPolicy.HardcodedDefault]] policy.
    */
  private def verifySignatureAndDecompress(
      priorEventO: Option[ProcessingSerializedEvent],
      event: MaybeCompressedSerializedEvent,
      sequencerId: SequencerId,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SequencedEventValidationError[
    Nothing
  ], ConnectionSerializedEvent] =
    if (event.previousTimestamp.isEmpty) {
      // TODO(#4933) This is a fresh subscription. Either fetch the synchronizer keys via a future sequencer API and validate the signature
      //  or wait until the topology processor has processed the topology information in the first message and then validate the signature.
      // On a fresh subscription we get the topology state with the first transaction, so we skip
      // signature verification and decompress with the hardcoded bound.
      logger.info(
        s"Skipping signature verification of the first sequenced event due to a fresh subscription from $sequencerId"
      )
      // The first sequenced event addressed to a member must not specify a signing key timestamp because
      // the member will only be able to compute snapshots for the current topology state and later.
      EitherT
        .fromEither[FutureUnlessShutdown](checkNoTimestampOfSigningKey(event))
        .flatMap(_ =>
          EitherT.fromEither[FutureUnlessShutdown](
            decompressEvent(
              event,
              ProtocolVersionValidation.PV(psid.protocolVersion),
              DecompressionPolicy.HardcodedDefault,
              syncCryptoApi.pureCrypto.staticSynchronizerParameters.synchronizerLimits,
            )
          )
        )
    } else
      for {
        snapshot <- resolveTopologySnapshot(priorEventO, event)
        _ <- verifySignature(snapshot, event, sequencerId)
        _ = logger.debug("Successfully verified signature")
        maxBytesToDecompress <- EitherT.right[SequencedEventValidationError[Nothing]](
          decompressionPolicy(snapshot)
        )
        decompressed <- EitherT.fromEither[FutureUnlessShutdown](
          decompressEvent(
            event,
            ProtocolVersionValidation.PV(psid.protocolVersion),
            maxBytesToDecompress,
            snapshot.pureCrypto.staticSynchronizerParameters.synchronizerLimits,
          )
        )
      } yield decompressed

  /** The timestamp of signing key is always derived from the timestamps in the
    * [[com.digitalasset.canton.sequencing.protocol.SequencedEvent]], so it must never be set as
    * [[com.digitalasset.canton.sequencing.protocol.SignedContent.timestampOfSigningKey]]
    */
  private def checkNoTimestampOfSigningKey(
      event: MaybeCompressedSerializedEvent
  ): ValidationResult =
    event.signedEvent.timestampOfSigningKey
      .toLeft(())
      .leftMap(TimestampOfSigningKeyNotAllowed(event.timestamp, _))

  override def validatePekko[E: Pretty](
      subscription: SequencerSubscriptionPekko[E],
      priorReconnectEvent: Option[SequencedSerializedEvent],
      sequencerId: SequencerId,
  )(implicit
      traceContext: TraceContext
  ): SequencerSubscriptionPekko[SequencedEventValidationError[E]] = {
    def performValidation(
        rememberedAndCurrent: NonEmpty[Seq[WithKillSwitch[Either[E, ConnectionSerializedEvent]]]]
    ): FutureUnlessShutdown[WithKillSwitch[
      // None if the element should not be emitted
      Option[Either[SequencedEventValidationError[E], ConnectionSerializedEvent]]
    ]] =
      rememberedAndCurrent.last1.traverse {
        case Left(err) => FutureUnlessShutdown.pure(Some(Left(UpstreamSubscriptionError(err))))
        case Right(current) =>
          val validationEF =
            if (rememberedAndCurrent.sizeIs <= 1)
              validateOnReconnect(priorReconnectEvent, current, sequencerId).value.map(
                _.traverse((_: ConnectionSerializedEvent) => None)
              )
            else {
              val previousEvent = rememberedAndCurrent.head1.value.valueOr { previousErr =>
                implicit val traceContext: TraceContext = current.traceContext
                ErrorUtil.invalidState(
                  s"Subscription for sequencer $sequencerId delivered an event at sequencing timestamp ${current.timestamp} after having previously signalled the error $previousErr"
                )
              }
              // SequencerSubscriptions may stutter on reconnect, e.g., inside a resilient sequencer subscription
              val previousEventId = (previousEvent.previousTimestamp, previousEvent.timestamp)
              val currentEventId = (current.previousTimestamp, current.timestamp)
              val stutter = previousEventId === currentEventId
              if (stutter)
                validateOnReconnect(Some(previousEvent), current, sequencerId).value
                  .map(_.traverse((_: ConnectionSerializedEvent) => None))
              else
                validate(Some(previousEvent), current, sequencerId).value
                  .map(_.traverse(validated => Option(validated)))
            }
          validationEF
      }

    val validatedSource = subscription.source
      .remember(NonNegativeInt.one)
      .statefulMapAsyncUS(false) { (failedPreviously, event) =>
        // Do not start the validation of the next event if the previous one failed.
        // Otherwise, we may deadlock on the topology snapshot because the event with the failed validation
        // may never reach the topology processor.
        if (failedPreviously)
          FutureUnlessShutdown.pure(failedPreviously -> event.last1.map(_ => None))
        else
          performValidation(event).map { validation =>
            val failed = validation.value.exists(_.isLeft)
            failed -> validation
          }
      }
      // Filter out the stuttering
      .mapConcat {
        case UnlessShutdown.AbortedDueToShutdown =>
          // TODO(#13789) should we pull a kill switch here?
          None
        case UnlessShutdown.Outcome(result) => result.sequence
      }
      .takeUntilThenDrain(_.isLeft)
    SequencerSubscriptionPekko(validatedSource, subscription.health)
  }
}

object SequencedEventValidatorImpl {
  private[SequencedEventValidatorImpl] type ValidationResult =
    Either[SequencedEventValidationError[Nothing], Unit]

  /** The sequencer client assumes that the topology processor is ticked for every event proecessed,
    * even if the event is a
    * [[com.digitalasset.canton.store.SequencedEventStore.IgnoredSequencedEvent]]. This is why
    * [[com.digitalasset.canton.sequencing.handlers.DiscardIgnoredEvents]] must not be used in
    * application handlers on nodes that support ignoring events.
    */
  private[SequencedEventValidatorImpl] def lastTopologyClientTimestamp(
      priorEvent: Option[ProcessingSerializedEvent]
  ): Option[CantonTimestamp] =
    priorEvent.map(_.timestamp)
}
