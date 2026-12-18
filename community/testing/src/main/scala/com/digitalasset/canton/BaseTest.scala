// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton

import cats.Functor
import cats.data.{EitherT, OptionT}
import cats.syntax.functor.*
import cats.syntax.parallel.*
import com.daml.ledger.api.v2.interactive.interactive_submission_service.HashingSchemeVersion as ApiHashingSchemeVersion
import com.daml.metrics.OpenTelemetryOnDemandMetricsReader
import com.daml.metrics.api.MetricsContext
import com.daml.metrics.api.opentelemetry.OpenTelemetryMetricsFactory
import com.digitalasset.canton.concurrent.DirectExecutionContext.directExecutionContext
import com.digitalasset.canton.concurrent.{FutureSupervisor, Threading}
import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.config.{DefaultProcessingTimeouts, ProcessingTimeout}
import com.digitalasset.canton.crypto.provider.symbolic.SymbolicCryptoProvider
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{FutureUnlessShutdown, UnlessShutdown}
import com.digitalasset.canton.logging.{LogEntry, NamedLogging, SuppressingLogger, SuppressionRule}
import com.digitalasset.canton.protocol.{
  DynamicSynchronizerParameters,
  StaticSynchronizerParameters,
  SynchronizerLimits,
  TopologyLimitsView,
  TransactionProtocolLimits,
}
import com.digitalasset.canton.scalatest.{ScalaFuturesWithPatience, ScalatestEssentials}
import com.digitalasset.canton.sequencing.HandlerResult
import com.digitalasset.canton.sequencing.protocol.DecompressionPolicy
import com.digitalasset.canton.telemetry.ConfiguredOpenTelemetry
import com.digitalasset.canton.time.{NonNegativeFiniteDuration, WallClock}
import com.digitalasset.canton.topology.transaction.TopologyTransactionDeserializationContext
import com.digitalasset.canton.topology.{PartyKind, PhysicalSynchronizerId, SynchronizerId}
import com.digitalasset.canton.tracing.{NoReportingTracerProvider, TraceContext, W3CTraceContext}
import com.digitalasset.canton.util.FutureInstances.*
import com.digitalasset.canton.util.LoggerUtil.roundDurationForHumans
import com.digitalasset.canton.util.Thereafter.syntax.*
import com.digitalasset.canton.util.{CheckedT, MaxBytesToDecompress}
import com.digitalasset.canton.version.{
  HashingSchemeVersion,
  ProtocolVersion,
  ProtocolVersionValidation,
  ReleaseProtocolVersion,
}
import com.digitalasset.nonempty.NonEmpty
import com.typesafe.scalalogging.Logger
import io.opentelemetry.api.trace.Tracer
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.trace.SdkTracerProvider
import org.mockito.ArgumentMatchers
import org.scalacheck.Test
import org.scalactic.source.Position
import org.scalactic.{Prettifier, source}
import org.scalatest.*
import org.scalatest.concurrent.{Eventually, PatienceConfiguration}
import org.scalatest.enablers.Length
import org.scalatest.exceptions.TestFailedException
import org.scalatest.matchers.should.Matchers
import org.scalatest.matchers.should.Matchers.*
import org.scalatest.prop.TableDrivenPropertyChecks
import org.scalatest.time.{Millis, Seconds, Span}
import org.scalatest.wordspec.AnyWordSpecLike
import org.scalatestplus.scalacheck.CheckerAsserting
import org.slf4j.bridge.SLF4JBridgeHandler
import org.typelevel.discipline.Laws

import scala.annotation.{nowarn, tailrec}
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future}
import scala.language.implicitConversions
import scala.reflect.ClassTag
import scala.util.control.NonFatal
import scala.util.{Failure, Success, Try}

/** Tests' essentials disaggregated from scalatest's traits.
  */
trait TestEssentials extends ScalatestEssentials with NamedLogging {

  protected def defaultMaxBytesToDecompress: MaxBytesToDecompress =
    BaseTest.defaultMaxBytesToDecompress

  protected def defaultDecompressionPolicy: DecompressionPolicy =
    BaseTest.defaultDecompressionPolicy

  protected def timeouts: ProcessingTimeout = DefaultProcessingTimeouts.testing

  protected lazy val testedProtocolVersion: ProtocolVersion = BaseTest.testedProtocolVersion
  protected lazy val testedProtocolVersionValidation: ProtocolVersionValidation =
    BaseTest.testedProtocolVersionValidation
  protected lazy val testedTopologyTransactionContext: TopologyTransactionDeserializationContext =
    BaseTest.testedTopologyTransactionContext
  protected lazy val testedSynchronizerLimits: SynchronizerLimits =
    BaseTest.testedSynchronizerLimits
  protected lazy val testedTopologyLimits: TopologyLimitsView = BaseTest.testedTopologyLimits
  protected lazy val testedReleaseProtocolVersion: ReleaseProtocolVersion =
    BaseTest.testedReleaseProtocolVersion
  protected lazy val defaultStaticSynchronizerParameters: StaticSynchronizerParameters =
    BaseTest.defaultStaticSynchronizerParameters
  protected lazy val testedTransactionLimits: TransactionProtocolLimits =
    BaseTest.testedTransactionLimits

  protected implicit lazy val testedHashingSchemeVersion: HashingSchemeVersion =
    HashingSchemeVersion.getHashingSchemeVersionsForProtocolVersion(testedProtocolVersion).last1

  protected lazy val testedApiHashingSchemeVersion: ApiHashingSchemeVersion =
    testedHashingSchemeVersion.toLedgerApiProto

  protected implicit lazy val partiesKind: PartyKind =
    BaseTest.testedPartiesKind(testedHashingSchemeVersion)

  // default to providing an empty trace context to all tests
  protected implicit def traceContext: TraceContext = TraceContext.empty
  // default to providing no reporting tracer to all tests
  protected implicit lazy val tracer: Tracer = NoReportingTracerProvider.tracer

  protected lazy val nonEmptyTraceContext1: TraceContext =
    W3CTraceContext("00-9caf33ee8c95383e5563f3b99a2bf90f-fdd860fe948aa866-01").toTraceContext
  protected lazy val nonEmptyTraceContext2: TraceContext =
    W3CTraceContext("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01").toTraceContext

  // increase default patience from 5s to 60s to account for noisy CI neighbours
  implicit override val defaultPatience: PatienceConfig =
    PatienceConfig(timeout = Span(60, Seconds), interval = Span(25, Millis))

  // when mocking methods touching transactions it's very common to need to mock the traceContext as a an additional argument list
  def anyTraceContext: TraceContext = ArgumentMatchers.any[TraceContext]()

  override val loggerFactory: SuppressingLogger = SuppressingLogger(getClass)

  lazy val futureSupervisor: FutureSupervisor = FutureSupervisor.Noop

  lazy val wallClock = new WallClock(timeouts, loggerFactory)

  // Make sure that JUL logging is redirected to SLF4J
  if (!SLF4JBridgeHandler.isInstalled) {
    // we want everything going to slf4j so remove any default loggers
    SLF4JBridgeHandler.removeHandlersForRootLogger()
    SLF4JBridgeHandler.install()
  }

  implicit def enrichSuppressingLogger(
      loggerFactory: SuppressingLogger
  ): BaseTest.EnrichedSuppressingLogger =
    new BaseTest.EnrichedSuppressingLogger(loggerFactory)

  /** Instance of [[Length]] typeclass for [[NonEmpty]] which enables using `should have length` on
    * [[NonEmpty]] collections in scalatest.
    */
  implicit def nonEmptyLength[A](implicit underlying: Length[A]): Length[NonEmpty[A]] =
    (ne: NonEmpty[A]) => underlying.lengthOf(NonEmpty.subtype[A].coerce(ne))
}

trait TimestampHelpers { self: EitherValues =>
  implicit def protoTimestampToCantonTimestamp(
      proto: com.google.protobuf.timestamp.Timestamp
  ): CantonTimestamp =
    CantonTimestamp.fromProtoTimestamp(proto).value
}

trait FutureHelpers extends Assertions with ScalaFuturesWithPatience { self =>

  import scala.language.implicitConversions

  /** Allows for invoking `myEitherT.futureValue` when `myEitherT: EitherT[Future, _, _]`.
    */
  implicit def futureConceptOfEitherTFuture[A, B](eitherTFuture: EitherT[Future, A, B])(implicit
      ec: ExecutionContext
  ): FutureConcept[B] =
    eitherTFuture.valueOr(err => fail(s"Unexpected left value $err"))

  /** Allows for returning an `EitherT[Future, _, Assertion]` instead of `Future[Assertion]` in
    * asynchronous test suites.
    */
  implicit def futureAssertionOfEitherTAssertion[A](
      eitherTAssertion: EitherT[Future, A, Assertion]
  )(implicit ec: ExecutionContext, pos: source.Position): Future[Assertion] =
    eitherTAssertion.valueOr(left => fail(s"Unexpected left value $left"))

  /** Allows for returning an `OptionT[Future, Assertion]` instead of `Future[Assertion]` in
    * asynchronous test suites.
    */
  implicit def futureAssertionOfOptionTAssertion(
      optionTAssertion: OptionT[Future, Assertion]
  )(implicit ec: ExecutionContext, pos: source.Position): Future[Assertion] =
    optionTAssertion.getOrElse(fail(s"Unexpected None value"))

  /** Converts an EitherT into a Future, failing in case of a [[scala.Left$]]. */
  def valueOrFail[F[_], A, B](e: EitherT[F, A, B])(
      clue: String
  )(implicit position: Position, F: Functor[F]): F[B] =
    e.fold(x => fail(s"$clue: ${x.toString}"), Predef.identity)

  /** Converts a CheckedT into a Future, failing in case of aborts or non-aborts. */
  def valueOrFail[F[_], A, N, R](
      c: CheckedT[F, A, N, R]
  )(clue: String)(implicit position: Position, F: Functor[F]): F[R] =
    c.fold(
      (a, ns) => fail(s"$clue: ${a.toString}, ${ns.toString}"),
      (ns, x) => if (ns.isEmpty) x else fail(s"$clue: ${ns.toString}, ${x.toString}"),
    )

  /** Converts an OptionT into a Future, failing in case of a [[scala.None$]]. */
  def valueOrFail[A](e: OptionT[Future, A])(
      clue: String
  )(implicit ec: ExecutionContext, position: Position): Future[A] =
    e.fold(fail(clue))(Predef.identity)

  /** Converts an OptionT into a FutureUnlessShutdown, failing in case of a [[scala.None$]]. */
  def valueOrFailUS[A](e: OptionT[FutureUnlessShutdown, A])(
      clue: String
  )(implicit ec: ExecutionContext, position: Position): FutureUnlessShutdown[A] =
    e.fold(fail(clue))(Predef.identity)

  /** Converts an OptionT into a Future, failing in case of a [[scala.Some$]]. */
  def noneOrFail[A](e: OptionT[Future, A])(
      clue: String
  )(implicit ec: ExecutionContext, position: Position): Future[Assertion] =
    e.fold(succeed)(some => fail(s"$clue, value is $some"))

  /** Converts an OptionT into a FutureUnlessShutdown, failing in case of a [[scala.Some$]]. */
  def noneOrFailUS[A](e: OptionT[FutureUnlessShutdown, A])(
      clue: String
  )(implicit ec: ExecutionContext, position: Position): FutureUnlessShutdown[Assertion] =
    e.fold(succeed)(some => fail(s"$clue, value is $some"))

  /** Converts an Either into a B value, failing in case of a [[scala.Left$]]. */
  def valueOrFail[A, B](e: Either[A, B])(clue: String)(implicit position: Position): B =
    e.fold(x => fail(s"$clue: ${x.toString}"), Predef.identity)

  /** Converts an Option into a A value, failing in case of a [[scala.None$]]. */
  def valueOrFail[A](o: Option[A])(clue: String)(implicit position: Position): A =
    o.getOrElse(fail(s"$clue"))

  /** Converts an EitherT into a Future, failing in a case of a [[scala.Right$]] */
  def leftOrFail[F[_], A, B](e: EitherT[F, A, B])(
      clue: String
  )(implicit position: Position, F: Functor[F]): F[A] =
    valueOrFail(e.swap)(clue)

  /** Converts an EitherT into a Future, failing in a case of a [[scala.Right$]] or shutdown */
  def leftOrFailShutdown[A, B](e: EitherT[FutureUnlessShutdown, A, B])(
      clue: String
  )(implicit ec: ExecutionContext, position: Position): Future[A] =
    e.swap.valueOrFailShutdown(clue)

  /** Converts an Either into an A value, failing in a case of a [[scala.Right$]] */
  def leftOrFail[A, B](e: Either[A, B])(clue: String)(implicit position: Position): A =
    valueOrFail(e.swap)(clue)

  // Syntax extensions for valueOrFail
  implicit class OptionTestSyntax[A](option: Option[A]) {
    def valueOrFail(clue: String)(implicit pos: Position): A = self.valueOrFail(option)(clue)
  }

  implicit class EitherTestSyntax[E, A](either: Either[E, A]) {
    def valueOrFail(clue: String)(implicit pos: Position): A = self.valueOrFail(either)(clue)

    def leftOrFail(clue: String)(implicit pos: Position): E = self.leftOrFail(either)(clue)
  }

  implicit class EitherTTestSyntax[F[_], E, A](eitherT: EitherT[F, E, A]) {
    def valueOrFail(clue: String)(implicit pos: Position, F: Functor[F]): F[A] =
      self.valueOrFail(eitherT)(clue)

    def leftOrFail(clue: String)(implicit pos: Position, F: Functor[F]): F[E] =
      self.leftOrFail(eitherT)(clue)
  }

  implicit class EitherTFutureUnlessShutdownSyntax[E, A](
      eitherT: EitherT[FutureUnlessShutdown, E, A]
  ) {
    def valueOrFail(
        clue: String
    )(implicit ec: ExecutionContext, pos: Position): FutureUnlessShutdown[A] =
      self.valueOrFail(eitherT)(clue)

    def valueOrFailShutdown(clue: String)(implicit ec: ExecutionContext, pos: Position): Future[A] =
      self.valueOrFail(eitherT)(clue).onShutdown(fail(s"Shutdown during $clue"))

    def leftOrFailShutdown(clue: String)(implicit ec: ExecutionContext, pos: Position): Future[E] =
      self.leftOrFail(eitherT)(clue).onShutdown(fail(s"Shutdown during $clue"))

    def failOnShutdown(implicit ec: ExecutionContext, pos: Position): EitherT[Future, E, A] =
      eitherT.onShutdown(fail("Unexpected shutdown"))

    def futureValueUS(implicit pos: Position): Either[E, A] =
      eitherT.value.futureValueUS

    def futureValueUS(timeout: PatienceConfiguration.Timeout)(implicit
        pos: Position
    ): Either[E, A] =
      eitherT.value.futureValueUS(timeout)(pos)

    def succeedOnFutureCompleteOrShutdown(implicit pos: Position): Unit =
      eitherT.value.succeedOnFutureCompleteOrShutdown(pos)
  }

  implicit class CheckedTFutureUnlessShutdownSyntax[A, N, R](
      checkedT: CheckedT[FutureUnlessShutdown, A, N, R]
  ) {
    def failOnShutdown(implicit ec: ExecutionContext, pos: Position): CheckedT[Future, A, N, R] =
      CheckedT(checkedT.value.onShutdown(fail("Unexpected shutdown")))
  }

  implicit class EitherTUnlessShutdownSyntax[E, A](
      eitherT: EitherT[UnlessShutdown, E, A]
  ) {
    def valueOrFailShutdown(clue: String)(implicit pos: Position): A =
      self.valueOrFail(eitherT)(clue).onShutdown(fail(s"Shutdown during $clue"))

    def leftOrFailShutdown(clue: String)(implicit pos: Position): E =
      self.leftOrFail(eitherT)(clue).onShutdown(fail(s"Shutdown during $clue"))
  }

  implicit class FutureUnlessShutdownSyntax[A](fut: FutureUnlessShutdown[A]) {
    def failOnShutdown(clue: String)(implicit ec: ExecutionContext, pos: Position): Future[A] =
      fut.onShutdown(fail(s"Shutdown during $clue"))
    def failOnShutdown(implicit ec: ExecutionContext, pos: Position): Future[A] =
      fut.onShutdown(fail("Unexpected shutdown"))
    def futureValueUS(implicit pos: Position): A =
      futureValueUS(PatienceConfiguration.Timeout(defaultPatience.timeout))(pos)
    def futureValueUS(timeout: PatienceConfiguration.Timeout)(implicit pos: Position): A =
      fut.unwrap.futureValue(timeout).onShutdown(fail("Unexpected shutdown"))
    def succeedOnFutureCompleteOrShutdown(implicit pos: Position): Unit =
      succeedOnFutureCompleteOrShutdown(PatienceConfiguration.Timeout(defaultPatience.timeout))(
        pos
      )
    def succeedOnFutureCompleteOrShutdown(timeout: PatienceConfiguration.Timeout)(implicit
        pos: Position
    ): Unit =
      fut.unwrap.futureValue(timeout).map(_ => ()).onShutdown(())
  }

  implicit class UnlessShutdownSyntax[A](us: UnlessShutdown[A]) {
    def failOnShutdown(clue: String)(implicit pos: Position): A =
      us.onShutdown(fail(s"Shutdown during $clue"))
    def failOnShutdown(implicit pos: Position): A =
      us.onShutdown(fail(s"Unexpected shutdown"))
  }

  implicit class UnthrottledHandlerResultSyntax(handlerResult: HandlerResult) {
    @nowarn("msg=side-effecting nullary methods are discouraged")
    def handlerResultValue: Unit =
      handlerResult.futureValueUS.unwrap.futureValueUS.future.futureValueUS
  }
}

/** Base traits for tests. Makes syntactic sugar and logging available.
  */
trait BaseTest
    extends TestEssentials
    with Matchers
    with Inspectors
    with LoneElement
    with TableDrivenPropertyChecks
    with Inside
    with EitherValues
    with OptionValues
    with TryValues
    with AppendedClues
    with TimestampHelpers
    with FutureHelpers { self =>

  implicit val prettifier: Prettifier = org.scalactic.PrettyPrettifier.prettifier

  /** A metrics factory constructed from an OpenTelemetryOnDemandMetricsReader which allows to make
    * assertion on the content of the metrics registry.
    */
  def testableMetricsFactory(
      testName: String,
      onDemandMetricsReader: OpenTelemetryOnDemandMetricsReader,
      histograms: Set[String],
  ): OpenTelemetryMetricsFactory = {
    val sdkBuilder = OpenTelemetrySdk.builder()
    val meterProvider = SdkMeterProvider.builder()
    meterProvider.registerMetricReader(onDemandMetricsReader)
    sdkBuilder.setMeterProvider(meterProvider.build())
    val openTelemetry = ConfiguredOpenTelemetry(
      sdkBuilder.build(),
      SdkTracerProvider.builder(),
      onDemandMetricsReader,
    )
    new OpenTelemetryMetricsFactory(
      openTelemetry.openTelemetry.meterBuilder(testName).build(),
      histograms,
      None,
      MetricsContext.Empty,
    )
  }

  private final val retryTimes = 3

  def retryET[A, T](
      times: Int = retryTimes
  )(
      block: => EitherT[FutureUnlessShutdown, A, T]
  )(implicit ec: ExecutionContext): EitherT[FutureUnlessShutdown, A, T] =
    block.recoverWith {
      case NonFatal(_) if times > 0 =>
        retryET(times - 1)(block)
    }

  def clue[T](message: String)(expr: => T): T = {
    logger.debug(s"Running clue: $message")
    Try(expr) match {
      case Success(value) =>
        logger.debug(s"Finished clue: $message")
        value
      case Failure(ex) =>
        logger.error(s"Failed clue: $message", ex)
        throw ex
    }
  }
  def clueF[T](message: String)(expr: => Future[T])(implicit ec: ExecutionContext): Future[T] = {
    logger.debug(s"Running clue: $message")
    Try(expr) match {
      case Success(value) =>
        value.thereafter {
          case Success(_) =>
            logger.debug(s"Finished clue: $message")
          case Failure(ex) =>
            logger.error(s"Failed clue: $message", ex)
        }
        value
      case Failure(ex) =>
        throw ex
    }
  }
  def clueFUS[T](
      message: String
  )(expr: => FutureUnlessShutdown[T])(implicit ec: ExecutionContext): FutureUnlessShutdown[T] = {
    logger.debug(s"Running clue: $message")
    Try(expr) match {
      case Success(value) =>
        value.thereafter {
          case Success(_) =>
            logger.debug(s"Finished clue: $message")
          case Failure(ex) =>
            logger.error(s"Failed clue: $message", ex)
        }
        value
      case Failure(ex) =>
        throw ex
    }
  }

  private val scalaTestEventually = new Eventually {}
  def eventuallyAsync[T](
      timeUntilSuccess: FiniteDuration = if (BaseTest.isRunningInCI) 60.seconds else 20.seconds,
      maxPollInterval: FiniteDuration = 5.seconds,
  )(testCode: => T)(implicit ec: ExecutionContext): FutureUnlessShutdown[T] =
    FutureUnlessShutdown.outcomeF(
      scalaTestEventually.eventually(
        PatienceConfiguration.Timeout(timeUntilSuccess),
        PatienceConfiguration.Interval(maxPollInterval),
      )(Future(testCode))
    )

  def eventually[T](
      timeUntilSuccess: FiniteDuration = if (BaseTest.isRunningInCI) 60.seconds else 20.seconds,
      maxPollInterval: FiniteDuration = 5.seconds,
      retryOnTestFailuresOnly: Boolean = true,
      logElapsed: Option[String] = None,
  )(testCode: => T): T =
    BaseTest.eventually(
      timeUntilSuccess,
      maxPollInterval,
      retryOnTestFailuresOnly,
      logElapsed.map(noTracingLogger -> _),
    )(testCode)

  /** Keeps evaluating `testCode` until it fails or a timeout occurs.
    * @return
    *   the result the last evaluation of `testCode`
    * @throws java.lang.Throwable
    *   if `testCode` terminates with a throwable
    * @throws java.lang.IllegalArgumentException
    *   if `timeout` or `pollIntervalMs` is negative
    */
  @SuppressWarnings(Array("org.wartremover.warts.While"))
  def always[T](durationOfSuccess: FiniteDuration = 2.seconds, pollIntervalMs: Long = 10)(
      testCode: => T
  ): T = BaseTest.always(durationOfSuccess, pollIntervalMs)(testCode)

  def eventuallyForever[T](
      timeUntilSuccess: FiniteDuration = if (BaseTest.isRunningInCI) 60.seconds else 20.seconds,
      durationOfSuccess: FiniteDuration = 2.seconds,
      pollIntervalMs: Long = 10,
  )(testCode: => T): T =
    BaseTest.eventuallyForever(timeUntilSuccess, durationOfSuccess, pollIntervalMs)(testCode)

  @SuppressWarnings(Array("org.wartremover.warts.TryPartial"))
  def withClueF[A](clue: String)(sut: => Future[A])(implicit ec: ExecutionContext): Future[A] =
    withClue(clue)(sut.transform(outcome => Try(withClue(clue)(outcome.get))))

  def forEveryParallel[A](inputs: Seq[A])(
      body: A => Assertion
  )(implicit executionContext: ExecutionContext): Assertion = forEvery(inputs.parTraverse { input =>
    Future(Try(body(input)))
  }.futureValue)(_.success.value)

  lazy val CantonExamplesPath: String = BaseTest.CantonExamplesPath
  lazy val CantonTestsPath: String = BaseTest.CantonTestsPath
  lazy val CantonTestsLF23Path: String = BaseTest.CantonTestsLF23Path
  lazy val PerformanceTestPath: String = BaseTest.PerformanceTestPath
  // TODO(#25385): Consider deduplicating the upgrade test DARs below
  lazy val FooV1Path: String = BaseTest.FooV1Path
  lazy val FooV2Path: String = BaseTest.FooV2Path
  lazy val FooV3Path: String = BaseTest.FooV3Path
  lazy val UpgradeTestsPath: String = BaseTest.UpgradeTestsPath
  lazy val UpgradeTestsCompatPath: String = BaseTest.UpgradeTestsCompatPath
  lazy val UpgradeTestsIncompatPath: String = BaseTest.UpgradeTestsIncompatPath
  lazy val VettingDepPath: String = BaseTest.VettingDepPath
  lazy val VettingDepCompatPath: String = BaseTest.VettingDepCompatPath
  lazy val VettingDepIncompatPath: String = BaseTest.VettingDepIncompatPath
  lazy val VettingDepSubstitutionPath: String = BaseTest.VettingDepSubstitutionPath
  lazy val VettingMainPath: String = BaseTest.VettingMainPath
  lazy val VettingMainCompatPath: String = BaseTest.VettingMainCompatPath
  lazy val VettingMainIncompatPath: String = BaseTest.VettingMainIncompatPath
  lazy val VettingMainSubstitutionPath: String = BaseTest.VettingMainSubstitutionPath
  lazy val SubViewsIfaceV1Path: String = BaseTest.SubViewsIfaceV1Path
  lazy val SubViewsAssetV1Path: String = BaseTest.SubViewsAssetV1Path
  lazy val SubViewsAssetV2Path: String = BaseTest.SubViewsAssetV2Path
  lazy val SubViewsMainV1Path: String = BaseTest.SubViewsMainV1Path
  lazy val TransactionLimitsPath: String = BaseTest.TransactionLimitsPath

  implicit class RichSynchronizerId(val id: SynchronizerId) {
    def toPhysical: PhysicalSynchronizerId =
      PhysicalSynchronizerId(id, NonNegativeInt.zero, testedProtocolVersion)
  }

  implicit def toSynchronizerId(id: PhysicalSynchronizerId): SynchronizerId = id.logical
  implicit def toSynchronizerIdF[F[X]: Functor](id: F[PhysicalSynchronizerId]): F[SynchronizerId] =
    id.map(_.logical)
}

object BaseTest extends EitherValues {

  val isRunningInCI: Boolean = sys.env.contains("CI")

  implicit class RichSynchronizerIdO(val id: SynchronizerId) {
    def toPhysical: PhysicalSynchronizerId =
      PhysicalSynchronizerId(id, NonNegativeInt.zero, testedProtocolVersion)
  }

  /** Keeps evaluating `testCode` until it fails or a timeout occurs.
    * @return
    *   the result the last evaluation of `testCode`
    * @throws java.lang.Throwable
    *   if `testCode` terminates with a throwable
    * @throws java.lang.IllegalArgumentException
    *   if `timeout` or `pollIntervalMs` is negative
    */
  @SuppressWarnings(Array("org.wartremover.warts.While"))
  def always[T](durationOfSuccess: FiniteDuration = 2.seconds, pollIntervalMs: Long = 10)(
      testCode: => T
  ): T = {
    require(
      durationOfSuccess >= Duration.Zero,
      s"The timeout must not be negative, but is $durationOfSuccess",
    )
    require(pollIntervalMs >= 0)
    val deadline = durationOfSuccess.fromNow
    while (deadline.hasTimeLeft()) {
      testCode
      Threading.sleep(pollIntervalMs)
    }
    testCode
  }

  def eventuallyForever[T](
      timeUntilSuccess: FiniteDuration = 2.seconds,
      durationOfSuccess: FiniteDuration = 2.seconds,
      pollIntervalMs: Long = 10,
  )(testCode: => T): T = {
    eventually(timeUntilSuccess)(testCode)
    always(durationOfSuccess, pollIntervalMs)(testCode)
  }

  /** Keeps evaluating `testCode` until it succeeds or a timeout occurs.
    * @throws org.scalatest.exceptions.TestFailedException
    *   if `testCode` keeps throwing such an exception even after `timeout`
    * @throws java.lang.Throwable
    *   if `testCode` throws any other throwable
    * @throws java.lang.IllegalArgumentException
    *   if `timeUntilSuccess` is negative
    */
  @SuppressWarnings(Array("org.wartremover.warts.TryPartial"))
  def eventually[T](
      timeUntilSuccess: FiniteDuration = if (isRunningInCI) 60.seconds else 20.seconds,
      maxPollInterval: FiniteDuration = 5.seconds,
      retryOnTestFailuresOnly: Boolean = true,
      logElapsed: Option[(Logger, String)] = None,
  )(testCode: => T): T = {
    require(
      timeUntilSuccess >= Duration.Zero,
      s"The timeout must not be negative, but is $timeUntilSuccess",
    )

    val start = System.nanoTime()
    val deadline = start + timeUntilSuccess.toNanos
    def deadlineTimeLeft: FiniteDuration =
      Duration.fromNanos(deadline - System.nanoTime())
    def hasTimeLeft: Boolean =
      deadline - System.nanoTime() >= 0
    def timeElapsed: String =
      roundDurationForHumans(Duration.fromNanos(System.nanoTime() - start))

    def sleep(sleepMs: Long): Long = {
      val timeLeft = deadlineTimeLeft.toMillis max 0
      Threading.sleep(sleepMs min timeLeft)
      (sleepMs * 2) min maxPollInterval.toMillis
    }

    @tailrec def go(sleepMs: Long): T = {
      val result = Try(testCode)
      result match {
        case Success(value) =>
          logElapsed.foreach { case (theLogger, msg) =>
            theLogger.debug(s"$msg succeeded after $timeElapsed")
          }
          value
        case Failure(ex) =>
          val retry = !retryOnTestFailuresOnly || ex.isInstanceOf[TestFailedException]
          if (retry && hasTimeLeft) {
            logElapsed.foreach { case (theLogger, msg) =>
              theLogger.debug(s"$msg failed, there will be a retry in $sleepMs ms")
            }

            val nextSleepMs = sleep(sleepMs)
            go(nextSleepMs)
          } else {
            logElapsed.foreach { case (theLogger, msg) =>
              theLogger.debug(s"$msg failed after $timeElapsed")
            }
            throw ex
          }
      }
    }

    go(sleepMs = 1L)
  }

  // Uses SymbolicCrypto for the configured crypto schemes
  lazy val defaultStaticSynchronizerParameters: StaticSynchronizerParameters =
    defaultStaticSynchronizerParametersWith()

  lazy val testedSynchronizerLimits: SynchronizerLimits =
    defaultStaticSynchronizerParameters.synchronizerLimits

  lazy val testedTransactionLimits: TransactionProtocolLimits =
    testedSynchronizerLimits.transactionProtocolLimits

  def defaultStaticSynchronizerParametersWith(
      topologyChangeDelay: NonNegativeFiniteDuration =
        StaticSynchronizerParameters.defaultTopologyChangeDelay,
      enableTransparencyChecks: Boolean = false,
      protocolVersion: ProtocolVersion = testedProtocolVersion,
      synchronizerLimits: SynchronizerLimits = SynchronizerLimits.default,
  ): StaticSynchronizerParameters =
    StaticSynchronizerParameters
      .create(
        requiredSigningSpecs = SymbolicCryptoProvider.supportedSigningSpecs,
        requiredEncryptionSpecs = SymbolicCryptoProvider.supportedEncryptionSpecs,
        requiredSymmetricKeySchemes = SymbolicCryptoProvider.supportedSymmetricKeySchemes,
        requiredHashAlgorithms = SymbolicCryptoProvider.supportedHashAlgorithms,
        requiredCryptoKeyFormats = SymbolicCryptoProvider.supportedCryptoKeyFormats,
        requiredSignatureFormats = SymbolicCryptoProvider.supportedSignatureFormats,
        topologyChangeDelay = topologyChangeDelay,
        enableTransparencyChecks = enableTransparencyChecks,
        protocolVersion = protocolVersion,
        serial = NonNegativeInt.zero,
        // Used to set protocol limits during testing
        synchronizerLimits = synchronizerLimits,
      )
      .value

  lazy val defaultMaxBytesToDecompress: MaxBytesToDecompress = MaxBytesToDecompress(
    DynamicSynchronizerParameters.defaultMaxRequestSize.value
  )

  lazy val defaultDecompressionPolicy: DecompressionPolicy =
    DecompressionPolicy.PerEnvelope(defaultMaxBytesToDecompress)

  sealed trait UnsupportedExternalPartyTest
  object UnsupportedExternalPartyTest {
    // TODO(i27461): Support multi party submissions for external parties
    case object MultiPartySubmission extends UnsupportedExternalPartyTest
    // TODO(i29530): Support multi root node submissions for external parties
    case object MultiRootNodeSubmission extends UnsupportedExternalPartyTest
    // TODO(i30278): Either support command tracking for external parties or drop it entirely
    case object CommandTracking extends UnsupportedExternalPartyTest
    // TODO(i30256): Synchronizer routing for external parties
    case object MultiSynchronizerParties extends UnsupportedExternalPartyTest
    // TODO(i32963): Support malicious nodes for external parties
    case object UsesMaliciousNode extends UnsupportedExternalPartyTest

  }

  lazy val testedProtocolVersion: ProtocolVersion = ProtocolVersion.forSynchronizer

  /** True when the test run is configured for external parties. */
  val cantonTestExternalParties: Boolean =
    sys.env.get("CANTON_TEST_EXTERNAL_PARTIES").contains("true")

  def testedPartiesKind(hashingSchemeVersion: HashingSchemeVersion): PartyKind =
    if (cantonTestExternalParties) PartyKind.External(hashingSchemeVersion)
    else PartyKind.Local

  lazy val testedProtocolVersionValidation: ProtocolVersionValidation =
    ProtocolVersionValidation(testedProtocolVersion)

  lazy val testedTopologyTransactionContext: TopologyTransactionDeserializationContext =
    TopologyTransactionDeserializationContext(testedTopologyLimits)

  lazy val testedTopologyLimits: TopologyLimitsView = testedSynchronizerLimits.topologyLimitsView

  lazy val testedReleaseProtocolVersion: ReleaseProtocolVersion = ReleaseProtocolVersion(
    testedProtocolVersion
  )

  lazy val CantonExamplesPath: String = getResourcePath("CantonExamples.dar")
  lazy val CantonTestsPath: String = getResourcePath("CantonTests-1.0.0.dar")
  lazy val CantonTestsLF23Path: String = getResourcePath("CantonTestsLF23-1.0.0.dar")
  lazy val CantonLfDev: String = getResourcePath("CantonLfDev-1.0.0.dar")
  lazy val CantonLfV21: String = getResourcePath("CantonLfV21-1.0.0.dar")
  lazy val ExternalCallTestPath: String = getResourcePath("ExternalCallTest-1.0.0.dar")
  lazy val PerformanceTestPath: String = getResourcePath("PerformanceTest.dar")
  // TODO(#25385): Deduplicate these upgrading test DARs
  lazy val FooV1Path: String = getResourcePath("foo-0.0.1.dar")
  lazy val FooV2Path: String = getResourcePath("foo-0.0.2.dar")
  lazy val FooV3Path: String = getResourcePath("foo-0.0.3.dar")
  lazy val UpgradeTestsPath: String = getResourcePath("UpgradeTests-1.0.0.dar")
  lazy val UpgradeTestsCompatPath: String = getResourcePath("UpgradeTests-4.0.0.dar")
  lazy val UpgradeTestsIncompatPath: String = getResourcePath("UpgradeTests-5.0.0.dar")
  lazy val VettingDepPath: String = getResourcePath("VettingDep-1.0.0.dar")
  lazy val VettingDepCompatPath: String = getResourcePath("VettingDep-2.0.0.dar")
  lazy val VettingDepIncompatPath: String = getResourcePath("VettingDep-3.0.0.dar")
  lazy val VettingDepSubstitutionPath: String = getResourcePath("VettingDepSubstitution-1.0.0.dar")
  lazy val VettingMainPath: String = getResourcePath("VettingMain-1.0.0.dar")
  lazy val VettingMainCompatPath: String = getResourcePath("VettingMain-2.0.0.dar")
  lazy val VettingMainIncompatPath: String = getResourcePath("VettingMain-3.0.0.dar")
  lazy val VettingMainSubstitutionPath: String = getResourcePath("VettingMain-4.0.0.dar")
  lazy val SubViewsIfaceV1Path: String = getResourcePath("sub-views-iface-1.0.0.dar")
  lazy val SubViewsAssetV1Path: String = getResourcePath("sub-views-asset-1.0.0.dar")
  lazy val SubViewsAssetV2Path: String = getResourcePath("sub-views-asset-2.0.0.dar")
  lazy val SubViewsMainV1Path: String = getResourcePath("sub-views-main-1.0.0.dar")
  lazy val UniversalPath: String = getResourcePath("universal.dar")
  lazy val TransactionLimitsPath: String = getResourcePath("TransactionLimitTests-1.0.0.dar")

  def getResourcePath(name: String): String =
    Option(getClass.getClassLoader.getResource(name))
      .map(_.getPath)
      .getOrElse(throw new IllegalArgumentException(s"Cannot find resource $name"))

  implicit final class EnrichedSuppressingLogger(private val loggerFactory: SuppressingLogger)
      extends AnyVal {
    def assertInternalErrorAsync[T <: Throwable](
        within: => Future[?],
        assertion: T => Assertion,
    )(implicit c: ClassTag[T], pos: source.Position): Future[Assertion] =
      loggerFactory.assertLogs(
        within.transform {
          case Success(_) =>
            fail(s"An exception of type $c was expected, but no exception was thrown.")
          case Failure(c(t)) => Success(assertion(t))
          case Failure(t) => fail(s"Exception has wrong type. Expected type: $c.", t)
        }(directExecutionContext),
        loggerFactory.checkLogsInternalError(assertion),
      )

    def assertInternalErrorAsyncUS[T <: Throwable](
        within: => FutureUnlessShutdown[?],
        assertion: T => Assertion,
    )(implicit
        c: ClassTag[T],
        ec: ExecutionContext,
        pos: source.Position,
    ): FutureUnlessShutdown[Unit] =
      for {
        _ <- loggerFactory.assertLogs(
          within.transform {
            case Success(x) =>
              fail(s"An exception of type $c was expected, but instead a value was returned: $x")
            case Failure(c(t)) => Success(UnlessShutdown.Outcome(assertion(t)))
            case Failure(t) => fail(s"Exception has wrong type. Expected type: $c.", t)
          }(directExecutionContext),
          loggerFactory.checkLogsInternalError(assertion),
        )
      } yield ()

    /** Asserts that the sequence of logged warnings/errors will eventually meet a given assertion.
      * Use this if the expected sequence of logged warnings/errors is non-deterministic and the
      * log-message assertion might not immediately succeed when it is called (e.g. because the
      * messages might be logged with a delay). The SuppressingLogger only starts suppressing and
      * capturing logs when this method is called, If some logs that we want to capture might fire
      * before the start or after the end of the suppression. Please use method
      * `assertEventuallyLogsSeq` instead to provide those action in `within` parameter. On success,
      * the method will delete all logged messages. So this method is not idempotent.
      *
      * On failure of the log-message assertion, it will be retried until it eventually succeeds or
      * a timeout occurs. On timeout without success, the method will not delete any logged message
      */
    def assertEventuallyLogsSeq_(
        rule: SuppressionRule
    )(
        assertion: Seq[LogEntry] => Assertion,
        timeUntilSuccess: FiniteDuration = 20.seconds,
        maxPollInterval: FiniteDuration = 5.seconds,
    ): Unit = assertEventuallyLogsSeq(rule)((), assertion, timeUntilSuccess, maxPollInterval)

    /** Asserts that the sequence of logged warnings/errors will eventually meet a given assertion.
      * Use this if the expected sequence of logged warnings/errors is non-deterministic and the
      * log-message assertion might not immediately succeed when it is called (e.g. because the
      * messages might be logged with a delay).
      *
      * On success, the method will delete all logged messages. So this method is not idempotent.
      *
      * On failure of the log-message assertion, it will be retried until it eventually succeeds or
      * a timeout occurs. On timeout without success, the method will not delete any logged message
      *
      * This method will automatically use asynchronous suppression if `A` is `Future[_]`.
      *
      * @throws java.lang.IllegalArgumentException
      *   if `A` is `EitherT` or `OptionT`, because the method cannot detect whether asynchronous
      *   suppression is needed in this case. Use `EitherT.value` or `OptionT`.value to work around
      *   this.
      */
    def assertEventuallyLogsSeq[A](
        rule: SuppressionRule
    )(
        within: => A,
        assertion: Seq[LogEntry] => Assertion,
        timeUntilSuccess: FiniteDuration = 20.seconds,
        maxPollInterval: FiniteDuration = 5.seconds,
    ): A =
      loggerFactory.suppress(rule) {
        loggerFactory.runWithCleanup(
          within,
          (_: A) =>
            BaseTest.eventually(timeUntilSuccess, maxPollInterval)(
              loggerFactory.checkLogsAssertion(assertion)
            ),
          () => (),
        )
      }
  }

}

trait BaseTestWordSpec extends BaseTest with AnyWordSpecLike with ProtocolVersionSuiteChecks {
  def checkAllLaws(name: String, ruleSet: Laws#RuleSet)(implicit position: Position): Unit =
    for ((id, prop) <- ruleSet.all.properties) {
      (name + "." + id) in {
        CheckerAsserting.assertingNatureOfAssertion.check(
          prop,
          Test.Parameters.default,
          Prettifier.default,
          position,
        )
      }
    }
}
