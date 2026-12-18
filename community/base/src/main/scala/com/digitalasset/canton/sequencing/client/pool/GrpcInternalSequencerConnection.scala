// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.sequencing.client.pool

import cats.data.EitherT
import cats.syntax.either.*
import cats.syntax.eq.*
import com.daml.grpc.adapter.ExecutionSequencerFactory
import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.checked
import com.digitalasset.canton.concurrent.FutureSupervisor
import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.crypto.SynchronizerCrypto
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.health.{AtomicHealthElement, CompositeHealthElement, HealthListener}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{
  FutureUnlessShutdown,
  HasRunOnClosing,
  LifeCycle,
  RunOnClosing,
}
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.logging.{NamedLoggerFactory, TracedLogger}
import com.digitalasset.canton.metrics.SequencerConnectionPoolMetrics
import com.digitalasset.canton.networking.grpc.CantonGrpcUtil.RetryPolicy
import com.digitalasset.canton.networking.grpc.GrpcError.GrpcClientError
import com.digitalasset.canton.networking.grpc.{CantonGrpcUtil, ClientChannelParams}
import com.digitalasset.canton.sequencing.authentication.AuthenticationTokenManagerConfig
import com.digitalasset.canton.sequencing.client.pool.Connection.ConnectionError.TransportError
import com.digitalasset.canton.sequencing.client.pool.Connection.{ConnectionConfig, ConnectionState}
import com.digitalasset.canton.sequencing.client.pool.InternalSequencerConnection.*
import com.digitalasset.canton.sequencing.client.pool.SequencerConnectionStub.SequencerConnectionStubError
import com.digitalasset.canton.sequencing.client.transports.GrpcSequencerClientAuth
import com.digitalasset.canton.time.Clock
import com.digitalasset.canton.topology.Member
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.Thereafter.syntax.*
import com.digitalasset.canton.util.{FutureUnlessShutdownUtil, Mutex, SingleUseCell}
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.nonempty.NonEmpty
import org.apache.pekko.stream.Materializer

import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.ExecutionContextExecutor
import scala.util.Failure

/** Sequencer connection specialized for gRPC transport.
  */
class GrpcInternalSequencerConnection private[sequencing] (
    override val config: ConnectionConfig,
    clientProtocolVersions: NonEmpty[Seq[ProtocolVersion]],
    minimumProtocolVersion: Option[ProtocolVersion],
    params: ClientChannelParams,
    stubFactory: SequencerConnectionStubFactory,
    metrics: SequencerConnectionPoolMetrics,
    metricsContext: MetricsContext,
    futureSupervisor: FutureSupervisor,
    override val timeouts: ProcessingTimeout,
    protected override val loggerFactory: NamedLoggerFactory,
)(implicit ec: ExecutionContextExecutor, esf: ExecutionSequencerFactory, materializer: Materializer)
    extends InternalSequencerConnection
    with PrettyPrintingFromCompanion {
  import GrpcInternalSequencerConnection.*

  private val lock = Mutex()
  private val connection: GrpcConnection =
    GrpcConnection(config, params, metrics, timeouts, loggerFactory)

  private implicit val connectionMetricsContext: MetricsContext = metricsContext.withExtraLabels(
    "connection" -> connection.config.name
  )
  private val stub: SequencerConnectionStub =
    stubFactory.createStub(connection, connectionMetricsContext)
  private val attributesCell = new SingleUseCell[ConnectionAttributes]
  private val localState = new AtomicReference[LocalState](LocalState.Initial)
  // Reference to the user connection -- for cleaning purposes
  private val userConnectionRef = new AtomicReference[Option[GrpcSequencerConnection]](None)

  // Keep track of the last failure reason on this connection
  private val lastFailureReasonRef = new AtomicReference[Option[String]](None)

  // The sequencer connection health state is determined by the underlying connection state and the local state
  override val health: GrpcSequencerConnectionHealth = new GrpcSequencerConnectionHealth(
    name = name,
    associatedHasRunOnClosing = this,
    logger = logger,
  ) with CompositeHealthElement[String, AtomicHealthElement] {

    setDependency("connection", connection.health)

    override protected def combineDependentStates: SequencerConnectionState =
      (connection.health.getState, localState.get) match {
        case (_, LocalState.Fatal(description)) => SequencerConnectionState.Fatal(description)
        case (ConnectionState.Stopped, LocalState.Initial) => SequencerConnectionState.Initial
        case (ConnectionState.Stopped, LocalState.Starting) => SequencerConnectionState.Starting
        case (ConnectionState.Stopped, LocalState.Stopping(description)) =>
          SequencerConnectionState.Stopped(description)
        case (ConnectionState.Stopped, LocalState.Validated) => SequencerConnectionState.Stopped()
        case (ConnectionState.Started, LocalState.Stopping(description)) =>
          SequencerConnectionState.Stopping(description)
        case (ConnectionState.Started, LocalState.Validated) => SequencerConnectionState.Validated
        case (ConnectionState.Started, _) => SequencerConnectionState.Started
      }

    override def refresh()(implicit traceContext: TraceContext): Unit = refreshFromDependencies()
  }

  private val validationLimiter = new ConnectionValidationLimiter(
    validate()(_: TraceContext),
    futureSupervisor,
    this,
    loggerFactory,
  )

  health
    .registerOnHealthChange(new HealthListener {
      override def name: String =
        s"GrpcInternalSequencerConnection-${GrpcInternalSequencerConnection.this.name}"

      override def poke()(implicit traceContext: TraceContext): Unit = {
        val state = health.getState
        logger.debug(s"Poked with state $state")

        state match {
          case SequencerConnectionState.Started if !isClosing =>
            FutureUnlessShutdownUtil.doNotAwaitUnlessShutdown(
              validationLimiter.maybeValidate().thereafter {
                case Failure(t) =>
                  // If a validation throws, we consider this a fatal failure of the connection
                  fatal(reason = s"Validation failed with an exception: $t")
                case _ =>
              },
              s"validate connection ${GrpcInternalSequencerConnection.this.name}",
            )

          case _ => // No action
        }

        // Update connection health metric
        metrics.updateConnectionHealth(
          connectionMetricsContext,
          state match {
            case SequencerConnectionState.Fatal(_) => 0
            case SequencerConnectionState.Validated => 2
            case _ => 1
          },
        )
      }

    })
    .discard[Boolean]

  override def name: String = s"internal-sequencer-${connection.name}"

  override def attributes: Option[ConnectionAttributes] = attributesCell.get

  override def lastFailureReason: Option[String] = lastFailureReasonRef.get

  /** Atomically update the local state using the provided function, and return the previous state.
    * Automatically enforces that we cannot recover from the `Fatal` state. This function also
    * triggers a health refresh.
    */
  private def updateLocalState(
      update: NonFatalLocalState => LocalState
  )(implicit traceContext: TraceContext): LocalState = {
    val oldState = localState.getAndUpdate {
      // Cannot recover from fatal
      case fatal: LocalState.Fatal => fatal
      case nonFatal: NonFatalLocalState => update(nonFatal)
    }
    health.refresh()
    oldState
  }

  override def start()(implicit
      traceContext: TraceContext
  ): Either[SequencerConnectionError, Unit] =
    lock.exclusive {
      logger.info(s"Starting $name")
      val oldState = updateLocalState {
        // No need to trigger a new validation
        case LocalState.Validated => LocalState.Validated
        case LocalState.Initial | LocalState.Stopping(_) | LocalState.Starting =>
          LocalState.Starting
      }

      oldState match {
        case fatal: LocalState.Fatal =>
          val message = s"The connection is in $fatal state and cannot be started"
          logger.info(message)
          Left(SequencerConnectionError.InvalidStateError(message))
        case LocalState.Starting | LocalState.Validated =>
          logger.debug(s"Ignoring start of connection as it is in state $oldState")
          Either.unit
        case LocalState.Initial | LocalState.Stopping(_) =>
          connection.start()
          Either.unit
      }
    }

  override def fail(reason: String)(implicit traceContext: TraceContext): Unit =
    lock.exclusive {
      logger.info(s"Stopping $name for non-fatal reason: $reason")
      lastFailureReasonRef.set(Some(reason))

      val oldState = updateLocalState {
        case LocalState.Initial => LocalState.Initial
        case LocalState.Starting | LocalState.Validated => LocalState.Stopping(Some(reason))
        case stopping: LocalState.Stopping => stopping
      }

      oldState match {
        case fatal: LocalState.Fatal =>
          logger.info(s"The connection is in $fatal state")
        case LocalState.Initial | LocalState.Stopping(_) =>
          logger.debug(s"The connection is already stopped as it is in state $oldState")
        case LocalState.Starting | LocalState.Validated =>
          // Clean authenticator
          userConnectionRef.getAndSet(None).foreach(_.close())
          connection.stop()
      }
    }

  override def fatal(reason: String)(implicit traceContext: TraceContext): Unit =
    lock.exclusive {
      logger.info(s"Stopping $name for fatal reason: $reason")
      lastFailureReasonRef.set(Some(reason))

      val oldState = updateLocalState(_ => LocalState.Fatal(Some(reason)))

      oldState match {
        case LocalState.Fatal(_) | LocalState.Initial | LocalState.Stopping(_) =>
          logger.debug(s"The connection is already stopped as it is in state $oldState")
        case LocalState.Starting | LocalState.Validated =>
          // Clean authenticator
          userConnectionRef.getAndSet(None).foreach(_.close())
          connection.stop()
      }
    }

  private def validate()(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = {
    def handleFailedValidation(error: SequencerConnectionInternalError): Unit = error match {
      case SequencerConnectionInternalError.ValidationError(message) =>
        logger.warn(s"Validation failure: $message")
        fatal(s"Validation failure: $message")

      case SequencerConnectionInternalError.StubError(
            SequencerConnectionStubError.ConnectionError(TransportError(err: GrpcClientError))
          ) =>
        logger.warn(s"Grpc client error: $err")
        fatal(s"Grpc client error: $err")

      case SequencerConnectionInternalError.StubError(
            SequencerConnectionStubError.DeserializationError(message)
          ) =>
        logger.info(s"Deserialization error: $message")
        fatal(s"Deserialization error: $message")

      case SequencerConnectionInternalError.StubError(
            SequencerConnectionStubError.ConnectionError(message)
          ) =>
        // Might need to refine on the errors
        logger.debug(s"Network error: $message")
        fail(s"Network error: $message")
    }

    def handleSuccessfulValidation(newAttributes: ConnectionAttributes): Unit =
      attributesCell.putIfAbsent(newAttributes) match {
        case None | Some(`newAttributes`) =>
          logger.debug(s"Valid sequencer connection: attributes = $attributes")

          val oldLocalState = updateLocalState {
            case LocalState.Starting | LocalState.Validated => LocalState.Validated
            // Validation is void if stopping or the connection was never started
            case state @ (LocalState.Initial | LocalState.Stopping(_)) => state
          }

          oldLocalState match {
            case LocalState.Starting | LocalState.Validated =>
            case _ =>
              logger.debug(s"Ignoring successful validation due to current state: $oldLocalState")
          }

        case Some(currentAttributes) =>
          val message =
            s"Attributes mismatch: Sequencer connection has changed attributes: expected $currentAttributes, got $newAttributes"
          logger.warn(s"$message. Closing connection.")
          fatal(message)
      }

    logger.debug(s"Starting validation of $name")

    // We are not retrying these calls, because the connection pool takes care of restarting connections when they fail,
    // and in particular if they fail validation
    val resultET = for {
      apiName <- stub
        .getApiName(
          retryPolicy = RetryPolicy.noRetry,
          logPolicy = CantonGrpcUtil.SilentLogPolicy,
        )
        .leftMap(SequencerConnectionInternalError.StubError.apply)
      _ <- EitherT.cond[FutureUnlessShutdown](
        apiName === CantonGrpcUtil.ApiName.SequencerPublicApi,
        (),
        SequencerConnectionInternalError.ValidationError(
          s"Endpoint '${config.endpoint}' provides '$apiName', expected '${CantonGrpcUtil.ApiName.SequencerPublicApi}'. " +
            "This message indicates a possible mistake in configuration, please check node connection settings'."
        ),
      )

      handshakeResponse <- stub
        .performHandshake(
          clientProtocolVersions,
          minimumProtocolVersion,
          retryPolicy = RetryPolicy.noRetry,
          logPolicy = CantonGrpcUtil.SilentLogPolicy,
        )
        .leftMap(SequencerConnectionInternalError.StubError.apply)

      handshakePV = handshakeResponse.serverProtocolVersion
      _ = logger.debug(s"Handshake successful with PV $handshakePV")

      // TODO(#23902): Might be good to have the crypto handshake part of connection validation as well

      synchronizerAndSequencerIds <- stub
        .getSynchronizerAndSequencerIds(
          retryPolicy = RetryPolicy.noRetry,
          logPolicy = CantonGrpcUtil.SilentLogPolicy,
        )
        .leftMap[SequencerConnectionInternalError](
          SequencerConnectionInternalError.StubError.apply
        )
      (synchronizerId, sequencerId) = synchronizerAndSequencerIds
      _ <- EitherT.cond[FutureUnlessShutdown](
        config.expectedSequencerIdO.forall(_ === sequencerId),
        (),
        SequencerConnectionInternalError.ValidationError(
          s"Connection is not on expected sequencer: expected ${config.expectedSequencerIdO}, got $sequencerId"
        ),
      )

      params <- stub
        .getStaticSynchronizerParameters(
          retryPolicy = RetryPolicy.noRetry,
          logPolicy = CantonGrpcUtil.SilentLogPolicy,
        )
        .leftMap[SequencerConnectionInternalError](
          SequencerConnectionInternalError.StubError.apply
        )
    } yield ConnectionAttributes(synchronizerId, sequencerId, params)

    resultET.fold(handleFailedValidation, handleSuccessfulValidation)
  }

  override def buildUserConnection(
      authConfig: AuthenticationTokenManagerConfig,
      member: Member,
      crypto: SynchronizerCrypto,
      clock: Clock,
      penaltyModifier: SequencerPenaltyModifier,
  ): Either[SequencerConnectionError, GrpcSequencerConnection] =
    connection.channel
      .toRight(
        SequencerConnectionError.InvalidStateError("Channel is not available")
      )
      .map { channel =>
        val clientAuth = new GrpcSequencerClientAuth(
          synchronizerId = checked(tryAttributes).physicalSynchronizerId,
          member = member,
          crypto = crypto,
          endpoint = config.endpoint,
          channel = channel.channel,
          supportedProtocolVersions = clientProtocolVersions,
          tokenManagerConfig = authConfig,
          metricsO = Some(metrics),
          metricsContext = connectionMetricsContext,
          clock = clock,
          timeouts = timeouts,
          loggerFactory = loggerFactory,
        )

        val authenticatedStub = stubFactory.createUserStub(
          connection,
          clientAuth,
          metricsContext = connectionMetricsContext,
          timeouts,
          checked(tryAttributes).staticParameters.protocolVersion,
        )
        val userConnection = new GrpcSequencerConnection(
          this,
          name = s"sequencer-${connection.name}",
          authenticatedStub,
          clientAuth,
          penaltyModifier,
          timeouts,
          loggerFactory,
        )

        // Set new user connection and clean the previous one if any
        userConnectionRef.getAndSet(Some(userConnection)).foreach(_.close())

        userConnection
      }

  locally {
    import TraceContext.Implicits.Empty.*

    // Make sure the underlying connection (and therefore the gRPC channel) is closed as quickly as possible.
    // This will shutdown the connection validator and prevent it from blocking the shutdown of this connection.
    // The authentication uses the same channel and will therefore be shutdown as well.
    runOnOrAfterClose_(new RunOnClosing() {
      override val name: String = s"${GrpcInternalSequencerConnection.this.name}-shutdown"
      override val done = false
      override def run()(implicit traceContext: TraceContext): Unit =
        LifeCycle.close(connection)(logger)
    })
  }

  override def onClosed(): Unit = {
    val toClose = userConnectionRef.get.toList :+ validationLimiter
    LifeCycle.close(toClose)(logger)
  }

  override def prettyCompanion: PrettyPrintingCompanion[GrpcInternalSequencerConnection] =
    GrpcInternalSequencerConnection
}

object GrpcInternalSequencerConnection
    extends PrettyPrintingCompanion[GrpcInternalSequencerConnection] {
  override protected val pretty: Pretty[GrpcInternalSequencerConnection] =
    prettyOfClass(
      param("name", _.name.singleQuoted),
      param("attributes", _.attributesCell.get),
    )
  abstract class GrpcSequencerConnectionHealth(
      override val name: String,
      override val associatedHasRunOnClosing: HasRunOnClosing,
      protected override val logger: TracedLogger,
  ) extends SequencerConnectionHealth(name, associatedHasRunOnClosing, logger) {
    private[GrpcInternalSequencerConnection] def refresh()(implicit
        traceContext: TraceContext
    ): Unit
  }

  private sealed trait LocalState extends Product with Serializable with PrettyPrintingFromCompanion
  private sealed trait NonFatalLocalState extends LocalState

  /** {{{
    *                              fail()
    *      ┌────────────────────────────────────────────────┐
    *      │                                                │
    *      │         fail()                                 │
    *      │   ┌────────────────────┐                       │
    *      │   │                    │                       │
    *      │   │                    │                       │
    *  ┌───▼───▼──┐network     ┌────┴─────┐            ┌────┴────┐
    *  │ STOPPING │error during│ STARTING │            │VALIDATED│
    *  ├──────────┤validation  ├──────────┤ validation ├─────────┤
    *  │          ◄────────────┤on entry/ │ successful │         │
    *  │on entry/ │            │ start    ├────────────►         │
    *  │ stop     ├────────────►connection│            │         │
    *  │connection│  start()   │[started] ├─────┐      │         │
    *  │          │            │ request  │     │      │         │
    *  │          │            │validation│     │      │         │
    *  └──────────┘            └─────▲────┘     │      └─────────┘
    *                                │          │
    *                         start()│          │unrecoverable
    *                                │          │error during
    *                                │          │validation
    *                ┌─────────┐     │     ┌────▼────┐
    *                │ INITIAL │     │     │  FATAL  │
    *                ├─────────┤     │     ├─────────┤
    *                │         │     │     │         │ fatal()  from
    *                │         ├─────┘     │         ◄───────── anywhere
    *                │         │           │         │
    *                │         │           │         │
    *                └─────────┘           └─────────┘
    * }}}
    */
  private object LocalState {
    final case class Fatal(descriptionO: Option[String] = None) extends LocalState {
      override def prettyCompanion: PrettyPrintingCompanion[Fatal] = Fatal
    }

    object Fatal extends PrettyPrintingCompanion[Fatal] {
      override protected val pretty: Pretty[Fatal] = prettyOfClass(
        unnamedParamIfDefined(_.descriptionO.map(_.unquoted))
      )
    }
    case object Initial extends NonFatalLocalState {
      override def prettyCompanion: PrettyPrintingCompanion[Initial.this.type] =
        InitialPrettyPrintingCompanion
    }

    private object InitialPrettyPrintingCompanion extends PrettyPrintingCompanion[Initial.type] {
      override protected val pretty: Pretty[Initial.type] = prettyOfObject[Initial.type]
    }
    case object Starting extends NonFatalLocalState {
      override def prettyCompanion: PrettyPrintingCompanion[Starting.this.type] =
        StartingPrettyPrintingCompanion
    }

    private object StartingPrettyPrintingCompanion extends PrettyPrintingCompanion[Starting.type] {
      override protected val pretty: Pretty[Starting.type] = prettyOfObject[Starting.type]
    }
    final case class Stopping(descriptionO: Option[String] = None) extends NonFatalLocalState {
      override def prettyCompanion: PrettyPrintingCompanion[Stopping] = Stopping
    }

    object Stopping extends PrettyPrintingCompanion[Stopping] {
      override protected val pretty: Pretty[Stopping] = prettyOfClass(
        unnamedParamIfDefined(_.descriptionO.map(_.unquoted))
      )
    }
    case object Validated extends NonFatalLocalState {
      override def prettyCompanion: PrettyPrintingCompanion[Validated.this.type] =
        ValidatedPrettyPrintingCompanion
    }

    private object ValidatedPrettyPrintingCompanion
        extends PrettyPrintingCompanion[Validated.type] {
      override protected val pretty: Pretty[Validated.type] = prettyOfObject[Validated.type]
    }
  }
}

class GrpcInternalSequencerConnectionFactory(
    member: Member,
    clientProtocolVersions: NonEmpty[Seq[ProtocolVersion]],
    minimumProtocolVersion: Option[ProtocolVersion],
    params: ClientChannelParams,
    metrics: SequencerConnectionPoolMetrics,
    metricsContext: MetricsContext,
    futureSupervisor: FutureSupervisor,
    timeouts: ProcessingTimeout,
    loggerFactory: NamedLoggerFactory,
) extends InternalSequencerConnectionFactory {
  override def create(config: ConnectionConfig)(implicit
      ec: ExecutionContextExecutor,
      esf: ExecutionSequencerFactory,
      materializer: Materializer,
  ): InternalSequencerConnection =
    new GrpcInternalSequencerConnection(
      config,
      clientProtocolVersions,
      minimumProtocolVersion,
      params,
      stubFactory = new SequencerConnectionStubFactoryImpl(member, loggerFactory),
      metrics,
      metricsContext,
      futureSupervisor,
      timeouts,
      loggerFactory.append("connection", config.name),
    )
}
