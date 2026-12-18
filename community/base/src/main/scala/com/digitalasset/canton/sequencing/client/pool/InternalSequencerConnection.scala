// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.sequencing.client.pool

import com.daml.grpc.adapter.ExecutionSequencerFactory
import com.digitalasset.canton.crypto.SynchronizerCrypto
import com.digitalasset.canton.health.ComponentHealthState.UnhealthyState
import com.digitalasset.canton.health.{
  ComponentHealthState,
  HealthQuasiComponent,
  ToComponentHealthState,
}
import com.digitalasset.canton.lifecycle.{FlagCloseable, HasRunOnClosing, OnShutdownRunner}
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.logging.{NamedLogging, TracedLogger}
import com.digitalasset.canton.protocol.StaticSynchronizerParameters
import com.digitalasset.canton.sequencing.authentication.AuthenticationTokenManagerConfig
import com.digitalasset.canton.sequencing.client.pool.Connection.ConnectionConfig
import com.digitalasset.canton.sequencing.client.pool.SequencerConnectionStub.SequencerConnectionStubError
import com.digitalasset.canton.time.Clock
import com.digitalasset.canton.topology.{Member, PhysicalSynchronizerId, SequencerId}
import com.digitalasset.canton.tracing.TraceContext
import org.apache.pekko.stream.Materializer

import scala.concurrent.ExecutionContextExecutor

/** A generic connection to a sequencer. This trait attempts to be independent of the underlying
  * transport.
  *
  * This is an internal class used by the connection pool. Other components are expected to interact
  * with the sequencer using the higher-level [[SequencerConnection]].
  *
  * NOTE: We currently make only a minimal effort to keep transport independence, and there are
  * obvious leaks. This will be extended when we need it.
  */
trait InternalSequencerConnection extends FlagCloseable with NamedLogging {
  import InternalSequencerConnection.*

  def name: String

  def config: ConnectionConfig

  def health: SequencerConnectionHealth

  /** Return the attributes of this sequencer connection.
    * @return
    *   `None` if the sequencer connection has not yet been validated.
    */
  def attributes: Option[ConnectionAttributes]

  def tryAttributes: ConnectionAttributes =
    attributes.getOrElse(throw new IllegalStateException(s"Connection $name has no attributes"))

  /** Return the last failure reason for this connection
    * @return
    *   `None` if no failure has yet occurred
    */
  def lastFailureReason: Option[String]

  /** Start the connection
    */
  def start()(implicit traceContext: TraceContext): Either[SequencerConnectionError, Unit]

  /** Stop the connection for a non-fatal reason
    */
  def fail(reason: String)(implicit traceContext: TraceContext): Unit

  /** Stop the connection for a fatal reason. The connection should not be restarted.
    */
  def fatal(reason: String)(implicit traceContext: TraceContext): Unit

  /** Build a user connection from this internal connection.
    * @param authConfig
    *   configuration for the authentication manager
    * @param member
    *   member for which to authenticate
    * @param crypto
    *   crypto to use for authentication
    * @param penaltyModifier
    *   function to modify the penalty of the associated sequencer
    */
  def buildUserConnection(
      authConfig: AuthenticationTokenManagerConfig,
      member: Member,
      crypto: SynchronizerCrypto,
      clock: Clock,
      penaltyModifier: SequencerPenaltyModifier,
  ): Either[SequencerConnectionError, SequencerConnection]
}

object InternalSequencerConnection {
  abstract class SequencerConnectionHealth(
      override val name: String,
      override val associatedHasRunOnClosing: HasRunOnClosing,
      protected override val logger: TracedLogger,
  ) extends HealthQuasiComponent {
    override type State = SequencerConnectionState

    override protected def prettyState: Pretty[State] = Pretty[State]

    override protected def initialHealthState: State = SequencerConnectionState.Initial

    override def closingState: State = SequencerConnectionState.Fatal(Some("Closed"))
  }

  object SequencerConnectionHealth {
    class AlwaysValidated(
        override val name: String,
        protected override val logger: TracedLogger,
    ) extends SequencerConnectionHealth(
          name,
          new OnShutdownRunner.PureOnShutdownRunner(logger),
          logger,
        ) {
      override protected val initialHealthState: SequencerConnectionState =
        SequencerConnectionState.Validated
      override val closingState: SequencerConnectionState =
        SequencerConnectionState.Validated
    }
  }

  sealed trait SequencerConnectionInternalError extends Product with Serializable
  object SequencerConnectionInternalError {

    /** An error happened when sending a request to the sequencer.
      */
    final case class StubError(error: SequencerConnectionStubError)
        extends SequencerConnectionInternalError

    /** An error happened while validating the sequencer connection.
      */
    final case class ValidationError(message: String) extends SequencerConnectionInternalError
  }

  sealed trait SequencerConnectionError extends Product with Serializable
  object SequencerConnectionError {

    /** The connection is in an invalid state.
      */
    final case class InvalidStateError(message: String) extends SequencerConnectionError
  }

  /** {{{
    *    ┌─────────┐       ┌─────────┐        ┌─────────┐         ┌─────────┐
    *    │ INITIAL │       │STARTING │        │ STARTED │         │VALIDATED│
    *    ├─────────┤       ├─────────┤        ├─────────┤         ├─────────┤
    *    │         ├───────►         ├────────►         ├─────────►         │
    *    │         │       │         │        │         │         │         │      from
    *    │         │       │         ◄─────┐  │         │         │         │     anywhere
    *    │         │       │         ├──┐  │  │         │         │         │        │
    *    └─────────┘       └────▲────┘  │  │  └────┬────┘         └────┬────┘        │
    *                           │       │  │       │                   │             │
    *                           │       │  │       │                   │        ┌────▼────┐
    *                           │       │  │       │                   │        │  FATAL  │
    *                           │       │  │       │                   │        ├─────────┤
    *                      ┌────┴────┐  │  │  ┌────▼────┐              │        │         │
    *                      │ STOPPED │  │  │  │STOPPING │              │        │         │
    *                      ├─────────┤  │  │  ├─────────┤              │        │         │
    *                      │         │  │  └──┤         │              │        │         │
    *                      │         │  └─────►         ◄──────────────┘        └─────────┘
    *                      │         ◄────────┤         │
    *                      │         │        │         │
    *                      └─────────┘        └─────────┘
    * }}}
    */
  sealed trait SequencerConnectionState
      extends ToComponentHealthState
      with Product
      with Serializable
      with PrettyPrintingFromCompanion {
    final def isFatal: Boolean = this match {
      case SequencerConnectionState.Fatal(_) => true
      case _ => false
    }
  }

  object SequencerConnectionState {

    /** Initial state of the sequencer connection after creation. */
    case object Initial extends SequencerConnectionState {
      override def prettyCompanion: PrettyPrintingCompanion[Initial.type] =
        InitialPrettyPrintingCompanion
      override def toComponentHealthState: ComponentHealthState =
        ComponentHealthState.failed("Not initialized")
    }

    private object InitialPrettyPrintingCompanion extends PrettyPrintingCompanion[Initial.type] {
      override protected val pretty: Pretty[Initial.type] = prettyOfObject[Initial.type]
    }

    /** The sequencer connection is starting. */
    case object Starting extends SequencerConnectionState {
      override def prettyCompanion: PrettyPrintingCompanion[Starting.type] =
        StartingPrettyPrintingCompanion
      override def toComponentHealthState: ComponentHealthState =
        ComponentHealthState.failed("Starting")
    }

    private object StartingPrettyPrintingCompanion extends PrettyPrintingCompanion[Starting.type] {
      override protected val pretty: Pretty[Starting.type] = prettyOfObject[Starting.type]
    }

    /** The sequencer connection has started, but has not yet been validated. */
    case object Started extends SequencerConnectionState {
      override def prettyCompanion: PrettyPrintingCompanion[Started.type] =
        StartedPrettyPrintingCompanion
      override def toComponentHealthState: ComponentHealthState =
        ComponentHealthState.failed("Validation in progress")
    }

    private object StartedPrettyPrintingCompanion extends PrettyPrintingCompanion[Started.type] {
      override protected val pretty: Pretty[Started.type] = prettyOfObject[Started.type]
    }

    /** The sequencer connection has been validated. */
    case object Validated extends SequencerConnectionState {
      override def prettyCompanion: PrettyPrintingCompanion[Validated.type] =
        ValidatedPrettyPrintingCompanion
      override def toComponentHealthState: ComponentHealthState = ComponentHealthState.Ok()
    }

    private object ValidatedPrettyPrintingCompanion
        extends PrettyPrintingCompanion[Validated.type] {
      override protected val pretty: Pretty[Validated.type] = prettyOfObject[Validated.type]
    }

    /** The sequencer connection is stopping. */
    final case class Stopping(descriptionO: Option[String] = None)
        extends SequencerConnectionState {
      override def prettyCompanion: PrettyPrintingCompanion[Stopping] = Stopping
      override def toComponentHealthState: ComponentHealthState =
        ComponentHealthState.Failed(UnhealthyState(descriptionO))
    }

    object Stopping extends PrettyPrintingCompanion[Stopping] {
      override protected val pretty: Pretty[Stopping] = prettyOfClass(
        unnamedParamIfDefined(_.descriptionO.map(_.unquoted))
      )
    }

    /** The sequencer connection has either not been started yet, or has stopped for a non-fatal
      * reason. (Re)starting it will possibly bring it back up.
      */
    final case class Stopped(descriptionO: Option[String] = None) extends SequencerConnectionState {
      override def prettyCompanion: PrettyPrintingCompanion[Stopped] = Stopped
      override def toComponentHealthState: ComponentHealthState =
        ComponentHealthState.Failed(UnhealthyState(descriptionO))
    }

    object Stopped extends PrettyPrintingCompanion[Stopped] {
      override protected val pretty: Pretty[Stopped] = prettyOfClass(
        unnamedParamIfDefined(_.descriptionO.map(_.unquoted))
      )
    }

    /** The sequencer connection has stopped for a fatal reason. It should not be restarted. */
    final case class Fatal(descriptionO: Option[String] = None) extends SequencerConnectionState {
      override def prettyCompanion: PrettyPrintingCompanion[Fatal] = Fatal
      override def toComponentHealthState: ComponentHealthState =
        ComponentHealthState.Fatal(UnhealthyState(descriptionO))
    }

    object Fatal extends PrettyPrintingCompanion[Fatal] {
      override protected val pretty: Pretty[Fatal] = prettyOfClass(
        unnamedParamIfDefined(_.descriptionO.map(_.unquoted))
      )
    }
  }

  /** Attributes of this sequencer connection.
    */
  final case class ConnectionAttributes(
      physicalSynchronizerId: PhysicalSynchronizerId,
      sequencerId: SequencerId,
      staticParameters: StaticSynchronizerParameters,
  ) extends PrettyPrintingFromCompanion {
    override def prettyCompanion: PrettyPrintingCompanion[ConnectionAttributes] =
      ConnectionAttributes
  }

  object ConnectionAttributes extends PrettyPrintingCompanion[ConnectionAttributes] {
    override protected val pretty: Pretty[ConnectionAttributes] = prettyOfClass(
      param("physical synchronizer id", _.physicalSynchronizerId),
      param("sequencer", _.sequencerId),
      param("static parameters", _.staticParameters),
    )
  }
}

trait InternalSequencerConnectionFactory {
  def create(config: ConnectionConfig)(implicit
      ec: ExecutionContextExecutor,
      esf: ExecutionSequencerFactory,
      materializer: Materializer,
  ): InternalSequencerConnection
}
