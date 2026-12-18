// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.console.commands

import cats.syntax.either.*
import com.digitalasset.canton.SequencerAlias
import com.digitalasset.canton.admin.api.client.commands.SequencerConnectionAdminCommands
import com.digitalasset.canton.admin.api.client.data.{
  SequencerConnection,
  SequencerConnectionValidation,
  SequencerConnections,
}
import com.digitalasset.canton.console.{AdminCommandRunner, Help, Helpful, InstanceReference}
import shapeless.ops.coproduct.Inject

import scala.util.Try

trait SequencerConnectionAdministration extends Helpful {
  this: AdminCommandRunner with InstanceReference =>

  @Help.Summary("Manage sequencer connection")
  @Help.Group("Sequencer Connection")
  object sequencer_connection extends Helpful {
    @Help.Summary("Get Sequencer Connection")
    @Help.Description(
      """Use this command to get the currently configured sequencer connection details for this
        |sequencer client. If this node has not yet been initialized, this will return None."""
    )
    def get(): Option[SequencerConnections] = consoleEnvironment
      .run {
        adminCommand(
          SequencerConnectionAdminCommands.GetConnection()
        )
      }
      .map(SequencerConnections.fromInternal)

    @Help.Summary("Set Sequencer Connection")
    @Help.Description(
      """Set new sequencer connection details for this sequencer client node. This will replace
        |any pre-configured connection details. This command will only work after the node has
        |been initialized."""
    )
    def set(
        connections: SequencerConnections,
        validation: SequencerConnectionValidation = SequencerConnectionValidation.All,
    ): Unit = consoleEnvironment.run {
      adminCommand(
        SequencerConnectionAdminCommands.SetConnection(
          connections.toInternal,
          validation.toInternal,
        )
      )
    }

    @Help.Summary("Set Sequencer Connection")
    @Help.Description(
      """Set new sequencer connection details for this sequencer client node. This will replace
        |any pre-configured connection details. This command will only work after the node has
        |been initialized."""
    )
    def set_single(
        connection: SequencerConnection,
        validation: SequencerConnectionValidation = SequencerConnectionValidation.All,
    ): Unit = consoleEnvironment.run {
      adminCommand(
        SequencerConnectionAdminCommands.SetConnection(
          SequencerConnections.single(connection).toInternal,
          validation.toInternal,
        )
      )
    }

    @Help.Summary("Modify the default Sequencer Connection")
    @Help.Description(
      """Modify sequencer connection details for this sequencer client node, by passing
        |a modifier function that operates on the connection with the default sequencer alias
        |(SequencerAlias.Default).
        |
        |Parameters:
        |- modifier: SequencerConnection modifier function.
        |  It must not change the sequencer alias."""
    )
    def modify(modifier: SequencerConnection => SequencerConnection): Unit =
      modify(modifier, SequencerAlias.Default)

    @Help.Summary("Modify a specified Sequencer Connection")
    @Help.Description(
      """Modify sequencer connection details for this sequencer client node, by passing
        |a modifier function that operates on the connection selected by the given sequencer
        |alias or sequencer id.
        |
        |Parameters:
        |- modifier: SequencerConnection modifier function.
        |  It must not change the sequencer alias.
        |- sequencerSelector: Selector of the sequencer whose connection is to be modified.
        |  Can be either SequencerAlias or SequencerId.
        |  An error is returned if there is no sequencer connection with this alias or
        |  sequencer id, or if several sequencer connections have this sequencer id."""
    )
    def modify[S](
        modifier: SequencerConnection => SequencerConnection,
        sequencerSelector: S,
    )(implicit inj: Inject[SequencerConnections.SequencerSelector, S]): Unit =
      modifyConnectionsE(
        _.modifySelected(sequencerSelector, modifier),
        SequencerConnectionValidation.All,
      )

    @Help.Summary("Modify Sequencer Connections")
    @Help.Description(
      """Modify sequencer connection details for this sequencer client node, by passing
        |a modifier function that operates on the existing connection configuration."""
    )
    def modify_connections(
        modifier: SequencerConnections => SequencerConnections,
        validation: SequencerConnectionValidation = SequencerConnectionValidation.All,
    ): Unit =
      modifyConnectionsE(connections => Right(modifier(connections)), validation)

    private def modifyConnectionsE(
        modifier: SequencerConnections => Either[String, SequencerConnections],
        validation: SequencerConnectionValidation,
    ): Unit =
      consoleEnvironment.runE {
        for {
          connOption <- adminCommand(
            SequencerConnectionAdminCommands.GetConnection()
          ).toEither
          conn <- connOption.toRight("Node not yet initialized")
          newConn <- Try(modifier(SequencerConnections.fromInternal(conn))).toEither
            .leftMap(_.getMessage)
            .flatten
          _ <- adminCommand(
            SequencerConnectionAdminCommands.SetConnection(
              newConn.toInternal,
              validation.toInternal,
            )
          ).toEither

        } yield ()
      }

    @Help.Summary(
      "Revoke this sequencer client node's authentication tokens and close all the sequencers connections"
    )
    @Help.Description(
      """On all the sequencers, all existing authentication tokens for this sequencer client node
        |will be revoked.
        |
        |Note that the node is not disconnected from the synchronizer; only the connections to the
        |sequencers are closed. The node will automatically reopen connections, perform a
        |challenge-response and obtain new tokens.
        """
    )
    def logout(): Unit = consoleEnvironment.run {
      adminCommand(
        SequencerConnectionAdminCommands.Logout()
      )
    }

  }
}
