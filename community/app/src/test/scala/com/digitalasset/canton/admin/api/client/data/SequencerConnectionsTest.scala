// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.admin.api.client.data

import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveInt}
import com.digitalasset.canton.topology.{DefaultTestIdentities, SequencerId, UniqueIdentifier}
import com.digitalasset.canton.{BaseTest, SequencerAlias}
import org.scalatest.wordspec.AnyWordSpec

import java.net.URI

final class SequencerConnectionsTest extends AnyWordSpec with BaseTest {

  private val alias1 = SequencerAlias.tryCreate("sequencer1")
  private val alias2 = SequencerAlias.tryCreate("sequencer2")
  private val alias3 = SequencerAlias.tryCreate("sequencer3")

  private def sequencerId(name: String): SequencerId =
    SequencerId(UniqueIdentifier.tryCreate(name, DefaultTestIdentities.namespace))

  private val sequencerId1 = sequencerId("sequencer1")
  private val sequencerId2 = sequencerId("sequencer2")

  private def connection(
      alias: SequencerAlias,
      sequencerId: Option[SequencerId],
      port: Int,
  ): SequencerConnection =
    GrpcSequencerConnection
      .create(s"http://localhost:$port", sequencerAlias = alias, sequencerId = sequencerId)
      .valueOrFail("create sequencer connection")

  private def connections(conns: SequencerConnection*): SequencerConnections =
    SequencerConnections
      .many(
        conns,
        PositiveInt.one,
        NonNegativeInt.zero,
        SubmissionRequestAmplification.NoAmplification,
        SequencerConnectionPoolDelays.default,
        SubscriptionLivenessLimits.default,
        SequencerConnectionPenaltyConfig.default,
      )
      .valueOrFail("create sequencer connections")

  "modify by sequencer id" should {
    "modify only the connection with the given sequencer id" in {
      val conn1 = connection(alias1, Some(sequencerId1), 1)
      val conn2 = connection(alias2, Some(sequencerId2), 2)
      val conn3 = connection(alias3, None, 3)
      val before = connections(conn1, conn2, conn3)

      val newConn2 = conn2.addEndpoints(new URI("http://localhost:4")).valueOrFail("add endpoint")

      val after = before.modify(sequencerId2, _ => newConn2).valueOrFail("modify by sequencer id")

      after shouldBe before.modify(alias2, _ => newConn2).valueOrFail("modify by alias")
      after.aliasToConnection.forgetNE shouldBe Map(
        alias1 -> conn1,
        alias2 -> newConn2,
        alias3 -> conn3,
      )
    }

    "fail if no connection has the given sequencer id" in {
      val before = connections(
        connection(alias1, Some(sequencerId1), 1),
        connection(alias3, None, 3),
      )

      before.modify(sequencerId2, identity).left.value shouldBe
        s"Sequencer id $sequencerId2 not found in the sequencer connections"
    }

    "fail if connection with given sequencer alias doesn't exist" in {
      val before = connections(
        connection(alias1, Some(sequencerId1), 1),
        connection(alias3, None, 3),
      )

      before.modify(alias2, identity).left.value shouldBe
        s"Sequencer alias $alias2 not found in the sequencer connections"
    }

    "fail if several connections have the given sequencer id" in {
      val before = connections(
        connection(alias1, Some(sequencerId1), 1),
        connection(alias2, Some(sequencerId1), 2),
        connection(alias3, Some(sequencerId2), 3),
      )

      val error = before.modify(sequencerId1, identity).left.value
      error should startWith(
        s"Multiple sequencer connections found with sequencer id $sequencerId1"
      )
      error should (include(alias1.toString) and include(alias2.toString))
    }
  }

  "modifySelected" should {
    val conn1 = connection(alias1, Some(sequencerId1), 1)
    val conn2 = connection(alias2, Some(sequencerId2), 2)
    val conn3 = connection(alias3, None, 3)
    val before = connections(conn1, conn2, conn3)
    val newConn2 = conn2.addEndpoints(new URI("http://localhost:4")).valueOrFail("add endpoint")

    "modify the connection selected by sequencer alias" in {
      before.modifySelected(alias2, _ => newConn2) shouldBe before.modify(alias2, _ => newConn2)
      before.modifySelected(alias2, _ => newConn2).value.aliasToConnection.forgetNE shouldBe Map(
        alias1 -> conn1,
        alias2 -> newConn2,
        alias3 -> conn3,
      )
    }

    "modify the connection selected by sequencer id" in {
      before.modifySelected(sequencerId2, _ => newConn2) shouldBe
        before.modify(alias2, _ => newConn2)
    }

    "fail if the selected sequencer alias or id is unknown" in {
      val unknownAlias = SequencerAlias.tryCreate("unknown")
      val unknownId = sequencerId("unknown")

      before.modifySelected(unknownAlias, identity).left.value shouldBe
        s"Sequencer alias $unknownAlias not found in the sequencer connections"
      before.modifySelected(unknownId, identity).left.value shouldBe
        s"Sequencer id $unknownId not found in the sequencer connections"
    }
  }
}
