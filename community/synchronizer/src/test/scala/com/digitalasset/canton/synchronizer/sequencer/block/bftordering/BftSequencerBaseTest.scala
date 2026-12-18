// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering

import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.crypto.TestSignatures
import com.digitalasset.canton.logging.{LogEntry, SuppressionRule}
import com.digitalasset.canton.serialization.ProtocolVersionedMemoizedEvidence
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.pekko.PekkoModuleSystem.PekkoFutureUnlessShutdown
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.{
  MessageFrom,
  SignedMessage,
}
import com.digitalasset.canton.topology.DefaultTestIdentities
import com.digitalasset.canton.version.ProtocolVersion
import org.scalactic.source
import org.scalatest.Assertion
import org.slf4j.event.Level

import scala.concurrent.{ExecutionContext, Future}
import scala.language.implicitConversions

trait BftSequencerBaseTest extends BaseTest {

  protected final implicit lazy val synchronizerProtocolVersion: ProtocolVersion =
    testedProtocolVersion
  protected lazy val testPsid =
    DefaultTestIdentities.physicalSynchronizerId.copy(protocolVersion = synchronizerProtocolVersion)

  protected implicit val metricsContext: MetricsContext = MetricsContext.Empty

  protected implicit def toFuture[X](x: PekkoFutureUnlessShutdown[X])(implicit
      ec: ExecutionContext
  ): Future[X] =
    x.futureUnlessShutdown().failOnShutdown(x.action)

  protected final def assertLogs[A](within: => A, assertions: (LogEntry => Assertion)*)(implicit
      pos: source.Position
  ): A =
    loggerFactory.assertLogs(SuppressionRule.FullSuppression)(within, assertions*)(pos)

  protected final def assertWarns[A](within: => A, assertions: (LogEntry => Assertion)*)(implicit
      pos: source.Position
  ): A =
    loggerFactory.assertLogs(SuppressionRule.LevelAndAbove(Level.WARN))(within, assertions*)(pos)

  protected final def assertNoLogs[A](within: => A)(implicit
      pos: source.Position
  ): A =
    loggerFactory.assertLogs(SuppressionRule.FullSuppression)(within)(pos)

  protected final def suppressProblemLogs[A](within: => A, count: Int = 1)(implicit
      pos: source.Position
  ): A = {
    val assertions = Seq.fill(count)((_: LogEntry) => succeed)
    loggerFactory.assertLogs(within, assertions*)(pos)
  }
}

object BftSequencerBaseTest {
  implicit class FakeSigner[A <: ProtocolVersionedMemoizedEvidence & MessageFrom](msg: A) {
    // Not using `SignedMessage.create`, as `msg` may be a mock without a representative protocol version.
    def fakeSign: SignedMessage[A] =
      SignedMessage.create(msg, TestSignatures.noSignature)(
        BaseTest.testedProtocolVersion
      )
  }
}
