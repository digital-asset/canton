// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.availability

import cats.syntax.either.*
import com.digitalasset.canton.crypto.{SignatureCheckError, TestSignatures}
import com.digitalasset.canton.logging.LogEntry
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.BftSequencerBaseTest
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.BftSequencerBaseTest.FakeSigner
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.canton.crypto.FingerprintKeyId
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.crypto.CryptoProvider
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.crypto.CryptoProvider.AuthenticatedMessageType
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.availability.data.AvailabilityStore.BatchIdAndEpochNumber
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.{
  ProgrammableUnitTestContext,
  ProgrammableUnitTestEnv,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.{
  BftKeyId,
  BftNodeId,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.MessageAuthorizer
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.Availability
import com.digitalasset.canton.tracing.TraceContext
import org.scalatest.wordspec.AnyWordSpec
import org.slf4j.event.Level

import scala.collection.concurrent.TrieMap

class AvailabilityModuleMessageVerificationTest
    extends AnyWordSpec
    with BftSequencerBaseTest
    with AvailabilityModuleTestUtils {

  "The availability module" when {

    "it receives UnverifiedProtocolMessage" should {

      "drop it" when {
        "unauthorized" in {
          implicit val context
              : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
            new ProgrammableUnitTestContext
          val cryptoProvider = mock[CryptoProvider[ProgrammableUnitTestEnv]]
          val messageAuthorizer = mock[MessageAuthorizer]
          when(messageAuthorizer.isAuthorized(any[BftNodeId], any[BftKeyId])) thenReturn false
          val availability = createAndStartAvailability[ProgrammableUnitTestEnv](
            cryptoProvider = cryptoProvider,
            customMessageAuthorizer = Some(messageAuthorizer),
          )

          val underlyingMessage = mock[Availability.RemoteProtocolMessage]
          val signedMessage = underlyingMessage.fakeSign
          when(underlyingMessage.from) thenReturn Node0

          assertLogs(
            availability.receive(Availability.UnverifiedProtocolMessage(signedMessage, Node0)),
            (logEntry: LogEntry) => {
              logEntry.level shouldBe Level.INFO
              logEntry.message should include(
                "it cannot be verified in the currently known dissemination topology"
              )
            },
          )

          verify(messageAuthorizer).isAuthorized(
            Node0,
            FingerprintKeyId.toBftKeyId(TestSignatures.noSignature.authorizingLongTermKey),
          )

          context.runPipedMessages() shouldBe empty
        }
      }

      "verify it and if okay it should send the underlying message to self" in {
        implicit val context
            : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
          new ProgrammableUnitTestContext
        val cryptoProvider = mock[CryptoProvider[ProgrammableUnitTestEnv]]
        val availability = createAndStartAvailability[ProgrammableUnitTestEnv](
          cryptoProvider = cryptoProvider,
          otherNodes = Set(Node1),
          otherNodesCustomKeys = Map(
            Node1 -> FingerprintKeyId.toBftKeyId(TestSignatures.noSignature.authorizingLongTermKey)
          ),
        )

        val underlyingMessage = mock[Availability.RemoteProtocolMessage]
        when(underlyingMessage.from) thenReturn Node1

        val signedMessage = underlyingMessage.fakeSign

        when(
          cryptoProvider.verifySignedMessage(
            signedMessage,
            AuthenticatedMessageType.BftSignedAvailabilityMessage,
          )
        ) thenReturn (() => Either.unit)

        availability.receive(Availability.UnverifiedProtocolMessage(signedMessage, Node1))

        context.runPipedMessages() shouldBe Seq(underlyingMessage)
      }

      "verify it and if not okay it should drop it" in {
        implicit val context
            : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
          new ProgrammableUnitTestContext
        val cryptoProvider = mock[CryptoProvider[ProgrammableUnitTestEnv]]
        val availability = createAndStartAvailability[ProgrammableUnitTestEnv](
          cryptoProvider = cryptoProvider,
          otherNodes = Set(Node1),
          otherNodesCustomKeys = Map(
            Node1 -> FingerprintKeyId.toBftKeyId(TestSignatures.noSignature.authorizingLongTermKey)
          ),
        )

        val underlyingMessage = mock[Availability.RemoteProtocolMessage]
        val signedMessage = underlyingMessage.fakeSign
        val signatureCheckError = mock[SignatureCheckError]

        when(underlyingMessage.from) thenReturn Node1

        when(
          cryptoProvider.verifySignedMessage(
            signedMessage,
            AuthenticatedMessageType.BftSignedAvailabilityMessage,
          )
        ) thenReturn (() => Left(signatureCheckError))

        availability.receive(Availability.UnverifiedProtocolMessage(signedMessage, Node1))

        assertLogs(
          context.runPipedMessages() shouldBe Seq(Availability.NoOp),
          (logEntry: LogEntry) => {
            logEntry.level shouldBe Level.INFO
            logEntry.message should include("Skipping message since we can't verify signature")
          },
        )
      }

      "drop sender-mismatched requests before verification and accept matching requests" in {
        implicit val context
            : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
          new ProgrammableUnitTestContext
        val cryptoProvider = mock[CryptoProvider[ProgrammableUnitTestEnv]]
        val availabilityStore =
          spy(new FakeAvailabilityStore[ProgrammableUnitTestEnv](TrieMap(ABatchId -> ABatch)))
        val availability = createAndStartAvailability[ProgrammableUnitTestEnv](
          cryptoProvider = cryptoProvider,
          availabilityStore = availabilityStore,
          otherNodes = Set(Node1, Node2),
          otherNodesCustomKeys = Map(
            Node1 -> FingerprintKeyId.toBftKeyId(TestSignatures.noSignature.authorizingLongTermKey),
            Node2 -> FingerprintKeyId.toBftKeyId(TestSignatures.noSignature.authorizingLongTermKey),
          ),
        )

        val fetchRequest =
          Availability.RemoteOutputFetch.FetchRemoteBatchData.create(ABatchId, anEpochNumber, Node1)
        val signedMessage = fetchRequest.fakeSign

        when(
          cryptoProvider.verifySignedMessage(
            signedMessage,
            AuthenticatedMessageType.BftSignedAvailabilityMessage,
          )
        ) thenReturn (() => Either.unit)

        loggerFactory.assertLoggedWarningsAndErrorsSeq(
          availability.receive(
            Availability.UnverifiedProtocolMessage(signedMessage, sentBy = Node2)
          ),
          _.loneElement.warningMessage should include(
            s"Received a message from '$Node2' but it was signed by '$Node1', dropping it"
          ),
        )

        context.runPipedMessages() shouldBe empty
        verify(cryptoProvider, never).verifySignedMessage(
          any[
            com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.SignedMessage[
              Availability.RemoteProtocolMessage
            ]
          ],
          eqTo(AuthenticatedMessageType.BftSignedAvailabilityMessage),
        )(any[TraceContext], any[com.daml.metrics.api.MetricsContext])
        verify(availabilityStore, never).fetchBatches(any[Seq[BatchIdAndEpochNumber]])(
          any[TraceContext]
        )

        availability.receive(Availability.UnverifiedProtocolMessage(signedMessage, sentBy = Node1))
        context.runPipedMessagesAndReceiveOnModule(availability)

        verify(cryptoProvider, times(1)).verifySignedMessage(
          eqTo(signedMessage),
          eqTo(AuthenticatedMessageType.BftSignedAvailabilityMessage),
        )(any[TraceContext], any[com.daml.metrics.api.MetricsContext])
        verify(availabilityStore, times(1)).fetchBatches(
          eqTo(Seq(BatchIdAndEpochNumber(ABatchId, anEpochNumber)))
        )(any[TraceContext])
      }
    }
  }
}
