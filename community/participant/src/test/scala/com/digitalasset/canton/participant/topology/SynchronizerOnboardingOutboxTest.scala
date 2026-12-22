// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.topology

import cats.data.EitherT
import com.digitalasset.canton.common.sequencer.SequencerConnectClient
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.config.TopologyConfig
import com.digitalasset.canton.crypto.provider.symbolic.SymbolicCrypto
import com.digitalasset.canton.crypto.{SigningKeyUsage, SynchronizerCrypto}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.NamedLoggerFactory
import com.digitalasset.canton.participant.synchronizer.SynchronizerRegistryError
import com.digitalasset.canton.sequencing.protocol.HandshakeRequest
import com.digitalasset.canton.topology.store.TopologyStoreId
import com.digitalasset.canton.topology.store.memory.InMemoryTopologyStore
import com.digitalasset.canton.topology.transaction.*
import com.digitalasset.canton.topology.transaction.DelegationRestriction.CanSignAllMappings
import com.digitalasset.canton.topology.transaction.SignedTopologyTransaction.GenericSignedTopologyTransaction
import com.digitalasset.canton.topology.{
  DefaultTestIdentities,
  Member,
  Namespace,
  ParticipantId,
  PartyId,
  UniqueIdentifier,
}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.{BaseTest, FailOnShutdown, HasExecutionContext, SynchronizerAlias}
import com.digitalasset.nonempty.NonEmpty
import org.scalatest.wordspec.AsyncWordSpec

import java.util.concurrent.atomic.AtomicReference

final class SynchronizerOnboardingOutboxTest
    extends AsyncWordSpec
    with BaseTest
    with HasExecutionContext
    with FailOnShutdown {

  private lazy val crypto =
    SymbolicCrypto.create(testedReleaseProtocolVersion, timeouts, loggerFactory)
  private lazy val defaultSynchronizerCrypto =
    SynchronizerCrypto(crypto, defaultStaticSynchronizerParameters)

  private lazy val namespaceKey =
    crypto.generateSymbolicSigningKey(usage = SigningKeyUsage.NamespaceOnly)
  private lazy val namespace = Namespace(namespaceKey.id)
  private lazy val participant =
    ParticipantId(UniqueIdentifier.tryCreate("onboarding", namespace))
  private lazy val signingKey =
    crypto.generateSymbolicSigningKey(usage = SigningKeyUsage.ProtocolOnly)
  private lazy val encryptionKey = crypto.generateSymbolicEncryptionKey()

  private lazy val synchronizer = SynchronizerAlias.tryCreate("da")

  private def sign(mapping: TopologyMapping): GenericSignedTopologyTransaction =
    SignedTopologyTransaction
      .signAndCreate(
        TopologyTransaction.tryCreate(
          TopologyChangeOp.Replace,
          serial = PositiveInt.one,
          mapping,
          testedProtocolVersion,
        ),
        signingKeys = NonEmpty(Set, namespaceKey.fingerprint),
        isProposal = false,
        crypto.privateCrypto,
        testedProtocolVersion,
      )
      .value
      .futureValueUS
      .valueOrFail("failed to sign onboarding transaction")

  private lazy val nsdMapping =
    NamespaceDelegation.tryCreate(namespace, namespaceKey, CanSignAllMappings)
  private lazy val otkMapping =
    OwnerToKeyMapping.tryCreate(participant, NonEmpty(Seq, signingKey, encryptionKey))
  private lazy val stcMapping =
    SynchronizerTrustCertificate(participant, DefaultTestIdentities.synchronizerId, Set.empty)

  private lazy val namespaceDelegation = sign(nsdMapping)
  private lazy val ownerToKeyMapping = sign(otkMapping)
  private lazy val trustCertificate = sign(stcMapping)

  private def mkStore() = new InMemoryTopologyStore(
    TopologyStoreId.AuthorizedStore,
    predecessor = None,
    testedProtocolVersion,
    loggerFactory.append("store", "Authorized"),
    timeouts,
  )

  private def onboard(
      provided: Seq[GenericSignedTopologyTransaction]
  ): (Either[SynchronizerRegistryError, Boolean], RecordingSequencerConnectClient) = {
    val connectClient = new RecordingSequencerConnectClient
    val result = SynchronizerOnboardingOutbox
      .initiateOnboarding(
        synchronizer,
        DefaultTestIdentities.physicalSynchronizerId,
        participant,
        connectClient,
        mkStore(),
        TopologyConfig(),
        timeouts,
        loggerFactory,
        defaultSynchronizerCrypto,
        NonEmpty.from(provided),
      )
      .value
      .futureValueUS
    (result, connectClient)
  }

  "SynchronizerOnboardingOutbox" should {
    "dispatch provided onboarding transactions as-is" in {
      val provided = Seq(namespaceDelegation, ownerToKeyMapping, trustCertificate)
      val (result, client) = onboard(provided)
      result.valueOrFail("onboarding failed") shouldBe true
      client.recorded.get() shouldBe Some(provided)
    }

    "reject provided onboarding transactions with an unexpected mapping" in {
      val partyToParticipant = sign(
        PartyToParticipant.tryCreate(
          PartyId(UniqueIdentifier.tryCreate("alice", namespace)),
          PositiveInt.one,
          Seq.empty,
        )
      )
      val (result, client) =
        onboard(Seq(namespaceDelegation, ownerToKeyMapping, trustCertificate, partyToParticipant))
      result.left.value.cause should include("unexpected mappings")
      client.recorded.get() shouldBe None
    }

    "reject provided onboarding transactions missing the encryption key" in {
      val otkWithoutEncryptionKey =
        sign(OwnerToKeyMapping.tryCreate(participant, NonEmpty(Seq, signingKey)))
      val (result, client) =
        onboard(Seq(namespaceDelegation, otkWithoutEncryptionKey, trustCertificate))
      result.left.value.cause should include("encryption key")
      client.recorded.get() shouldBe None
    }

    "reject provided onboarding transactions without an owner-to-key mapping" in {
      val (result, client) = onboard(Seq(namespaceDelegation, trustCertificate))
      result.left.value.cause should include("exactly one owner-to-key mapping")
      client.recorded.get() shouldBe None
    }

    "reject provided onboarding transactions with several owner-to-key mappings" in {
      val (result, client) =
        onboard(Seq(namespaceDelegation, ownerToKeyMapping, ownerToKeyMapping, trustCertificate))
      result.left.value.cause should include("exactly one owner-to-key mapping")
      client.recorded.get() shouldBe None
    }

    "order provided onboarding transactions before dispatching them" in {
      val provided = Seq(namespaceDelegation, ownerToKeyMapping, trustCertificate)
      val (result, client) = onboard(provided.reverse)
      result.valueOrFail("onboarding failed") shouldBe true
      client.recorded.get() shouldBe Some(provided)
    }
  }

  private class RecordingSequencerConnectClient extends SequencerConnectClient {
    override protected def loggerFactory: NamedLoggerFactory =
      SynchronizerOnboardingOutboxTest.this.loggerFactory

    val recorded: AtomicReference[Option[Seq[GenericSignedTopologyTransaction]]] =
      new AtomicReference(None)

    override def registerOnboardingTopologyTransactions(
        member: Member,
        topologyTransactions: Seq[GenericSignedTopologyTransaction],
    )(implicit
        traceContext: TraceContext
    ): EitherT[FutureUnlessShutdown, SequencerConnectClient.Error, Unit] = {
      recorded.set(Some(topologyTransactions))
      EitherT.rightT(())
    }

    override def getSynchronizerClientBootstrapInfo()(implicit traceContext: TraceContext) = ???
    override def getSynchronizerParameters()(implicit traceContext: TraceContext) = ???
    override def handshake(request: HandshakeRequest, dontWarnOnDeprecatedPV: Boolean)(implicit
        traceContext: TraceContext
    ) = ???
    override def isActive(waitForActive: Boolean)(implicit traceContext: TraceContext) = ???
    override def close(): Unit = ()
  }
}
