// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol.decrypter

import cats.data.EitherT
import cats.syntax.either.*
import com.digitalasset.canton.BaseTest.defaultStaticSynchronizerParametersWith
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveNumeric}
import com.digitalasset.canton.config.{
  CacheConfig,
  CachingConfigs,
  CryptoConfig,
  LoggingConfig,
  SessionEncryptionKeyCacheConfig,
}
import com.digitalasset.canton.crypto.provider.jce.JceCrypto
import com.digitalasset.canton.crypto.provider.symbolic.SymbolicPureCrypto
import com.digitalasset.canton.crypto.signer.SyncCryptoSigner.SigningTimestampOverrides
import com.digitalasset.canton.crypto.store.memory.{
  InMemoryCryptoPrivateStore,
  InMemoryCryptoPublicStore,
}
import com.digitalasset.canton.crypto.{TestSignatures, *}
import com.digitalasset.canton.data.*
import com.digitalasset.canton.data.ViewType.TransactionViewType
import com.digitalasset.canton.ledger.participant.state.SubmitterInfo
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.LogEntry
import com.digitalasset.canton.metrics.{CommonMockMetrics, TransactionViewMetrics}
import com.digitalasset.canton.participant.protocol.ProcessingSteps.DecryptedViews
import com.digitalasset.canton.participant.protocol.submission.TransactionTreeFactory.{
  ContractInstanceOfId,
  TransactionTreeConversionError,
}
import com.digitalasset.canton.participant.protocol.submission.{
  EncryptedViewMessageFactory,
  SeedGenerator,
  TransactionConfirmationRequestFactory,
  TransactionTreeFactory,
}
import com.digitalasset.canton.participant.sync.SyncServiceError.SyncServiceAlarm
import com.digitalasset.canton.protocol.*
import com.digitalasset.canton.protocol.ExampleTransactionFactory.*
import com.digitalasset.canton.protocol.SynchronizerParameters.{MaxRequestSize, WithValidity}
import com.digitalasset.canton.protocol.WellFormedTransaction.{
  WithAbsoluteSuffixes,
  WithoutSuffixes,
}
import com.digitalasset.canton.protocol.messages.{
  EncryptedViewMessage,
  EncryptedViewMessageError,
  TransactionConfirmationRequest,
}
import com.digitalasset.canton.sequencing.protocol.*
import com.digitalasset.canton.store.{
  SessionKeyStoreWithInMemoryCache,
  SessionKeyStoreWithNoEviction,
}
import com.digitalasset.canton.topology.client.TopologySnapshot
import com.digitalasset.canton.topology.transaction.ParticipantAttributes
import com.digitalasset.canton.topology.transaction.ParticipantPermission.{Observation, Submission}
import com.digitalasset.canton.topology.{ParticipantId, TestingIdentityFactory, TestingTopology}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.canton.{
  BaseTestWordSpec,
  HasExecutionContext,
  LfPartyId,
  ProtocolVersionChecksAnyWordSpec,
  WorkflowId,
}
import com.digitalasset.nonempty.{NonEmpty, NonEmptyUtil}
import org.scalatest.Assertion

import java.util.UUID

trait ViewMessageDecrypterTest
    extends BaseTestWordSpec
    with HasExecutionContext
    with ProtocolVersionChecksAnyWordSpec {

  protected val nonInformeeKeyAlarm: String =
    "Randomness map contains entries that no informee participant decrypts"

  /** The active participants hosting the given informees. The view randomness must be encrypted for
    * (a key of) each of them, as the decrypter checks this from PV`transparency`+.
    */
  protected def informeeParticipantsOf(
      informees: Set[LfPartyId],
      snapshot: SynchronizerSnapshotSyncCryptoApi,
  ): Seq[ParticipantId] =
    snapshot.ipsSnapshot
      .activeParticipantsOfAll(informees.toList)
      .valueOrFail("informees without active participants")
      .futureValueUS
      .toSeq

  protected class Env(
      interceptEncryptedViewKeys: Seq[AsymmetricEncrypted[SecureRandomness]] => Seq[
        AsymmetricEncrypted[SecureRandomness]
      ] = identity,
      interceptSubviewKeyRandomness: Seq[Seq[SecureRandomness]] => Seq[Seq[SecureRandomness]] =
        identity,
      interceptEncryptedViewMessages: Seq[
        EncryptedViewMessage[TransactionViewType.type]
      ] => Seq[
        EncryptedViewMessage[TransactionViewType.type]
      ] = identity,
      interceptFullTree: Seq[FullTransactionViewTree] => Seq[FullTransactionViewTree] = identity,
      enableTransparency: Boolean,
      maxRequestSizeForDecryption: Option[MaxRequestSize] = None,
  ) {

    val participantId: ParticipantId = ParticipantId("participant")

    val jceCrypto: Crypto = {
      val config = CryptoConfig()
      JceCrypto
        .create(
          config,
          CryptoSchemes.tryFromConfig(config),
          SessionEncryptionKeyCacheConfig(),
          CacheConfig(PositiveNumeric.tryCreate(1)),
          new InMemoryCryptoPrivateStore(testedReleaseProtocolVersion, loggerFactory),
          new InMemoryCryptoPublicStore(loggerFactory),
          CommonMockMetrics.cryptoMetrics,
          timeouts,
          loggerFactory,
        )
        .value
    }

    private val pureCrypto: CryptoPureApi = jceCrypto.pureCrypto

    // `participantId` co-hosts all parties of the example transactions, so that it is an informee
    // participant for all these parties. This way we effectively retrieve the encryption
    // public key for all parties to use for the transparency checks.
    private val topologyMap = Map(
      participantId -> Map(
        submitter -> Submission,
        signatory -> Submission,
        signatoryReplica -> Submission,
        observer -> Observation,
        extra -> Observation,
      ),
      submittingParticipant -> Map(submitter -> Submission),
      signatoryParticipant -> Map(signatory -> Submission, signatoryReplica -> Submission),
      observerParticipant -> Map(observer -> Observation),
      extraParticipant -> Map(extra -> Observation),
    )

    private val decryptionTimestamp: CantonTimestamp = CantonTimestamp.Epoch.plusSeconds(1)

    private val psid = new ExampleTransactionFactory()().psid

    private val identityFactory: TestingIdentityFactory = {
      val defaultParameters = DynamicSynchronizerParameters.defaultValues(testedProtocolVersion)
      // The snapshot at the epoch encrypts, and the snapshot at `decryptionTimestamp` decrypts
      val parameters = maxRequestSizeForDecryption.fold(
        List(WithValidity(CantonTimestamp.MinValue, None, defaultParameters))
      )(maxRequestSize =>
        List(
          WithValidity(CantonTimestamp.MinValue, Some(CantonTimestamp.Epoch), defaultParameters),
          WithValidity(
            CantonTimestamp.Epoch,
            None,
            defaultParameters.tryUpdate(maxRequestSize = maxRequestSize),
          ),
        )
      )
      new TestingIdentityFactory(
        TestingTopology(participants = Map(participantId -> ParticipantAttributes(Submission)))
          .withSynchronizers(psid)
          .withReversedTopology(topologyMap),
        jceCrypto,
        loggerFactory,
        parameters,
        staticSynchronizerParameters = defaultStaticSynchronizerParametersWith(
          enableTransparencyChecks = enableTransparency
        ),
      )
    }

    val snapshot: SynchronizerSnapshotSyncCryptoApi =
      identityFactory
        .forOwnerAndSynchronizer(participantId, psid)
        .currentSnapshotApproximation
        .futureValueUS

    lazy val decryptionSnapshot: SynchronizerSnapshotSyncCryptoApi =
      if (maxRequestSizeForDecryption.isEmpty) snapshot
      else
        identityFactory
          .forOwnerAndSynchronizer(participantId, psid)
          .snapshot(decryptionTimestamp)
          .futureValueUS

    val parent: Int = 0
    val child: Int = 1
    val allViewIndices: Seq[Int] = Seq(parent, child)

    private val fullTree: Seq[FullTransactionViewTree] = {
      val exampleTransactionFactory: ExampleTransactionFactory = new ExampleTransactionFactory(
        pureCrypto
      )()

      val fullTree =
        exampleTransactionFactory.MultipleRootsAndSimpleViewNesting.transactionViewTrees.drop(1)
      fullTree(parent).subviewHashes.loneElement shouldBe fullTree(child).viewHash

      interceptFullTree(fullTree)
    }

    private def mkRandomness(): SecureRandomness =
      pureCrypto.generateSecureRandomness(pureCrypto.defaultSymmetricKeyScheme.keySizeInBytes)

    val randomness: Seq[SecureRandomness] = Seq(mkRandomness(), mkRandomness())
    private val subviewKeyRandomness: Seq[Seq[SecureRandomness]] = interceptSubviewKeyRandomness(
      Seq(Seq(randomness(child)), Seq.empty)
    )

    private def mkViewKeyData(
        viewKeyRandomness: SecureRandomness,
        informees: Set[LfPartyId],
    ): (SymmetricKey, Seq[AsymmetricEncrypted[SecureRandomness]]) = {
      val viewKey: SymmetricKey = pureCrypto.createSymmetricKey(viewKeyRandomness).value
      val encryptedByParticipant =
        snapshot
          .encryptFor(
            viewKeyRandomness,
            informeeParticipantsOf(informees, snapshot),
            deterministicEncryption = enableTransparency,
          )
          .futureValueUS
          .value
      val encryptedViewKeys: Seq[AsymmetricEncrypted[SecureRandomness]] =
        encryptedByParticipant.get(participantId).toList ++
          (encryptedByParticipant - participantId).values
      val modifiedEncryptedViewKeys = interceptEncryptedViewKeys(encryptedViewKeys)
      (viewKey, modifiedEncryptedViewKeys)
    }

    val defaultSynchronizerLimits: SynchronizerLimits =
      testedSynchronizerLimits

    val viewKeyData: Seq[(SymmetricKey, Seq[AsymmetricEncrypted[SecureRandomness]])] =
      randomness.zipWithIndex.map { case (viewRandomness, i) =>
        mkViewKeyData(viewRandomness, fullTree(i).informees)
      }

    var lightTree: Seq[LightTransactionViewTree] = Seq.empty

    val encryptedViewMessage: Seq[EncryptedViewMessage[TransactionViewType.type]] =
      interceptEncryptedViewMessages(
        if (testedProtocolVersion < ProtocolVersion.transparencyAndCiphertextId) {
          val (tree, encryptedTree) =
            allViewIndices.map { i =>
              val ltv = LightTransactionViewTree
                .fromTransactionViewTreeUsingViewHashReference(
                  fullTree(i),
                  subviewKeyRandomness(i),
                  testedProtocolVersion,
                )
                .value
              val encryptedLtv = EncryptedViewMessageFactory
                .encryptView(TransactionViewType)(
                  ltv,
                  viewKeyData(i),
                  TestSignatures.noSignature,
                  snapshot,
                  testedProtocolVersion,
                )
                .futureValueUS
                .value
              (ltv, encryptedLtv)
            }.unzip

          // Update the light tree
          lightTree = tree

          encryptedTree
        } else {
          val childLvt = LightTransactionViewTree
            .fromTransactionViewTreeUsingCiphertextIdReference(
              fullTree(child),
              subviewKeyRandomness(child),
              Map.empty,
              testedProtocolVersion,
            )
            .valueOrFail("Failed to create light transaction view tree for child view")
          val childEnc = EncryptedViewMessageFactory
            .encryptView(TransactionViewType)(
              childLvt,
              viewKeyData(child),
              TestSignatures.noSignature,
              snapshot,
              testedProtocolVersion,
            )
            .futureValueUS
            .value

          val ciphertextId = childEnc.computeCiphertextId(pureCrypto, testedProtocolVersion)

          val parentLvt = LightTransactionViewTree
            .fromTransactionViewTreeUsingCiphertextIdReference(
              fullTree(parent),
              subviewKeyRandomness(parent),
              Map(
                fullTree(child).viewHash -> ByCiphertextId(ciphertextId, NonNegativeInt.zero)
              ),
              testedProtocolVersion,
            )
            .valueOrFail("Failed to create light transaction view tree for child view")

          // Update the light tree to reflect the new parent-child transactions views that are linked
          // by the ciphertext ID instead of the view hash.
          lightTree = Seq(parentLvt, childLvt)

          val parentEnc = EncryptedViewMessageFactory
            .encryptView(TransactionViewType)(
              parentLvt,
              viewKeyData(parent),
              TestSignatures.noSignature,
              snapshot,
              testedProtocolVersion,
            )
            .futureValueUS
            .value

          Seq(parentEnc, childEnc)
        }
      )

    val recipients: Recipients = Recipients.cc(participantId)
    val allEnvelopes: NonEmpty[Seq[OpenEnvelope[EncryptedViewMessage[TransactionViewType.type]]]] =
      NonEmpty
        .from(encryptedViewMessage.map(OpenEnvelope(_, recipients)(testedProtocolVersion)))
        .value
    val onlyChildEnvelopes
        : NonEmpty[Seq[OpenEnvelope[EncryptedViewMessage[TransactionViewType.type]]]] =
      NonEmpty(Seq, allEnvelopes(child))

    val decrypter: ViewMessageDecrypter = ViewMessageDecrypter(
      participantId,
      new SessionKeyStoreWithNoEviction(),
      withTransparencyChecks = enableTransparency,
      testedProtocolVersion,
      futureSupervisor,
      loggerFactory,
    )

    def checkDecryptedViews(
        decryptedViews: DecryptedViews[LightTransactionViewTree],
        nbrViews: Long = allViewIndices.size.toLong,
    ): Assertion =
      inside(decryptedViews) { case DecryptedViews(views, decryptionErrors) =>
        views.foreach { decryptedView =>
          lightTree should contain(decryptedView.view.unwrap)
          decryptedView.view.recipients shouldBe recipients
          encryptedViewMessage.map(_.submittingParticipantSignature) should contain(
            decryptedView.signatureO
          )
        }
        views should have size nbrViews
        decryptionErrors shouldBe empty
      }

    /** Dataset used for a scenario with multiple messages per envelope.
      *
      * Uses the envelopes from the actual envelopes from the confirmation request
      */
    object MultipleMessagesPerEnvelope {

      private val randomOps: RandomOps = new SymbolicPureCrypto()

      private val transactionUuid: UUID = new UUID(10L, 20L)

      private val seedGenerator: SeedGenerator =
        new SeedGenerator(randomOps) {
          override def generateUuid(): UUID = transactionUuid
        }

      private val ledgerTime: CantonTimestamp = CantonTimestamp.Epoch

      private val transactionFactory: ExampleTransactionFactory =
        new ExampleTransactionFactory()(ledgerTime = ledgerTime)

      private def confirmationRequestFactory(
          transactionTreeFactoryResult: Either[TransactionTreeConversionError, GenTransactionTree]
      ): TransactionConfirmationRequestFactory = {

        val transactionTreeFactory: TransactionTreeFactory = new TransactionTreeFactory {
          override def cantonContractIdVersion: CantonContractIdVersion =
            transactionFactory.cantonContractIdVersion

          override def createTransactionTree(
              transaction: WellFormedTransaction[WithoutSuffixes],
              submitterInfo: SubmitterInfo,
              _workflowId: Option[WorkflowId],
              _mediator: MediatorGroupRecipient,
              transactionSeed: SaltSeed,
              transactionUuid: UUID,
              _topologySnapshot: TopologySnapshot,
              _contractOfId: ContractInstanceOfId,
              _maxSequencingTime: CantonTimestamp,
              validatePackageVettings: Boolean,
              _protocolLimits: TransactionProtocolLimits,
          )(implicit
              traceContext: TraceContext
          ): EitherT[FutureUnlessShutdown, TransactionTreeConversionError, GenTransactionTree] =
            transactionTreeFactoryResult.toEitherT

          override def reconstruct(
              subaction: WellFormedTransaction[WithoutSuffixes],
              rootPosition: ViewPosition,
              mediator: MediatorGroupRecipient,
              submittingParticipantO: Option[ParticipantId],
              salts: Iterable[Salt],
              transactionUuid: UUID,
              topologySnapshot: TopologySnapshot,
              contractOfId: ContractInstanceOfId,
              _rbContext: RollbackScope,
              _absolutizer: ContractIdAbsolutizer,
          )(implicit traceContext: TraceContext): EitherT[
            FutureUnlessShutdown,
            TransactionTreeConversionError,
            (TransactionView, WellFormedTransaction[WithAbsoluteSuffixes]),
          ] = ???

          override def saltsFromView(view: TransactionView): Iterable[Salt] = ???

          override def metrics: TransactionViewMetrics = CommonMockMetrics.transactionViewMetrics
        }

        // we force view requests to be handled sequentially, which makes results deterministic and easier to compare
        // in the end.
        new TransactionConfirmationRequestFactory(
          submittingParticipant,
          LoggingConfig(),
          loggerFactory,
          parallel = false,
        )(
          transactionTreeFactory,
          seedGenerator,
        )(executorService)
      }

      val exampleTransactionFactory: ExampleTransactionFactory = new ExampleTransactionFactory(
        pureCrypto
      )()

      val example = exampleTransactionFactory.ViewInterleavings
      private val factory = confirmationRequestFactory(Right(example.transactionTree))

      private val sessionKeyStore = new SessionKeyStoreWithInMemoryCache(
        SessionEncryptionKeyCacheConfig(),
        CachingConfigs.defaultTransparencyCheckCache,
        timeouts,
        loggerFactory,
      )

      private val maxSequencingTime: CantonTimestamp = ledgerTime.plusSeconds(10)

      val confirmationRequest: TransactionConfirmationRequest = factory
        .createConfirmationRequest(
          transactionTree = example.transactionTree,
          cryptoSnapshot = snapshot,
          signingTimestampOverrides = Some(
            SigningTimestampOverrides(
              wallClock.now,
              Some(maxSequencingTime),
            )
          ),
          sessionKeyStore = sessionKeyStore,
          protocolVersion = testedProtocolVersion,
        )
        .futureValueUS
        .value

      val decrypterForObserver: ViewMessageDecrypter = ViewMessageDecrypter(
        observerParticipant,
        sessionKeyStore,
        withTransparencyChecks = false,
        testedProtocolVersion,
        futureSupervisor,
        loggerFactory,
      )
    }
  }

  protected def decryptRandomnessErrMessage(viewHashes: Seq[ViewHash]): String

  def viewMessageDecrypterTest(enableTransparency: Boolean): Unit = {
    "successfully decrypt all view messages from envelopes with multiple views" in {
      val env = new Env(enableTransparency = enableTransparency)
      import env.*

      import MultipleMessagesPerEnvelope.{confirmationRequest, decrypterForObserver, example}

      val envelopes = confirmationRequest.viewEnvelopes.filter(
        _.recipients.allRecipients.contains(MemberRecipient(observerParticipant))
      )

      envelopes.length shouldBe 2

      val decryptionResult = decrypterForObserver
        .decryptViews(
          NonEmptyUtil.fromUnsafe(envelopes),
          snapshot,
          defaultSynchronizerLimits,
        )
        .futureValueUS
        .value

      decryptionResult.decryptionErrors shouldBe empty
      decryptionResult.views.length shouldBe 4

      val decryptedViewGenTrees = decryptionResult.views.map(_.view.unwrap.tree)

      decryptedViewGenTrees should contain theSameElementsAs Seq(
        example.transactionViewTree0.tree,
        example.transactionViewTree100.tree,
        example.transactionViewTree110.tree,
        example.transactionViewTree2.tree,
      )
    }

    "fail to decrypt a view message that decompresses beyond its declared size" onlyRunWithOrGreaterThan ProtocolVersion.declaredViewDecompressedSize in {
      val env = new Env(
        interceptEncryptedViewMessages = _.map(message =>
          message.copy(declaredDecompressedSize =
            NonNegativeInt.tryCreate(message.declaredDecompressedSize.unwrap - 1)
          )
        ),
        enableTransparency = enableTransparency,
      )
      import env.*

      val decryptedViews = decrypter
        .decryptViews(onlyChildEnvelopes, snapshot, defaultSynchronizerLimits)
        .futureValueUS
        .value

      decryptedViews.views shouldBe empty
      decryptedViews.decryptionErrors.loneElement shouldBe a[
        EncryptedViewMessageError.SymmetricDecryptError
      ]
    }

    "decompress a view message up to maxRequestSize if it declares a larger size" onlyRunWithOrGreaterThan ProtocolVersion.declaredViewDecompressedSize in {
      val childSize = new Env(enableTransparency = enableTransparency)
        .encryptedViewMessage(1)
        .declaredDecompressedSize
        .unwrap
      val env = new Env(
        interceptEncryptedViewMessages =
          _.map(_.copy(declaredDecompressedSize = NonNegativeInt.maxValue)),
        maxRequestSizeForDecryption = Some(MaxRequestSize(NonNegativeInt.tryCreate(childSize / 2))),
        enableTransparency = enableTransparency,
      )
      import env.*

      val decryptedViews = decrypter
        .decryptViews(onlyChildEnvelopes, decryptionSnapshot, defaultSynchronizerLimits)
        .futureValueUS
        .value

      decryptedViews.views shouldBe empty
      decryptedViews.decryptionErrors.loneElement shouldBe a[
        EncryptedViewMessageError.SymmetricDecryptError
      ]
    }

    "successfully decrypt all view messages" in {

      val env = new Env(enableTransparency = enableTransparency)
      import env.*

      val decryptedViews = decrypter
        .decryptViews(allEnvelopes, snapshot, defaultSynchronizerLimits)
        .futureValueUS
        .value

      env.checkDecryptedViews(decryptedViews)
    }

    "successfully decrypt with duplicated valid encrypted randomness entries" in {
      val env = new Env(
        interceptEncryptedViewKeys = viewKeys => viewKeys :+ viewKeys.head,
        enableTransparency = enableTransparency,
      )
      import env.*

      // The duplicate entry is for a participant that already has an entry, so it is ignored. The V2
      // decrypter raises an alarm for it, the V1 decrypter does not.
      val decryptedViews = loggerFactory.assertLoggedWarningsAndErrorsSeq(
        decrypter
          .decryptViews(onlyChildEnvelopes, snapshot, defaultSynchronizerLimits)
          .futureValueUS
          .valueOrFail("failed transaction"),
        LogEntry.assertLogSeq(
          mustContainWithClue = Seq.empty,
          mayContain = Seq(
            _.shouldBeCantonError(SyncServiceAlarm, _ should include(nonInformeeKeyAlarm))
          ),
        ),
      )

      checkDecryptedViews(decryptedViews, nbrViews = 1L)
    }

    // Note: If the private key is missing, the participant needs to crash to avoid a ledger fork.
    // The operator needs to upload the missing key and reconnect to the synchronizer.
    "crash on missing private keys" in {
      val env = new Env(enableTransparency = enableTransparency)
      import env.*

      val (_, encryptedViewKeys) = viewKeyData(child)
      // Remove the private key from the store
      val fingerprint = encryptedViewKeys.head.encryptedFor
      jceCrypto.cryptoPrivateStore
        .existsPrivateKey(fingerprint, KeyPurpose.Encryption)
        .futureValueUS shouldBe Right(true)
      jceCrypto.cryptoPrivateStore.removePrivateKey(fingerprint).futureValueUS.value

      loggerFactory
        .assertInternalErrorAsyncUS[IllegalArgumentException](
          decrypter.decryptViews(onlyChildEnvelopes, snapshot, defaultSynchronizerLimits).value,
          _.getMessage shouldBe
            decryptRandomnessErrMessage(encryptedViewMessage(child).viewHashes) +
            " PrivateKeyStoreVerificationError(FailedToReadKey" +
            s"(keyId = $fingerprint, reason = matching private key does not exist))",
        )
        .futureValueUS
    }
  }
}
