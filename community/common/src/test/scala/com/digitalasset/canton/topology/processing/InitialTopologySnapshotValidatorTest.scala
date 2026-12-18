// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.topology.processing

import com.digitalasset.canton.config.CantonRequireTypes.String300
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.config.{BatchAggregatorConfig, TestBatchingConfig, TopologyConfig}
import com.digitalasset.canton.crypto.{SigningKeyUsage, SynchronizerCryptoPureApi}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.protocol.StaticSynchronizerParameters
import com.digitalasset.canton.store.db.{DbTest, PostgresTest}
import com.digitalasset.canton.topology.PhysicalSynchronizerId
import com.digitalasset.canton.topology.store.db.DbTopologyStoreHelper
import com.digitalasset.canton.topology.store.memory.InMemoryTopologyStore
import com.digitalasset.canton.topology.store.{
  StoredTopologyTransaction,
  StoredTopologyTransactions,
  TopologyStore,
  TopologyStoreId,
}
import com.digitalasset.canton.topology.transaction.DelegationRestriction.CanSignAllButNamespaceDelegations
import com.digitalasset.canton.topology.transaction.SignedTopologyTransaction.GenericSignedTopologyTransaction
import com.digitalasset.canton.topology.transaction.{
  DecentralizedNamespaceDefinition,
  HostingParticipant,
  NamespaceDelegation,
  ParticipantPermission,
  PartyToParticipant,
  SignedTopologyTransaction,
  TopologyChangeOp,
  TopologyTransaction,
}
import com.digitalasset.canton.validation.{ProtoValidation, ValidationParam}
import com.digitalasset.canton.version.{HasTestCloseContext, ProtocolVersion}
import com.digitalasset.canton.{FailOnShutdown, HasActorSystem}
import com.digitalasset.nonempty.NonEmpty

abstract class InitialTopologySnapshotValidatorTest
    extends TopologyTransactionHandlingBase
    with HasActorSystem
    with FailOnShutdown
    with HasTestCloseContext {

  import Factory.*

  protected def mkDefault(
      validateInitialTopologySnapshot: Boolean = true
  ): (InitialTopologySnapshotValidator, TopologyStore[TopologyStoreId.SynchronizerStore]) = mk(
    mkStore(
      Factory.physicalSynchronizerId1a,
      "initial-validation",
    ),
    validateInitialTopologySnapshot = validateInitialTopologySnapshot,
  )

  protected def mk(
      store: TopologyStore[TopologyStoreId.SynchronizerStore],
      validateInitialTopologySnapshot: Boolean = true,
      maxTopologyUpdateBatchSize: PositiveInt = TestBatchingConfig().maxTopologyUpdateBatchSize,
      namespaceDelegationLimit: ValidationParam[PositiveInt] =
        NamespaceDelegation.maxDelegationsPerNamespace,
  ): (InitialTopologySnapshotValidator, TopologyStore[TopologyStoreId.SynchronizerStore]) = {

    val validator = new InitialTopologySnapshotValidator(
      new SynchronizerCryptoPureApi(defaultStaticSynchronizerParameters, crypto),
      store,
      TestBatchingConfig().copy(
        topologyCacheAggregator = BatchAggregatorConfig.defaultsForTesting,
        maxTopologyUpdateBatchSize = maxTopologyUpdateBatchSize,
      ),
      TopologyConfig.forTesting
        .copy(validateInitialTopologySnapshot = validateInitialTopologySnapshot),
      staticSynchronizerParameters = Some(defaultStaticSynchronizerParameters),
      timeouts,
      futureSupervisor = futureSupervisor,
      loggerFactory,
      namespaceDelegationLimit,
    )
    (validator, store)
  }

  "processing the initial topology snapshot" should {
    "successfully process the genesis state at topology initialization time" in {

      val timestampForInit = SignedTopologyTransaction.InitialTopologySequencingTime
      val genesisState = StoredTopologyTransactions(
        List(
          // transaction -> expireImmediately
          ns1k1_k1 -> false,
          dmp1_k1 -> false,
          ns2k2_k2 -> false,
          ns3k3_k3 -> false,
          ns1k2_k1 -> false,
          ns3k3_k3 -> false, // check that duplicates are properly processed
          dnd_proposal_k1 -> true,
          dnd_proposal_k2 -> true,
          okm1bk5k1E_k1 -> false,
          dtcp1_k1 -> false,
          dnd_proposal_k3
            .copy(isProposal = false)
            .addSignatures(dnd_proposal_k1.signatures)
            .addSignatures(dnd_proposal_k2.signatures)
            -> false,
        ).map { case (tx, expireImmediately) =>
          StoredTopologyTransaction(
            SequencedTime(timestampForInit),
            EffectiveTime(timestampForInit),
            validUntil = Option.when(expireImmediately)(EffectiveTime(timestampForInit)),
            tx,
            None,
          )
        }
      )
      val (validator, store) = mkDefault()

      val result = validator.validateAndApplyInitialTopologySnapshot(genesisState).futureValueUS
      result shouldBe Right(())
      val stateAfterInitialization = fetch(store, timestampForInit.immediateSuccessor)
      validate(stateAfterInitialization, genesisState.result.map(_.transaction))
    }

    "store the same state with and without validation" in {
      val timestampForInit = SignedTopologyTransaction.InitialTopologySequencingTime
      // more transactions with the same effective time than fit into one batch
      val genesisState = StoredTopologyTransactions(
        List(ns1k1_k1, dmp1_k1, ns2k2_k2, ns3k3_k3, ns1k2_k1, okm1bk5k1E_k1, dtcp1_k1).map(tx =>
          StoredTopologyTransaction(
            SequencedTime(timestampForInit),
            EffectiveTime(timestampForInit),
            validUntil = None,
            tx,
            None,
          )
        )
      )
      def importAndHash(synchronizerId: PhysicalSynchronizerId, validate: Boolean) = {
        val (validator, store) = mk(
          mkStore(synchronizerId, s"validate-$validate"),
          validateInitialTopologySnapshot = validate,
          maxTopologyUpdateBatchSize = PositiveInt.two,
        )
        val result = validator.validateAndApplyInitialTopologySnapshot(genesisState).futureValueUS
        result shouldBe Right(())
        store.findEssentialStateHashAtSequencedTime(SequencedTime.MaxValue).futureValueUS
      }

      importAndHash(Factory.physicalSynchronizerId1a, validate = true) shouldBe
        importAndHash(Factory.physicalSynchronizerId1, validate = false)
    }

    "successfully process the genesis state at topology initialization time ignoring missing signatures of signing keys" in {

      val timestampForInit = SignedTopologyTransaction.InitialTopologySequencingTime
      val genesisState = StoredTopologyTransactions(
        List(
          ns1k1_k1,
          dmp1_k1,
          ns2k2_k2,
          ns3k3_k3,
          ns1k2_k1,
          okm1bk5k1E_k1,
          dtcp1_k1,
          okmS1k7_k1.removeSignatures(Set(SigningKeys.key7.fingerprint)).value,
        ).map(tx =>
          StoredTopologyTransaction(
            SequencedTime(timestampForInit),
            EffectiveTime(timestampForInit),
            validUntil = None,
            tx,
            None,
          )
        )
      )

      val (validator, store) = mkDefault()

      val result = validator.validateAndApplyInitialTopologySnapshot(genesisState).futureValueUS
      result shouldBe Right(())

      val stateAfterInitialization = fetch(store, timestampForInit.immediateSuccessor)
      validate(stateAfterInitialization, genesisState.result.map(_.transaction))
    }

    "successfully process the genesis state at topology initialization with transactions with different signatures by the same key" in {
      val timestampForInit = SignedTopologyTransaction.InitialTopologySequencingTime

      val dnd = mkAddMultiKey(
        DecentralizedNamespaceDefinition.tryCreate(
          DecentralizedNamespaceDefinition.computeNamespace(Set(ns1, ns2, ns3)),
          PositiveInt.two,
          NonEmpty(Set, ns1, ns2, ns3),
        ),
        NonEmpty(Set, SigningKeys.key1, SigningKeys.key2, SigningKeys.key3),
      )
      // construct a proto with multiple signatures, just like it would be deserialized from a pre-signature-deduplication snapshot
      val dnd_duplicate_k1_sig = {
        val dndProto = dnd.toProtoV30
        val newSig = syncCryptoClient.crypto.privateCrypto
          .sign(dnd.hash.hash, SigningKeys.key1.fingerprint, SigningKeyUsage.NamespaceOnly)
          .futureValueUS
          .value
        // specifically adding the duplicate signature first in the list of signatures.
        // this causes the new transaction to have a different signature for key1 as the original `dnd`
        val signatures = ProtoValidation
          .validateLength(
            dndProto.signatures,
            "signatures",
            testedProtocolVersionValidation,
            ProtoValidation.MaxCollectionSize,
          )
          .value
        val protoWithDuplicateSig =
          dndProto.copy(signatures = newSig.toProtoV30 +: signatures)

        SignedTopologyTransaction
          .fromProtoV30(
            testedProtocolVersionValidation,
            testedTopologyTransactionContext,
            protoWithDuplicateSig,
          )
          .value
      }

      dnd.signatures should not be dnd_duplicate_k1_sig.signatures
      dnd.signatures.map(_.authorizingLongTermKey) shouldBe dnd_duplicate_k1_sig.signatures.map(
        _.authorizingLongTermKey
      )

      val inputTransactions = List(
        ns1k1_k1 -> false, // whether to expire immediately or not
        ns2k2_k2 -> false,
        ns3k3_k3 -> false,
        dmp1_k1 -> false,
        dnd -> true,
        dnd_duplicate_k1_sig -> false,
        okm1bk5k1E_k1 -> false,
      )

      // the DNDs in the input transactions will get deduplicated and only the original DND is retained.
      // the second one is effectively the same.
      val expectedTransactions = List(
        ns1k1_k1,
        ns2k2_k2,
        ns3k3_k3,
        dmp1_k1,
        dnd, // the stored DND should not have validUntil set.
        okm1bk5k1E_k1,
      ).map(_ -> false)

      def toStored(txs: Seq[(GenericSignedTopologyTransaction, Boolean)]) =
        StoredTopologyTransactions(
          txs.map { case (tx, expireImmediately) =>
            StoredTopologyTransaction(
              SequencedTime(timestampForInit),
              EffectiveTime(timestampForInit),
              validUntil = Option.when(expireImmediately)(EffectiveTime(timestampForInit)),
              tx,
              None,
            )
          }
        )

      val genesisState = toStored(inputTransactions)
      val (validator, store) = mkDefault()

      val result = validator.validateAndApplyInitialTopologySnapshot(genesisState).futureValueUS
      result shouldBe Right(())

      val stateAfterInitialization = fetchTx(store, timestampForInit.immediateSuccessor)
      stateAfterInitialization.result should contain theSameElementsInOrderAs toStored(
        expectedTransactions
      ).result

    }

    "treat transactions as equal if they were rejected in the snapshot and by the validator, even if the rejection reason is different" in {
      val timestampForInit = SignedTopologyTransaction.InitialTopologySequencingTime

      val correctTx = StoredTopologyTransaction(
        SequencedTime(timestampForInit),
        EffectiveTime(timestampForInit),
        validUntil = None,
        ns1k1_k1,
        None,
      )

      val validatorIgnoresDifferencesInRejectionReason =
        StoredTopologyTransaction(
          SequencedTime(timestampForInit),
          EffectiveTime(timestampForInit),
          validUntil = Some(EffectiveTime(timestampForInit)),
          // this should produce a rejection, because key1 did not sign, but the SignedTopologyTransaction
          // claims that it is fully authorized and not a proposal
          okmS1k7_k1.removeSignatures(Set(SigningKeys.key1.fingerprint)).value,
          // this rejection differs from the rejection produced during validation
          rejectionReason = Some(String300.tryCreate("some rejection reason")),
        )

      val (validator, _) = mkDefault()
      val result = validator
        .validateAndApplyInitialTopologySnapshot(
          // include a valid transaction as well
          StoredTopologyTransactions(Seq(correctTx, validatorIgnoresDifferencesInRejectionReason))
        )
        .value
        .futureValueUS
      result shouldBe Right(())

    }

    "reject missing signatures of signing keys if the transaction is not in the genesis topology state" in {

      val timestampForInit = SignedTopologyTransaction.InitialTopologySequencingTime
      val okmS1k7_without_k7_signature =
        okmS1k7_k1.removeSignatures(Set(SigningKeys.key7.fingerprint)).value
      val genesisState = StoredTopologyTransactions(
        List(
          ns1k1_k1,
          dmp1_k1,
          ns2k2_k2,
          ns3k3_k3,
          ns1k2_k1,
          okm1bk5k1E_k1,
          dtcp1_k1,
        ).map(tx =>
          StoredTopologyTransaction(
            SequencedTime(timestampForInit),
            EffectiveTime(timestampForInit),
            validUntil = None,
            tx,
            None,
          )
        ) :+ StoredTopologyTransaction(
          SequencedTime(ts(1)),
          EffectiveTime(
            ts(1).plus(StaticSynchronizerParameters.defaultTopologyChangeDelay.unwrap)
          ),
          validUntil = None,
          okmS1k7_without_k7_signature,
          None,
        )
      )

      val (validator, store) = mkDefault()

      val result = validator.validateAndApplyInitialTopologySnapshot(genesisState).futureValueUS
      result.left.value should include regex "(?s)Store:.*rejectionReason = 'Not fully authorized'".r

      val stateAfterInitialization = fetch(store, ts(2))
      // the OTK is rejected and therefore is not returned when looking up valid transactions
      validate(stateAfterInitialization, genesisState.result.map(_.transaction).dropRight(1))

      // verify that the OTK was rejected with the expected reason
      store
        .findStored(ts(2), okmS1k7_without_k7_signature, includeRejected = true)
        .futureValueUS
        .value
        .rejectionReason
        .value
        .str shouldBe "Not fully authorized"
    }

    "accept a hosting state move that the protocol version it was sequenced under accepted" in {
      // A synchronizer on protocol version 36 accepted setting the onboarding flag of an Active
      // entry, i.e. moving it back to Onboarding. A successor on protocol version 37, which
      // rejects such a move, validates this history when it is initialized from its predecessor.
      val timestampForInit = SignedTopologyTransaction.InitialTopologySequencingTime
      def partyToParticipant(serial: PositiveInt, onboarding: Boolean) =
        mkTrans(
          TopologyTransaction.tryCreate(
            TopologyChangeOp.Replace,
            serial,
            PartyToParticipant.tryCreate(
              party1b,
              PositiveInt.one,
              Seq(
                HostingParticipant(
                  participant1,
                  ParticipantPermission.Confirmation,
                  onboarding = onboarding,
                )
              ),
            ),
            ProtocolVersion.v36,
          )
        )
      def stored(
          transaction: GenericSignedTopologyTransaction,
          sequenced: CantonTimestamp,
          validUntil: Option[CantonTimestamp],
      ) = StoredTopologyTransaction(
        SequencedTime(sequenced),
        EffectiveTime(sequenced),
        validUntil.map(EffectiveTime(_)),
        transaction,
        rejectionReason = None,
      )
      val history = StoredTopologyTransactions(
        Seq(ns1k1_k1, dmp1_k1, okm1bk5k1E_k1, dtcp1_k1).map(
          stored(_, timestampForInit, None)
        ) ++ Seq(
          stored(partyToParticipant(PositiveInt.one, onboarding = false), ts(1), Some(ts(2))),
          stored(partyToParticipant(PositiveInt.two, onboarding = true), ts(2), None),
        )
      )
      val (validator, _) = mk(
        new InMemoryTopologyStore(
          TopologyStoreId.SynchronizerStore(Factory.physicalSynchronizerId1a),
          predecessor = None,
          ProtocolVersion.v37,
          loggerFactory.appendUnnamedKey("testName", "initial-validation-successor"),
          timeouts,
        )
      )

      validator.validateAndApplyInitialTopologySnapshot(history).value.futureValueUS shouldBe Right(
        ()
      )
    }

    "detect inconsistent timestamps" in {
      val inconsistentEffectiveTime = StoredTopologyTransactions(
        Seq(
          StoredTopologyTransaction(
            SequencedTime(ts(1)),
            EffectiveTime(ts(2)),
            None,
            ns1k1_k1,
            None,
          ),
          StoredTopologyTransaction(
            SequencedTime(ts(1)),
            EffectiveTime(ts(3)),
            None,
            ns2k2_k2,
            None,
          ),
        )
      )

      val inconsistentSequencedTime = StoredTopologyTransactions(
        Seq(
          StoredTopologyTransaction(
            SequencedTime(ts(1)),
            EffectiveTime(ts(2)),
            None,
            ns1k1_k1,
            None,
          ),
          StoredTopologyTransaction(
            SequencedTime(ts(2)),
            EffectiveTime(ts(2)),
            None,
            ns2k2_k2,
            None,
          ),
        )
      )

      def checkTimestampConsistency(validator: InitialTopologySnapshotValidator) = {

        loggerFactory.assertLogs(
          {
            val result = validator
              .validateAndApplyInitialTopologySnapshot(inconsistentEffectiveTime)
              .value
              .failed
              .futureValueUS
            result shouldBe an[IllegalArgumentException]
            result.getMessage should include(
              "Received different effective times for the same sequenced time"
            )
          },
          _.throwable.value.getMessage should include(
            "Received different effective times for the same sequenced time"
          ),
        )

        loggerFactory.assertLogs(
          {
            val result = validator
              .validateAndApplyInitialTopologySnapshot(inconsistentSequencedTime)
              .value
              .failed
              .futureValueUS
            result shouldBe an[IllegalArgumentException]
            result.getMessage should include(
              "Received different sequenced times for the same effective time"
            )
          },
          _.throwable.value.getMessage should include(
            "Received different sequenced times for the same effective time"
          ),
        )
      }

      val (validator, _) = mkDefault()
      val (validatorNoValidation, _) = mkDefault(validateInitialTopologySnapshot = false)

      checkTimestampConsistency(validator)
      checkTimestampConsistency(validatorNoValidation)
    }

    "detect inconsistencies between the snapshot and the result of processing the transactions" in {

      val timestampForInit = SignedTopologyTransaction.InitialTopologySequencingTime
      val correctTx = StoredTopologyTransaction(
        SequencedTime(timestampForInit),
        EffectiveTime(timestampForInit),
        validUntil = None,
        ns1k1_k1,
        None,
      )

      {
        // here it doesn't matter that ns2k2_k2 is actually a valid transaction,
        // but we want to test whether an inconsistency is reported
        val validatorDoesNotRejectTransaction =
          StoredTopologyTransaction(
            SequencedTime(timestampForInit),
            EffectiveTime(timestampForInit),
            validUntil = Some(EffectiveTime(timestampForInit)),
            ns2k2_k2,
            rejectionReason = Some(String300.tryCreate("some rejection reason")),
          )
        val (validator, _) = mkDefault()
        val result = validator
          .validateAndApplyInitialTopologySnapshot(
            // include a valid transaction as well
            StoredTopologyTransactions(Seq(correctTx, validatorDoesNotRejectTransaction))
          )
          .value
          .futureValueUS
        result.left.value should include(
          "Mismatch between transactions at index 1 from the initial snapshot and the topology store"
        )
      }

      {
        val validatorRejectsTransaction = StoredTopologyTransaction(
          SequencedTime(timestampForInit),
          EffectiveTime(timestampForInit),
          validUntil = None,
          // originally this transaction might have been valid,
          // but in the context of this topology snapshot it is not, because the authorization chain
          // is broken. Maybe somebody tampered with the topology snapshot after exporting it or there
          // is a bug in the export logic.
          // Regardless, we want the validator to report the inconsistency
          ns1k3_k2_restrict_nsd,
          rejectionReason = None,
        )
        val (validator, _) = mkDefault()
        val result = validator
          .validateAndApplyInitialTopologySnapshot(
            // include a valid transaction as well
            StoredTopologyTransactions(Seq(correctTx, validatorRejectsTransaction))
          )
          .value
          .futureValueUS
        result.left.value should include(
          "Mismatch between transactions at index 1 from the initial snapshot and the topology store"
        )
      }

    }
  }

}

class InitialTopologySnapshotValidatorTestInMemory extends InitialTopologySnapshotValidatorTest {
  protected def mkStore(
      synchronizerId: PhysicalSynchronizerId = Factory.physicalSynchronizerId1,
      testName: String,
  ): TopologyStore[TopologyStoreId.SynchronizerStore] =
    new InMemoryTopologyStore(
      TopologyStoreId.SynchronizerStore(synchronizerId),
      predecessor = None,
      testedProtocolVersion,
      loggerFactory.appendUnnamedKey("testName", testName),
      timeouts,
    )

  "replaying a snapshot on a protocol version that limits the delegations per namespace" should {
    import Factory.*

    val limit = 10
    val namespaceDelegationLimit = ValidationParam(
      ProtocolVersion.namespaceDelegationLimit -> PositiveInt.tryCreate(limit)
    )
    // the root certificate and delegations to further keys, one more than a namespace can have
    lazy val delegations = ns1k1_k1 +: (2 to limit + 1).map(i =>
      mkAdd(
        createNs(ns1, genSignKey(s"delegate-$i"), CanSignAllButNamespaceDelegations),
        SigningKeys.key1,
      )
    )
    def mkValidator(testName: String) = mk(
      new InMemoryTopologyStore(
        TopologyStoreId.SynchronizerStore(physicalSynchronizerId1a),
        predecessor = None,
        ProtocolVersion.namespaceDelegationLimit,
        loggerFactory.appendUnnamedKey("testName", testName),
        timeouts,
      ),
      namespaceDelegationLimit = namespaceDelegationLimit,
    )
    def stored(
        transaction: GenericSignedTopologyTransaction,
        timestamp: CantonTimestamp,
        rejected: Boolean = false,
    ) = StoredTopologyTransaction(
      SequencedTime(timestamp),
      EffectiveTime(timestamp),
      validUntil = Option.when(rejected)(EffectiveTime(timestamp)),
      transaction,
      rejectionReason = Option.when(rejected)(String300.tryCreate("some rejection reason")),
    )

    "reject a delegation beyond the limit even if the snapshot records it as accepted" in {
      val (validator, _) = mkValidator("accepted-beyond-limit")
      val history = StoredTopologyTransactions(delegations.map(stored(_, ts(1))))

      validator
        .validateAndApplyInitialTopologySnapshot(history)
        .value
        .futureValueUS
        .left
        .value should include(
        s"Mismatch between transactions at index $limit from the initial snapshot and the topology store"
      )
    }

    "accept a snapshot that records the delegation beyond the limit as rejected" in {
      val (validator, store) = mkValidator("rejected-beyond-limit")
      val history = StoredTopologyTransactions(
        delegations.dropRight(1).map(stored(_, ts(1))) :+
          stored(delegations.last, ts(1), rejected = true)
      )

      validator.validateAndApplyInitialTopologySnapshot(history).futureValueUS shouldBe Right(())
      val state = fetch(store, ts(1).immediateSuccessor)
      state should have size limit.toLong
      state should not contain delegations.last.mapping
    }
  }

}
class InitialTopologySnapshotValidatorTestPostgres
    extends InitialTopologySnapshotValidatorTest
    with DbTest
    with DbTopologyStoreHelper
    with PostgresTest
