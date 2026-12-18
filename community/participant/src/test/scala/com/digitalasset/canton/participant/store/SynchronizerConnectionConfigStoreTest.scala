// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.store

import cats.data.EitherT
import cats.syntax.functor.*
import cats.syntax.option.*
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, Port, PositiveInt}
import com.digitalasset.canton.config.SynchronizerTimeTrackerConfig
import com.digitalasset.canton.data.{CantonTimestamp, SynchronizerPredecessor}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.networking.Endpoint
import com.digitalasset.canton.participant.store.SynchronizerConnectionConfigStore.{
  Active,
  AtMostOnePhysicalActive,
  ConfigAlreadyExists,
  ConfigIdentifier,
  HardMigratingSource,
  HardMigratingTarget,
  Inactive,
  InconsistentLogicalSynchronizerIds,
  InconsistentPredecessorLogicalSynchronizerIds,
  InconsistentSequencerIds,
  LogicalSynchronizerIdAlreadyAdded,
  LsuOngoing,
  LsuSource,
  LsuTarget,
  MissingConfigForSynchronizer,
  NoActiveSynchronizer,
  Status,
  StatusTransition,
  SynchronizerIdAlreadyAdded,
  UnexpectedSynchronizerStatus,
  UnknownAlias,
  UnknownPsid,
  allStatuses,
}
import com.digitalasset.canton.participant.store.memory.InMemoryRegisteredSynchronizersStore
import com.digitalasset.canton.participant.synchronizer.{
  SynchronizerAliasManager,
  SynchronizerConnectionConfig,
}
import com.digitalasset.canton.sequencing.{
  GrpcSequencerConnection,
  SequencerConnectionPenaltyConfig,
  SequencerConnectionPoolDelays,
  SequencerConnections,
  SubmissionRequestAmplification,
  SubscriptionLivenessLimits,
}
import com.digitalasset.canton.time.NonNegativeFiniteDuration
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.DefaultTestIdentities.namespace
import com.digitalasset.canton.util.MonadUtil
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.canton.{
  BaseTest,
  FailOnShutdown,
  HasExecutionContext,
  SequencerAlias,
  SynchronizerAlias,
}
import com.digitalasset.nonempty.NonEmpty
import monocle.macros.syntax.lens.*
import org.scalatest.wordspec.AsyncWordSpec

import scala.util.Random

trait SynchronizerConnectionConfigStoreTest extends FailOnShutdown {
  this: AsyncWordSpec & BaseTest & HasExecutionContext =>

  private val uid = DefaultTestIdentities.uid
  private val psid =
    PhysicalSynchronizerId(
      logical = SynchronizerId(uid),
      protocolVersion = testedProtocolVersion,
      serial = NonNegativeInt.two,
    )
  private val predecessor = psid.copy(serial = NonNegativeInt.one)

  private val uid2 = UniqueIdentifier.tryCreate("acme", namespace)
  private val psid2 = SynchronizerId(uid2).toPhysical

  private val daAlias = SynchronizerAlias.tryCreate("da")
  private val acmeAlias = SynchronizerAlias.tryCreate("acme")

  private val sequencerAlias1 = SequencerAlias.tryCreate("sequencer1")
  private val sequencerAlias2 = SequencerAlias.tryCreate("sequencer2")

  private val connection1 = GrpcSequencerConnection(
    NonEmpty(Set, Endpoint("host1", Port.tryCreate(500)), Endpoint("host2", Port.tryCreate(600))),
    transportSecurity = false,
    None,
    sequencerAlias1,
    sequencerId = None,
  )

  private val connection2 = GrpcSequencerConnection(
    NonEmpty(Set, Endpoint("host3", Port.tryCreate(501)), Endpoint("host4", Port.tryCreate(601))),
    transportSecurity = false,
    None,
    sequencerAlias2,
    sequencerId = None,
  )

  private val config = SynchronizerConnectionConfig(
    daAlias,
    SequencerConnections.single(connection1),
    manualConnect = false,
    Some(psid),
    42,
    Some(NonNegativeFiniteDuration.tryOfSeconds(1)),
    Some(NonNegativeFiniteDuration.tryOfSeconds(5)),
    SynchronizerTimeTrackerConfig(),
  )

  protected lazy val synchronizers = {
    val store = new InMemoryRegisteredSynchronizersStore(loggerFactory)
    store.addMapping(daAlias, psid).futureValueUS

    store
  }
  protected lazy val aliasManager =
    SynchronizerAliasManager.create(synchronizers, loggerFactory).futureValueUS

  private def getConfig(id: PhysicalSynchronizerId, manualConnect: Boolean = false) = {
    val alias = SynchronizerAlias.tryCreate(id.identifier.str)

    SynchronizerConnectionConfig(
      alias,
      SequencerConnections
        .tryMany(
          Seq(connection1, connection2),
          PositiveInt.one,
          NonNegativeInt.zero,
          SubmissionRequestAmplification.NoAmplification,
          SequencerConnectionPoolDelays.default,
          SubscriptionLivenessLimits.default,
          SequencerConnectionPenaltyConfig.default,
        ),
      manualConnect = manualConnect,
      None,
      id.suffix.length,
      Some(NonNegativeFiniteDuration.tryOfSeconds(1)),
      Some(NonNegativeFiniteDuration.tryOfSeconds(5)),
      SynchronizerTimeTrackerConfig(),
    )
  }

  private val daId = SynchronizerId(
    UniqueIdentifier.tryCreate("da", DefaultTestIdentities.namespace)
  )
  private val daStable = PhysicalSynchronizerId(daId, NonNegativeInt.zero, ProtocolVersion.latest)
  private val daBeta =
    PhysicalSynchronizerId(daId, NonNegativeInt.zero, ProtocolVersion.parseUnchecked(3444))
  private val daAlpha =
    PhysicalSynchronizerId(daId, NonNegativeInt.zero, ProtocolVersion.alpha.last)
  private val daAlpha1 =
    PhysicalSynchronizerId(daId, NonNegativeInt.one, ProtocolVersion.alpha.last)
  private val daDev = PhysicalSynchronizerId(daId, NonNegativeInt.zero, ProtocolVersion.dev)
  private val daDev1 = PhysicalSynchronizerId(daId, NonNegativeInt.one, ProtocolVersion.dev)
  private val daName = SynchronizerAlias.tryCreate("da")

  private val acmeId =
    SynchronizerId(UniqueIdentifier.tryCreate("acme", DefaultTestIdentities.namespace))
  private val acmeStable =
    PhysicalSynchronizerId(acmeId, NonNegativeInt.zero, ProtocolVersion.latest)
  private val acmeName = SynchronizerAlias.tryCreate("acme")

  def synchronizerConnectionConfigStore(
      mk: => FutureUnlessShutdown[SynchronizerConnectionConfigStore]
  ): Unit = {

    "when merging SynchronizerConnectionConfig" should {
      def addEndpoint(cfg: SynchronizerConnectionConfig) = cfg.copy(
        sequencerConnections = cfg.sequencerConnections
          .modify(sequencerAlias1, _.addEndpoints("https://host3:700").value)
      )
      def withSequencerId(cfg: SynchronizerConnectionConfig) = cfg.copy(
        sequencerConnections = cfg.sequencerConnections
          .modify(sequencerAlias1, _.withSequencerId(DefaultTestIdentities.sequencerId))
      )

      "merge subsumed configs successfully" in {
        val configWithSequencerId = withSequencerId(config)
        val configWithEndpoint = addEndpoint(config)

        // test that the subsumed connection has sequencerId set
        config.subsumeMerge(configWithSequencerId) shouldBe Right(configWithSequencerId)
        // test that the subsuming connection has sequencerId set
        configWithSequencerId.subsumeMerge(config) shouldBe Right(configWithSequencerId)

        // test that additional endpoints in the subsuming config are retained
        configWithEndpoint.subsumeMerge(config) shouldBe Right(configWithEndpoint)
        // test that additional endpoints in the subsumed config leads to an error
        config.subsumeMerge(configWithEndpoint).left.value should not be empty

        val configWithTwoSequencers = config.copy(
          sequencerConnections = SequencerConnections.tryMany(
            Seq(
              connection1,
              connection1.copy(
                connection1.endpoints.map(e => e.copy(port = e.port + 10)),
                sequencerAlias = SequencerAlias.create("sequencer2").value,
              ),
            ),
            sequencerTrustThreshold = PositiveInt.one,
            sequencerLivenessMargin = NonNegativeInt.zero,
            submissionRequestAmplification = SubmissionRequestAmplification.NoAmplification,
            sequencerConnectionPoolDelays = SequencerConnectionPoolDelays.default,
            subscriptionLivenessLimits = SubscriptionLivenessLimits.default,
            sequencerConnectionPenaltyConfig = SequencerConnectionPenaltyConfig.default,
          )
        )

        // test that a config with multiple sequencers subsumes the config with just one sequencer with sequencer id
        configWithTwoSequencers.subsumeMerge(withSequencerId(config)) shouldBe Right(
          withSequencerId(configWithTwoSequencers)
        )
      }
    }

    "when storing connection configs" should {

      "be able to store and retrieve a config successfully" in {
        val psid2 = psid.incrementSerial.value

        val predecessor = SynchronizerPredecessor(
          psid = psid,
          upgradeTime = CantonTimestamp.now(),
          isLateUpgrade = Random.nextBoolean(),
        )

        for {
          sut <- mk
          _ <- valueOrFail(
            sut.put(config, Active, KnownPhysicalSynchronizerId(psid2), Some(predecessor))
          )(
            "failed to add config to synchronizer config store"
          )

          _ = sut
            .get(daAlias, KnownPhysicalSynchronizerId(psid2))
            .value
            .config shouldBe config

          expectedResult = StoredSynchronizerConnectionConfig(
            config,
            Active,
            KnownPhysicalSynchronizerId(psid2),
            Some(predecessor),
          )

        } yield sut.get(psid2).value shouldBe expectedResult
      }

      "store the same config twice for idempotency" in {
        for {
          sut <- mk
          _ <- sut
            .put(config, Active, KnownPhysicalSynchronizerId(psid), None)
            .valueOrFail("first store of config")
          _ <- sut
            .put(config, Active, KnownPhysicalSynchronizerId(psid), None)
            .valueOrFail("second store of config")
        } yield succeed
      }

      "set the status" in {
        for {
          sut <- mk
          _ <- sut
            .put(config, Active, KnownPhysicalSynchronizerId(psid), None)
            .valueOrFail("first store of config")

          assertions <- MonadUtil.sequentialTraverse(
            SynchronizerConnectionConfigStore.allStatuses
          ) { status =>
            val currentStatus = sut.get(psid).value.status
            for {
              _ <- sut
                .setStatus(
                  daAlias,
                  KnownPhysicalSynchronizerId(psid),
                  NonEmpty(Set, currentStatus),
                  status,
                )
                .valueOrFail(s"set the status to $status")

              retrievedStatus = sut.get(psid).value.status
            } yield retrievedStatus shouldBe status
          }

          _ = forAll(assertions)(identity)

          _ <- sut
            .put(config, Active, KnownPhysicalSynchronizerId(psid), None)
            .valueOrFail("second store of config")
        } yield succeed
      }

      "enforce expectedStatuses on setStatus (CAS)" in {
        val psid1 = psid
        val psid2 = psid.incrementSerial.value
        val expectedSet = NonEmpty(Set, LsuTarget, Active)

        for {
          sut <- mk
          _ <- sut
            .put(config, LsuTarget, KnownPhysicalSynchronizerId(psid1), None)
            .valueOrFail("put psid1 as LsuTarget")

          // Mismatch: status is LsuTarget, caller expects Active -> rejected and unchanged
          mismatch <- sut
            .setStatus(
              daAlias,
              KnownPhysicalSynchronizerId(psid1),
              NonEmpty(Set, Active: Status),
              LsuSource,
            )
            .value
          _ = mismatch shouldBe Left(
            UnexpectedSynchronizerStatus(
              daAlias,
              KnownPhysicalSynchronizerId(psid1),
              NonEmpty(Set, Active: Status),
              LsuTarget,
            )
          )
          _ = sut.get(psid1).value.status shouldBe LsuTarget

          // Multi-status match: LsuTarget is in {LsuTarget, Active} -> succeeds
          _ <- sut
            .setStatus(
              daAlias,
              KnownPhysicalSynchronizerId(psid1),
              expectedSet,
              Active,
            )
            .valueOrFail("transition LsuTarget -> Active")
          _ = sut.get(psid1).value.status shouldBe Active

          // Idempotent no-op: already Active and Active is in {LsuTarget, Active} -> succeeds
          _ <- sut
            .setStatus(
              daAlias,
              KnownPhysicalSynchronizerId(psid1),
              expectedSet,
              Active,
            )
            .valueOrFail("idempotent Active -> Active")
          _ = sut.get(psid1).value.status shouldBe Active

          // Simulated TOCTOU race: after psid1 transitioned to Active, a stale caller expecting
          // LsuTarget (e.g. a late upgrade cancellation) is rejected
          staleTransition <- sut
            .setStatus(
              daAlias,
              KnownPhysicalSynchronizerId(psid1),
              NonEmpty(Set, LsuTarget: Status),
              Inactive,
            )
            .value
          _ = staleTransition shouldBe Left(
            UnexpectedSynchronizerStatus(
              daAlias,
              KnownPhysicalSynchronizerId(psid1),
              NonEmpty(Set, LsuTarget: Status),
              Active,
            )
          )
          _ = sut.get(psid1).value.status shouldBe Active

          // Missing config still returns MissingConfigForSynchronizer
          missing <- sut
            .setStatus(
              daAlias,
              KnownPhysicalSynchronizerId(psid2),
              NonEmpty(Set, LsuTarget: Status),
              Active,
            )
            .value
          _ = missing shouldBe Left(
            MissingConfigForSynchronizer(
              ConfigIdentifier.WithAlias(daAlias, KnownPhysicalSynchronizerId(psid2))
            )
          )

          // AtMostOnePhysicalActive is still enforced when CAS check passes
          _ <- sut
            .put(getConfig(psid2), LsuTarget, KnownPhysicalSynchronizerId(psid2), None)
            .valueOrFail("put psid2 as LsuTarget")
          duplicateActive <- sut
            .setStatus(
              daAlias,
              KnownPhysicalSynchronizerId(psid2),
              NonEmpty(Set, LsuTarget: Status),
              Active,
            )
            .value
          _ = duplicateActive shouldBe Left(
            AtMostOnePhysicalActive(
              daAlias,
              Set(KnownPhysicalSynchronizerId(psid1), KnownPhysicalSynchronizerId(psid2)),
            )
          )
          _ = sut.get(psid2).value.status shouldBe LsuTarget
        } yield succeed
      }

      "allow only one concurrent setStatus transition to win a CAS race" in {
        val configuredPsid = KnownPhysicalSynchronizerId(psid)
        val expectTarget = NonEmpty(Set, LsuTarget: Status)

        for {
          sut <- mk
          _ <- sut
            .put(config, LsuTarget, configuredPsid, None)
            .valueOrFail("put psid as LsuTarget")

          _ <- MonadUtil.sequentialTraverse(1 to 10) { i =>
            val currentStatus = sut.get(psid).value.status
            for {
              // Reset to LsuTarget before each round
              _ <- sut
                .setStatus(daAlias, configuredPsid, NonEmpty(Set, currentStatus), LsuTarget)
                .valueOrFail(s"reset to LsuTarget before round $i")

              // Schedule both conflicting transitions concurrently on the ExecutionContext
              // so even the synchronous InMemory store races across threads
              activateF = FutureUnlessShutdown.unit.flatMap(_ =>
                sut.setStatus(daAlias, configuredPsid, expectTarget, Active).value
              )
              deactivateF = FutureUnlessShutdown.unit.flatMap(_ =>
                sut.setStatus(daAlias, configuredPsid, expectTarget, Inactive).value
              )

              activateRes <- activateF
              deactivateRes <- deactivateF

              // Verify in-memory cache and persisted DB state agree on the winner
              cachedStatus = sut.get(psid).value.status
              _ <- sut.refreshCache()
              persistedStatus = sut.get(psid).value.status
            } yield {
              cachedStatus shouldBe persistedStatus
              (activateRes, deactivateRes) match {
                // Activation won: deactivation must fail and observe Active
                case (Right(()), Left(err)) =>
                  err shouldBe UnexpectedSynchronizerStatus(
                    daAlias,
                    configuredPsid,
                    expectTarget,
                    Active,
                  )
                  persistedStatus shouldBe Active
                // Deactivation won: activation must fail and observe Inactive
                case (Left(err), Right(())) =>
                  err shouldBe UnexpectedSynchronizerStatus(
                    daAlias,
                    configuredPsid,
                    expectTarget,
                    Inactive,
                  )
                  persistedStatus shouldBe Inactive
                case other =>
                  fail(
                    s"Expected exactly one transition to win the CAS race, got: $other (persistedStatus=$persistedStatus)"
                  )
              }
            }
          }
        } yield succeed
      }

      "apply setStatuses atomically for paired LSU handovers" in {
        val psid1 = psid
        val psid2 = psid.incrementSerial.value
        val psid3 = psid2.incrementSerial.value
        val psid4 = psid3.incrementSerial.value
        val cPsid1 = KnownPhysicalSynchronizerId(psid1)
        val cPsid2 = KnownPhysicalSynchronizerId(psid2)
        val cPsid3 = KnownPhysicalSynchronizerId(psid3)
        val cPsid4 = KnownPhysicalSynchronizerId(psid4)

        val expectSource = NonEmpty(Set, Active: Status, LsuSource)
        val expectTarget = NonEmpty(Set, LsuTarget: Status, Active)

        for {
          sut <- mk
          _ <- sut.put(config, Active, cPsid1, None).valueOrFail("put psid1 Active")
          _ <- sut.put(getConfig(psid2), Inactive, cPsid2, None).valueOrFail("put psid2 Inactive")
          _ <- sut.put(getConfig(psid3), LsuTarget, cPsid3, None).valueOrFail("put psid3 LsuTarget")

          // 1. Atomic CAS rejection: psid2 is Inactive (cancelled/superseded), so the batch fails
          // and psid1 MUST remain Active in both cache and DB.
          casRejected <- sut
            .setStatuses(
              daAlias,
              NonEmpty(
                Seq,
                StatusTransition(cPsid1, expectSource, LsuSource),
                StatusTransition(cPsid2, expectTarget, Active),
              ),
            )
            .value
          _ = casRejected shouldBe Left(
            UnexpectedSynchronizerStatus(daAlias, cPsid2, expectTarget, Inactive)
          )
          _ = sut.get(psid1).value.status shouldBe Active
          _ = sut.get(psid2).value.status shouldBe Inactive
          _ <- sut.refreshCache()
          _ = sut.get(psid1).value.status shouldBe Active
          _ = sut.get(psid2).value.status shouldBe Inactive

          // 2. Atomic missing-config rejection: psid4 does not exist, so psid1 stays Active.
          missingRejected <- sut
            .setStatuses(
              daAlias,
              NonEmpty(
                Seq,
                StatusTransition(cPsid1, expectSource, LsuSource),
                StatusTransition(cPsid4, expectTarget, Active),
              ),
            )
            .value
          _ = missingRejected shouldBe Left(
            MissingConfigForSynchronizer(ConfigIdentifier.WithAlias(daAlias, cPsid4))
          )
          _ = sut.get(psid1).value.status shouldBe Active

          // 3. Batch AtMostOnePhysicalActive: activating two configs without deactivating psid1
          // is rejected without mutating any row.
          doubleActive <- sut
            .setStatuses(
              daAlias,
              NonEmpty(
                Seq,
                StatusTransition(cPsid2, NonEmpty(Set, Inactive: Status), Active),
                StatusTransition(cPsid3, NonEmpty(Set, LsuTarget: Status), Active),
              ),
            )
            .value
          _ = doubleActive shouldBe Left(
            AtMostOnePhysicalActive(daAlias, Set(cPsid1, cPsid2, cPsid3))
          )
          _ = sut.get(psid1).value.status shouldBe Active
          _ = sut.get(psid2).value.status shouldBe Inactive
          _ = sut.get(psid3).value.status shouldBe LsuTarget

          // 4. Duplicate configuredPsid in a single batch is rejected immediately.
          _ = an[IllegalArgumentException] should be thrownBy sut.setStatuses(
            daAlias,
            NonEmpty(
              Seq,
              StatusTransition(cPsid1, NonEmpty(Set, Active: Status), LsuSource),
              StatusTransition(cPsid1, NonEmpty(Set, LsuSource: Status), Inactive),
            ),
          )

          // 5. Happy-path atomic handover: psid1 Active -> LsuSource and psid3 LsuTarget -> Active.
          _ <- sut
            .setStatuses(
              daAlias,
              NonEmpty(
                Seq,
                StatusTransition(cPsid1, expectSource, LsuSource),
                StatusTransition(cPsid3, expectTarget, Active),
              ),
            )
            .valueOrFail("atomic LSU handover")
          _ = sut.get(psid1).value.status shouldBe LsuSource
          _ = sut.get(psid3).value.status shouldBe Active
          _ = sut.getActive(daAlias).value.configuredPsid shouldBe cPsid3
          _ <- sut.refreshCache()
          _ = sut.get(psid1).value.status shouldBe LsuSource
          _ = sut.get(psid3).value.status shouldBe Active

          // 6. Idempotent retry: both configs are already in their target statuses -> no-op success.
          _ <- sut
            .setStatuses(
              daAlias,
              NonEmpty(
                Seq,
                StatusTransition(cPsid1, expectSource, LsuSource),
                StatusTransition(cPsid3, expectTarget, Active),
              ),
            )
            .valueOrFail("idempotent LSU handover retry")
          _ = sut.get(psid1).value.status shouldBe LsuSource
          _ = sut.get(psid3).value.status shouldBe Active
        } yield succeed
      }

      "not let a concurrent no-op setStatus overwrite a newer status in the cache" in {
        val configuredPsid = KnownPhysicalSynchronizerId(psid)
        val expectTarget = NonEmpty(Set, LsuTarget: Status)

        for {
          sut <- mk
          _ <- sut
            .put(config, LsuTarget, configuredPsid, None)
            .valueOrFail("put psid as LsuTarget")

          _ <- MonadUtil.sequentialTraverse(1 to 10) { i =>
            val currentStatus = sut.get(psid).value.status
            for {
              _ <- sut
                .setStatus(daAlias, configuredPsid, NonEmpty(Set, currentStatus), LsuTarget)
                .valueOrFail(s"reset to LsuTarget before round $i")

              // Either noopF runs first (idempotent no-op) and activateF transitions to Active,
              // or activateF wins first and noopF fails CAS. Either way, a stale no-op completion
              // must never overwrite Active in the cache.
              noopF = FutureUnlessShutdown.unit.flatMap(_ =>
                sut.setStatus(daAlias, configuredPsid, expectTarget, LsuTarget).value
              )
              activateF = FutureUnlessShutdown.unit.flatMap(_ =>
                sut.setStatus(daAlias, configuredPsid, expectTarget, Active).value
              )

              noopRes <- noopF
              activateRes <- activateF

              cachedStatus = sut.get(psid).value.status
              _ <- sut.refreshCache()
              persistedStatus = sut.get(psid).value.status
            } yield {
              activateRes shouldBe Right(())
              noopRes match {
                case Right(()) => succeed
                case Left(err) =>
                  err shouldBe UnexpectedSynchronizerStatus(
                    daAlias,
                    configuredPsid,
                    expectTarget,
                    Active,
                  )
              }
              cachedStatus shouldBe Active
              persistedStatus shouldBe Active
            }
          }
        } yield succeed
      }

      "return error if config for (alias, id) already exists with a different value" in {
        val synchronizerPredecessor =
          SynchronizerPredecessor(predecessor, CantonTimestamp.Epoch, isLateUpgrade = false)
        for {
          sut <- mk
          _ <- sut
            .put(config, Active, KnownPhysicalSynchronizerId(psid), Some(synchronizerPredecessor))
            .valueOrFail("first store of config")
          resultChangedConfig <- sut
            .put(
              config.copy(manualConnect = true),
              Active,
              KnownPhysicalSynchronizerId(psid),
              Some(synchronizerPredecessor),
            )
            .value
          resultWithoutPredecessor <- sut
            .put(
              config,
              Active,
              KnownPhysicalSynchronizerId(psid),
              None,
            )
            .value
          resultChangedPredecessor <- sut
            .put(
              config,
              Active,
              KnownPhysicalSynchronizerId(psid),
              Some(synchronizerPredecessor.copy(isLateUpgrade = true)),
            )
            .value
        } yield {
          resultChangedConfig shouldBe Left(
            ConfigAlreadyExists(daAlias, KnownPhysicalSynchronizerId(psid))
          )
          resultWithoutPredecessor shouldBe Left(
            ConfigAlreadyExists(daAlias, KnownPhysicalSynchronizerId(psid))
          )
          resultChangedPredecessor shouldBe Left(
            ConfigAlreadyExists(daAlias, KnownPhysicalSynchronizerId(psid))
          )
        }
      }

      "return an error if the predecessor has incompatible psid" in {
        val predecessor = SynchronizerPredecessor(
          psid = daStable,
          upgradeTime = CantonTimestamp.now(),
          isLateUpgrade = false,
        )

        for {
          sut <- mk

          error <- sut
            .put(config, Active, KnownPhysicalSynchronizerId(acmeStable), Some(predecessor))
            .value

        } yield error.left.value shouldBe InconsistentPredecessorLogicalSynchronizerIds(
          acmeStable,
          daStable,
        )
      }

      "return an error when registering a synchronizer during an LSU" in {
        val predecessor = SynchronizerPredecessor(
          psid = daStable,
          upgradeTime = CantonTimestamp.now(),
          isLateUpgrade = false,
        )

        for {
          sut <- mk

          _ <- sut.put(config, LsuSource, KnownPhysicalSynchronizerId(daStable), None).value
          _ <- sut
            .put(getConfig(daDev), LsuTarget, KnownPhysicalSynchronizerId(daDev), Some(predecessor))
            .value

          error1 <- sut
            .put(config, Active, UnknownPhysicalSynchronizerId, None)
            .value

          error2 <- sut
            .put(
              config.focus(_.priority).modify(_ + 1),
              Active,
              UnknownPhysicalSynchronizerId,
              None,
            )
            .value
        } yield {
          error1.left.value shouldBe LsuOngoing(daStable, daDev)
          error2.left.value shouldBe LsuOngoing(daStable, daDev)
        }
      }

      "allow to store physical synchronizer id when it is known" in {
        for {
          sut <- mk

          _ <- sut
            .put(getConfig(daStable), Active, UnknownPhysicalSynchronizerId, None)
            .valueOrFail("put") // no physical id known

          _ <- sut.setPhysicalSynchronizerId(daName, daStable).valueOrFail("set psid (1st)")
          // idempotency
          _ <- sut.setPhysicalSynchronizerId(daName, daStable).valueOrFail("set psid (2nd)")
          _ = sut
            .getActive(daName)
            .value
            .configuredPsid shouldBe KnownPhysicalSynchronizerId(daStable)

          unknownAlias <- sut.setPhysicalSynchronizerId(acmeName, acmeStable).value
          _ = unknownAlias.left.value shouldBe MissingConfigForSynchronizer(
            ConfigIdentifier.WithAlias(
              acmeName,
              UnknownPhysicalSynchronizerId,
            )
          )
        } yield succeed
      }

      "return an error when trying to store a psid which is incompatible with the predecessor" in {
        val predecessor =
          SynchronizerPredecessor(acmeStable, CantonTimestamp.now(), isLateUpgrade = false)

        for {
          sut <- mk

          _ <- sut
            .put(getConfig(daStable), Active, UnknownPhysicalSynchronizerId, Some(predecessor))
            .valueOrFail("put") // no physical id known

          error <- sut.setPhysicalSynchronizerId(daName, daStable).value
        } yield error.left.value shouldBe InconsistentPredecessorLogicalSynchronizerIds(
          daStable,
          acmeStable,
        )
      }

      "return error when trying to assign the same physical id to different aliases" in {
        val c1 = config
        val c2 = config.copy(synchronizerAlias = acmeAlias)

        c1.synchronizerAlias should not be c2.synchronizerAlias

        for {
          sut <- mk
          _ <- sut
            .put(c1, Active, KnownPhysicalSynchronizerId(psid), None)
            .valueOrFail("first store of config")

          putError <- sut
            .put(c2, Active, KnownPhysicalSynchronizerId(psid), None)
            .value

          _ = putError.left.value shouldBe SynchronizerIdAlreadyAdded(psid, daAlias)

          _ <- sut
            .put(c2, Active, UnknownPhysicalSynchronizerId, None)
            .valueOrFail("second store of config")

          // psid synchronizer id already used for c1.alias
          setIdError <- sut.setPhysicalSynchronizerId(c2.synchronizerAlias, psid).value

        } yield setIdError.left.value shouldBe SynchronizerIdAlreadyAdded(psid, daAlias)
      }

      "return error when trying to assign a physical id of the same logical synchronizer to different aliases" in {
        val successor = psid.copy(serial = psid.serial.tryIncrement.toNonNegative)
        val c1 = config
        val c2 = config.copy(synchronizerAlias = acmeAlias, psid = Some(successor))

        for {
          sut <- mk
          _ <- sut
            .put(c1, Active, KnownPhysicalSynchronizerId(psid), None)
            .valueOrFail("first store of config")

          putError <- sut
            .put(c2, Inactive, KnownPhysicalSynchronizerId(successor), None)
            .value

          _ <- sut
            .put(c2, Inactive, UnknownPhysicalSynchronizerId, None)
            .valueOrFail("second store of config")

          // logical synchronizer id already used for c1.alias
          setIdError <- sut.setPhysicalSynchronizerId(c2.synchronizerAlias, successor).value

          // the same alias can still be used for another physical synchronizer of the same logical one
          _ <- sut
            .put(
              c1.copy(psid = Some(successor)),
              Inactive,
              KnownPhysicalSynchronizerId(successor),
              None,
            )
            .valueOrFail("store successor config for the same alias")
        } yield {
          val expectedError = LogicalSynchronizerIdAlreadyAdded(successor, acmeAlias, daAlias)
          putError.left.value shouldBe expectedError
          setIdError.left.value shouldBe expectedError
        }
      }

      "return error when trying to have multiple active configs for a synchronizer alias" in {
        val c1 = config
        val psid_1 = psid.copy(serial = NonNegativeInt.one)
        val c2 = config.copy(psid = Some(psid_1))

        c1.psid should not be c2.psid

        for {
          sut <- mk
          _ <- sut
            .put(c1, Active, KnownPhysicalSynchronizerId(psid), None)
            .valueOrFail("first store of config")

          putError <- sut
            .put(c2, Active, KnownPhysicalSynchronizerId(psid_1), None)
            .value

          _ = putError.left.value shouldBe AtMostOnePhysicalActive(
            daAlias,
            Set(
              KnownPhysicalSynchronizerId(psid),
              KnownPhysicalSynchronizerId(psid_1),
            ),
          )

          putError <- sut
            .put(c2, Active, UnknownPhysicalSynchronizerId, None)
            .value

          _ = putError.left.value shouldBe AtMostOnePhysicalActive(
            daAlias,
            Set(
              KnownPhysicalSynchronizerId(psid),
              UnknownPhysicalSynchronizerId,
            ),
          )
        } yield succeed
      }

      "return error if config being retrieved does not exist" in {
        for {
          sut <- mk
        } yield {
          sut.get(daAlias, UnknownPhysicalSynchronizerId) shouldBe Left(
            MissingConfigForSynchronizer(
              ConfigIdentifier.WithAlias(daAlias, UnknownPhysicalSynchronizerId)
            )
          )
        }
      }

      "be able to replace a config" in {
        val connection = GrpcSequencerConnection(
          NonEmpty(
            Set,
            Endpoint("newHost1", Port.tryCreate(500)),
            Endpoint("newHost2", Port.tryCreate(600)),
          ),
          transportSecurity = false,
          None,
          sequencerAlias1,
          None,
        )
        val secondConfig = SynchronizerConnectionConfig(
          daAlias,
          SequencerConnections.single(connection),
          manualConnect = true,
          None,
          99,
          None,
          None,
          SynchronizerTimeTrackerConfig(),
        )
        for {
          sut <- mk
          _ <- valueOrFail(
            sut.put(config, Active, KnownPhysicalSynchronizerId(psid), None)
          )(
            "failed to add config to synchronizer config store"
          )
          _ <- valueOrFail(sut.replace(KnownPhysicalSynchronizerId(psid), secondConfig))(
            "failed to replace config in config store"
          )
          retrievedConfig <- FutureUnlessShutdown.pure(
            valueOrFail(sut.get(daAlias, KnownPhysicalSynchronizerId(psid)))(
              "failed to retrieve config from synchronizer config store"
            )
          )
        } yield retrievedConfig.config shouldBe secondConfig
      }

      "return error if replaced config does not exist" in {
        for {
          sut <- mk
          result <- sut.replace(KnownPhysicalSynchronizerId(psid), config).value
        } yield result shouldBe Left(
          MissingConfigForSynchronizer(
            ConfigIdentifier.WithAlias(daAlias, KnownPhysicalSynchronizerId(psid))
          )
        )
      }

      "be able to retrieve all configs" in {
        val secondConfig = config.copy(synchronizerAlias = SynchronizerAlias.tryCreate("another"))
        for {
          sut <- mk
          _ <- valueOrFail(
            sut.put(config, Active, KnownPhysicalSynchronizerId(psid), None)
          )(
            "failed to add config to synchronizer config store"
          )
          _ <- valueOrFail(
            sut.put(secondConfig, Active, KnownPhysicalSynchronizerId(psid2), None)
          )(
            "failed to add second config to synchronizer config store"
          )
          result = sut.getAll()
        } yield result.map(_.config) should contain.allOf(config, secondConfig)
      }
    }

    "resetting the cache" should {
      "refresh with same values" in {
        for {
          sut <- mk
          _ <- sut
            .put(config, Active, KnownPhysicalSynchronizerId(psid), None)
            .valueOrFail("put")
          _ <- sut.refreshCache()
          fetchedConfig = valueOrFail(
            sut.get(config.synchronizerAlias, KnownPhysicalSynchronizerId(psid))
          )("get")
        } yield fetchedConfig.config shouldBe config
      }
    }

    "support of several physical synchronizers of the same logical instance" should {
      def getStoredSynchronizerConnectionConfig(psid: PhysicalSynchronizerId) =
        StoredSynchronizerConnectionConfig(
          getConfig(psid),
          Inactive,
          KnownPhysicalSynchronizerId(psid),
          None,
        )

      "work (simple case)" in {
        for {
          sut <- mk

          _ <- sut
            .put(getConfig(daStable), Inactive, KnownPhysicalSynchronizerId(daStable), None)
            .valueOrFail("put")
          _ <- sut
            .put(getConfig(daDev), Inactive, KnownPhysicalSynchronizerId(daDev), None)
            .valueOrFail("put")
          _ <- sut
            .put(getConfig(daBeta), Inactive, UnknownPhysicalSynchronizerId, None)
            .valueOrFail("put") // no physical id known
          _ = sut
            .get(config.synchronizerAlias, KnownPhysicalSynchronizerId(daStable))
            .value shouldBe getStoredSynchronizerConnectionConfig(daStable)

          _ = sut
            .get(config.synchronizerAlias, KnownPhysicalSynchronizerId(daDev))
            .value shouldBe getStoredSynchronizerConnectionConfig(daDev)

          _ = sut
            .get(config.synchronizerAlias, UnknownPhysicalSynchronizerId)
            .value shouldBe StoredSynchronizerConnectionConfig(
            getConfig(daBeta),
            Inactive,
            UnknownPhysicalSynchronizerId,
            None,
          )
        } yield succeed
      }

      "store the same config twice for idempotency" in {
        for {
          sut <- mk

          _ <- sut
            .put(getConfig(daStable, true), Active, KnownPhysicalSynchronizerId(daStable), None)
            .valueOrFail("put (first)")
          _ <- sut
            .put(getConfig(daStable, true), Active, KnownPhysicalSynchronizerId(daStable), None)
            .valueOrFail("put (second)")

          // different config, should be rejected
          resStable <- sut
            .put(getConfig(daStable, false), Active, KnownPhysicalSynchronizerId(daStable), None)
            .value
          _ = resStable shouldBe Left(
            ConfigAlreadyExists(daName, KnownPhysicalSynchronizerId(daStable))
          )

        } yield succeed
      }

      "return an error when trying to store inconsistent physical synchronizer ids for the same alias" in {
        for {
          sut <- mk

          _ <- sut
            .put(getConfig(daStable), Active, KnownPhysicalSynchronizerId(daStable), None)
            .valueOrFail("put (first)")

          error <- sut
            .put(getConfig(daStable), Inactive, KnownPhysicalSynchronizerId(acmeStable), None)
            .value

          _ = error.left.value shouldBe InconsistentLogicalSynchronizerIds(
            daName,
            newPsid = acmeStable,
            existingPsid = daStable,
          )

          _ <- sut
            .put(getConfig(daStable), Inactive, KnownPhysicalSynchronizerId(daDev), None)
            .valueOrFail("put (third)")

        } yield succeed
      }

      "allow to replace configs" in {
        for {
          sut <- mk

          _ <- sut
            .put(getConfig(daStable), Active, UnknownPhysicalSynchronizerId, None)
            .valueOrFail("put") // no physical id known
          _ <- sut
            .put(getConfig(daDev), Inactive, KnownPhysicalSynchronizerId(daDev), None)
            .valueOrFail("put") // physical id known

          _ = sut
            .get(daName, UnknownPhysicalSynchronizerId)
            .value
            .config
            .manualConnect shouldBe false
          _ = sut
            .get(daName, KnownPhysicalSynchronizerId(daDev))
            .value
            .config
            .manualConnect shouldBe false

          _ <- sut
            .replace(UnknownPhysicalSynchronizerId, getConfig(daDev, manualConnect = true))
            .valueOrFail("update (da, UnknownPhysicalSynchronizerId) -> true")
          _ = sut
            .get(daName, UnknownPhysicalSynchronizerId)
            .value
            .config
            .manualConnect shouldBe true
          _ = sut
            .get(daName, KnownPhysicalSynchronizerId(daDev))
            .value
            .config
            .manualConnect shouldBe false

          _ <- sut
            .replace(UnknownPhysicalSynchronizerId, getConfig(daDev, manualConnect = false))
            .valueOrFail("update (da, UnknownPhysicalSynchronizerId) -> false")
          _ = sut
            .get(daName, UnknownPhysicalSynchronizerId)
            .value
            .config
            .manualConnect shouldBe false
          _ = sut
            .get(daName, KnownPhysicalSynchronizerId(daDev))
            .value
            .config
            .manualConnect shouldBe false

          _ <- sut
            .replace(KnownPhysicalSynchronizerId(daDev), getConfig(daDev, manualConnect = true))
            .valueOrFail("update (da, daDev) -> true")
          _ = sut
            .get(daName, UnknownPhysicalSynchronizerId)
            .value
            .config
            .manualConnect shouldBe false
          _ = sut
            .get(daName, KnownPhysicalSynchronizerId(daDev))
            .value
            .config
            .manualConnect shouldBe true

        } yield succeed
      }

      "allow to set sequencer ids" in {
        val s1Id = SequencerId(UniqueIdentifier.tryCreate("sequencer1", namespace))
        val s2Id = SequencerId(UniqueIdentifier.tryCreate("sequencer2", namespace))
        val s3Id = SequencerId(UniqueIdentifier.tryCreate("sequencer3", namespace))

        val sutF = mk
        val initialConfig = getConfig(daStable)

        def getSequencerId(
            alias: SequencerAlias
        ): EitherT[FutureUnlessShutdown, UnknownPsid, Option[SequencerId]] =
          for {
            sut <- EitherT
              .liftF[FutureUnlessShutdown, UnknownPsid, SynchronizerConnectionConfigStore](sutF)
            storedConfig <- EitherT.fromEither[FutureUnlessShutdown](sut.get(daStable))
          } yield storedConfig.config.sequencerConnections.aliasToConnection
            .get(alias)
            .value
            .sequencerId

        for {
          sut <- sutF

          failureUnset <- sut
            .setSequencerIds(
              daStable,
              Map(sequencerAlias1 -> s1Id),
            )
            .value

          _ = failureUnset.left.value shouldBe MissingConfigForSynchronizer(
            ConfigIdentifier.WithPsid(daStable)
          )

          _ <- sut
            .put(initialConfig, Inactive, KnownPhysicalSynchronizerId(daStable), None)
            .valueOrFail("put daStable")

          initialId1 <- getSequencerId(sequencerAlias1).valueOrFail("get initial sequencer id")

          _ = initialId1 shouldBe empty

          _ <- sut
            .setSequencerIds(
              daStable,
              Map(sequencerAlias1 -> s1Id, sequencerAlias2 -> s2Id),
            )
            .valueOrFail("set initial sequencer id")

          retrievedId1 <- getSequencerId(sequencerAlias1).valueOrFail("get sequencer id")
          retrievedId2 <- getSequencerId(sequencerAlias2).valueOrFail("get sequencer id")
          _ = retrievedId1.value shouldBe s1Id
          _ = retrievedId2.value shouldBe s2Id

          // idempotency
          _ <- sut
            .setSequencerIds(
              daStable,
              Map(sequencerAlias1 -> s1Id, sequencerAlias2 -> s2Id),
            )
            .valueOrFail("second call to set id")

          // failure for different ids
          failureInconsistent <- sut
            .setSequencerIds(
              daStable,
              Map(
                // different from s1Id
                sequencerAlias1 -> s3Id
              ),
            )
            .value

          _ = failureInconsistent.left.value shouldBe InconsistentSequencerIds(
            daStable,
            Map(sequencerAlias1 -> s3Id),
            "Mismatch (Some(SEQ::sequencer1::default) != Some(SEQ::sequencer3::default))",
          )

          retrievedIdFinal1 <- getSequencerId(sequencerAlias1).valueOrFail("get sequencer id")
          _ = retrievedIdFinal1.value shouldBe s1Id
        } yield succeed
      }

      "allow to upsert" in {
        val sutF = mk
        val initialConfig = getConfig(daDev)

        // `isLateUpgrade` serves as a proxy for `SynchronizerPredecessor` (to have less values)
        case class Data(ports: Map[SequencerAlias, Set[Int]], isLateUpgrade: Option[Boolean])

        def queryData(): EitherT[FutureUnlessShutdown, UnknownPsid, Data] =
          for {
            sut <- EitherT
              .liftF[FutureUnlessShutdown, UnknownPsid, SynchronizerConnectionConfigStore](sutF)
            storedConfig <- EitherT.fromEither[FutureUnlessShutdown](sut.get(daDev))
          } yield getData(storedConfig)

        def getData(c: StoredSynchronizerConnectionConfig) = Data(
          getPorts(c),
          c.predecessor.map(_.isLateUpgrade),
        )

        def getPorts(c: StoredSynchronizerConnectionConfig): Map[SequencerAlias, Set[Int]] =
          c.config.sequencerConnections.aliasToConnection.forgetNE
            .fmap(_.asInstanceOf[GrpcSequencerConnection].endpoints.forgetNE.map(_.port.unwrap))

        def addEndpoint(
            alias: SequencerAlias,
            endpoint: Endpoint,
        ): SequencerConnections => SequencerConnections =
          _.modify(alias, _.addEndpoints(endpoint.toURI(false)).value)

        def removeEndpoint(
            alias: SequencerAlias,
            port: Int,
        ): SequencerConnections => SequencerConnections =
          _.modify(
            alias,
            _.asInstanceOf[GrpcSequencerConnection]
              .focus(_.endpoints)
              .modify(endpoints => NonEmpty.from(endpoints.filterNot(_.port.unwrap == port)).value),
          )

        val key = (initialConfig, Active, None)

        for {
          sut <- sutF

          // First insert
          insertResult <- sut.upsert(daDev, key).valueOrFail("initial insert").map(getData)
          queryAfterInsert <- queryData().valueOrFail("get initial ports")
          _ = insertResult shouldBe Data(
            Map(
              sequencerAlias1 -> Set(500, 600),
              sequencerAlias2 -> Set(501, 601),
            ),
            None,
          )
          _ = queryAfterInsert shouldBe insertResult

          // Add endpoint for sequencer1
          sequencerConnections2 = addEndpoint(
            sequencerAlias1,
            Endpoint("host3", Port.tryCreate(700)),
          )(initialConfig.sequencerConnections)
          addEndpointResult <- sut
            .upsert(daDev, key, overrideSequencerConnections = sequencerConnections2.some)
            .valueOrFail("initial update")
            .map(getData)
          queryAfterAddEndpoint <- queryData().valueOrFail("get ports after update")
          expectedResultAfterAddEndpoint = Data(
            Map(
              sequencerAlias1 -> Set(500, 600, 700),
              sequencerAlias2 -> Set(501, 601),
            ),
            None,
          )
          _ = addEndpointResult shouldBe expectedResultAfterAddEndpoint
          _ = queryAfterAddEndpoint shouldBe expectedResultAfterAddEndpoint

          // Idempotency
          idempotencyResult <- sut
            .upsert(daDev, key, overrideSequencerConnections = sequencerConnections2.some)
            .valueOrFail("idempotency")
            .map(getData)
          queryAfterIdempotency <- queryData().valueOrFail("get ports idempotency")
          _ = idempotencyResult shouldBe expectedResultAfterAddEndpoint
          _ = queryAfterIdempotency shouldBe expectedResultAfterAddEndpoint

          // Remove endpoint for sequencer2
          sequencerConnections3 = removeEndpoint(sequencerAlias2, 501)(sequencerConnections2)
          removeEndpointResult <- sut
            .upsert(daDev, key, overrideSequencerConnections = sequencerConnections3.some)
            .valueOrFail("remove endpoint")
            .map(getData)
          queryAfterRemoveEndpoint <- queryData().valueOrFail("get ports remove endpoints")
          _ = removeEndpointResult shouldBe Data(
            Map(
              sequencerAlias1 -> Set(500, 600, 700),
              sequencerAlias2 -> Set(601),
            ),
            None,
          )
          _ = queryAfterRemoveEndpoint shouldBe removeEndpointResult

          // Update the predecessor (isLateUpgrade=true)
          setPredecessorResult1 <- sut
            .upsert(
              daDev,
              key,
              overridePredecessor =
                Some(SynchronizerPredecessor(daStable, CantonTimestamp.Epoch, isLateUpgrade = true)),
            )
            .valueOrFail("set predecessor isLateUpgrade=true")
            .map(getData)

          queryAfterSetPredecessor1 <- queryData().valueOrFail("get data set predecessor1")

          _ = setPredecessorResult1 shouldBe queryAfterSetPredecessor1

          _ = setPredecessorResult1 shouldBe Data(
            Map(
              sequencerAlias1 -> Set(500, 600, 700),
              sequencerAlias2 -> Set(601),
            ),
            Some(true),
          )

          // Update the predecessor (isLateUpgrade=false)
          setPredecessorResult2 <- sut
            .upsert(
              daDev,
              key,
              overridePredecessor = Some(
                SynchronizerPredecessor(daStable, CantonTimestamp.Epoch, isLateUpgrade = false)
              ),
            )
            .valueOrFail("set predecessor isLateUpgrade=false")
            .map(getData)

          queryAfterSetPredecessor2 <- queryData().valueOrFail("get data set predecessor2")

          _ = setPredecessorResult2 shouldBe queryAfterSetPredecessor2

          _ = setPredecessorResult2 shouldBe Data(
            Map(
              sequencerAlias1 -> Set(500, 600, 700),
              sequencerAlias2 -> Set(601),
            ),
            Some(false),
          )

        } yield succeed
      }

      "getActive return active synchronizer" in {
        for {
          sut <- mk

          unknown = sut.getActive(daName)
          _ = unknown.left.value shouldBe UnknownAlias(daName)

          _ <- sut
            .put(getConfig(daStable), Inactive, UnknownPhysicalSynchronizerId, None)
            .valueOrFail("put daStable")
          _ = sut
            .getActive(daName)
            .left
            .value shouldBe NoActiveSynchronizer(daName)

          _ <- sut
            .setStatus(
              daName,
              UnknownPhysicalSynchronizerId,
              NonEmpty(Set, Inactive: Status),
              Active,
            )
            .valueOrFail("set active da Unknown")
          _ = sut
            .getActive(daName)
            .value shouldBe StoredSynchronizerConnectionConfig(
            getConfig(daStable),
            Active,
            UnknownPhysicalSynchronizerId,
            None,
          )

          _ <- sut
            .setStatus(
              daName,
              UnknownPhysicalSynchronizerId,
              NonEmpty(Set, Active: Status),
              Inactive,
            )
            .valueOrFail("set inactive da Unknown")

          _ <- sut
            .put(getConfig(daDev), Active, KnownPhysicalSynchronizerId(daDev), None)
            .valueOrFail("put daDev")

          setStatusError <- sut
            .setStatus(
              daName,
              UnknownPhysicalSynchronizerId,
              NonEmpty(Set, Inactive: Status),
              Active,
            )
            .swap
            .valueOrFail("set active da Unknown")

          _ = setStatusError shouldBe AtMostOnePhysicalActive(
            daName,
            Set(KnownPhysicalSynchronizerId(daDev), UnknownPhysicalSynchronizerId),
          )

          _ = sut
            .getActive(daName)
            .value shouldBe StoredSynchronizerConnectionConfig(
            getConfig(daDev),
            Active,
            KnownPhysicalSynchronizerId(daDev),
            None,
          )

        } yield succeed
      }

      "getActiveAt return the synchronizer at the given timestamp" in {
        val predecessor1 = SynchronizerPredecessor(
          psid = daStable,
          upgradeTime = CantonTimestamp.ofEpochSecond(10),
          isLateUpgrade = false,
        )
        val predecessor1a = SynchronizerPredecessor(
          psid = daStable,
          upgradeTime = CantonTimestamp.ofEpochSecond(20),
          isLateUpgrade = false,
        )
        val predecessor2 = SynchronizerPredecessor(
          psid = daAlpha1,
          upgradeTime = CantonTimestamp.ofEpochSecond(60),
          isLateUpgrade = false,
        )
        val predecessor2a = SynchronizerPredecessor(
          psid = daAlpha1,
          upgradeTime = CantonTimestamp.ofEpochSecond(59),
          isLateUpgrade = false,
        )

        for {
          sut <- mk
          unknown = sut.getActiveAt(daId, CantonTimestamp.Epoch)

          _ <- sut
            .put(getConfig(daStable), Inactive, KnownPhysicalSynchronizerId(daStable), None)
            .valueOrFail("put daStable")
          daStableInactive = sut.getActiveAt(daId, CantonTimestamp.Epoch)

          _ <- sut
            .setStatus(
              daName,
              KnownPhysicalSynchronizerId(daStable),
              NonEmpty(Set, Inactive: Status),
              Active,
            )
            .valueOrFail("set active da Unknown")
          daStableActive = sut
            .getActiveAt(daId, CantonTimestamp.Epoch)
            .value

          _ <- sut
            .put(
              getConfig(daAlpha),
              LsuTarget,
              KnownPhysicalSynchronizerId(daAlpha),
              Some(predecessor1),
            )
            .valueOrFail("put da alpha")

          daStableActive2 = sut.getActiveAt(daId, CantonTimestamp.Epoch).value
          daAlphaNotActive2 = sut.getActiveAt(daId, predecessor1.upgradeTime.immediateSuccessor)

          _ <- sut
            .setStatus(
              daName,
              KnownPhysicalSynchronizerId(daStable),
              NonEmpty(Set, Active: Status),
              LsuSource,
            )
            .valueOrFail("set status stable source")
          daStableSource3 = sut.getActiveAt(daId, CantonTimestamp.Epoch).value
          daAlphaNotActive3 = sut.getActiveAt(daId, predecessor1.upgradeTime.immediateSuccessor)

          // Abort the LSU to daAlpha and try again with daAlpha1
          _ <- sut
            .setStatus(
              daName,
              KnownPhysicalSynchronizerId(daAlpha),
              NonEmpty(Set, LsuTarget: Status),
              Inactive,
            )
            .valueOrFail("set status alpha inactive")
          _ <- sut
            .setStatus(
              daName,
              KnownPhysicalSynchronizerId(daStable),
              NonEmpty(Set, LsuSource: Status),
              Active,
            )
            .valueOrFail("set status stable active again")
          daStableActive4 = sut.getActiveAt(daId, predecessor1.upgradeTime.plusSeconds(1)).value
          _ <- sut
            .put(
              getConfig(daAlpha1),
              LsuTarget,
              KnownPhysicalSynchronizerId(daAlpha1),
              Some(predecessor1a),
            )
            .valueOrFail("put daAlpha1")

          daStableActive5 = sut.getActiveAt(daId, predecessor1a.upgradeTime).value
          daAlpha1NotActive5 = sut.getActiveAt(daId, predecessor1a.upgradeTime.immediateSuccessor)

          _ <- sut
            .setStatus(
              daName,
              KnownPhysicalSynchronizerId(daStable),
              NonEmpty(Set, Active: Status),
              LsuSource,
            )
            .valueOrFail("set status stable source again")
          _ <- sut
            .setStatus(
              daName,
              KnownPhysicalSynchronizerId(daAlpha1),
              NonEmpty(Set, LsuTarget: Status),
              Active,
            )
            .valueOrFail("set status alpha1 active")
          daStableSource6 = sut.getActiveAt(daId, predecessor1a.upgradeTime).value
          daAlpha1Active6 = sut
            .getActiveAt(daId, predecessor1a.upgradeTime.immediateSuccessor)
            .value

          _ <- sut
            .put(
              getConfig(daDev),
              LsuTarget,
              KnownPhysicalSynchronizerId(daDev),
              Some(predecessor2),
            )
            .valueOrFail("put dev target")
          _ <- sut
            .setStatus(
              daName,
              KnownPhysicalSynchronizerId(daAlpha1),
              NonEmpty(Set, Active: Status),
              LsuSource,
            )
            .valueOrFail("set status alpha1 source")
          daStableSource7 = sut.getActiveAt(daId, predecessor1a.upgradeTime).value
          daAlpha1Source7 = sut.getActiveAt(daId, predecessor2.upgradeTime).value
          // Simulate a replacement LSU to dev1
          _ <- sut
            .deactivatePriorLsuTargets(daDev1)
            .valueOrFail("deactivate prior lsu targets dev1")
          _ <- sut
            .put(
              getConfig(daDev1),
              LsuTarget,
              KnownPhysicalSynchronizerId(daDev1),
              Some(predecessor2a),
            )
            .valueOrFail("put dev1 target")
          daAlpha1Source8 = sut.getActiveAt(daId, predecessor2a.upgradeTime).value
          daDev1Target8 = sut.getActiveAt(daId, predecessor2a.upgradeTime.immediateSuccessor)
          _ <- sut
            .setStatus(
              daName,
              KnownPhysicalSynchronizerId(daDev1),
              NonEmpty(Set, LsuTarget: Status),
              Active,
            )
            .valueOrFail("set status dev1 active")
          daStableSource9 = sut.getActiveAt(daId, predecessor1a.upgradeTime).value
          daAlpha1Source9 = sut.getActiveAt(daId, predecessor2a.upgradeTime).value
          daDev1Active9 = sut.getActiveAt(daId, predecessor2a.upgradeTime.immediateSuccessor).value

          // Now simulate a hard migration to acme
          _ <- sut
            .put(
              getConfig(acmeStable),
              HardMigratingTarget,
              KnownPhysicalSynchronizerId(acmeStable),
              None,
            )
            .valueOrFail("put acme")
          _ <- sut
            .setStatus(
              acmeName,
              KnownPhysicalSynchronizerId(acmeStable),
              NonEmpty(Set, HardMigratingTarget: Status),
              Active,
            )
            .valueOrFail("set status acme active")
          _ <- sut
            .setStatus(
              daName,
              KnownPhysicalSynchronizerId(daDev1),
              NonEmpty(Set, Active: Status),
              HardMigratingSource,
            )
            .valueOrFail("set status dev source")
          daStableSource10 = sut.getActiveAt(daId, predecessor1a.upgradeTime).value
          daAlpha1Source10 = sut.getActiveAt(daId, predecessor2a.upgradeTime).value
          daDevSource10 = sut.getActiveAt(daId, predecessor2a.upgradeTime.immediateSuccessor).value

          // Once the hard domain migration is over, the migrated-off synchronizer is inactive
          _ <- sut
            .setStatus(
              daName,
              KnownPhysicalSynchronizerId(daDev1),
              NonEmpty(Set, HardMigratingSource: Status),
              Inactive,
            )
            .valueOrFail("set status dev inactive")
          daStableInactive11 = sut.getActiveAt(daId, predecessor1a.upgradeTime)
          daAlpha1Inactive11 = sut.getActiveAt(daId, predecessor2a.upgradeTime)
          daDev1Inactive11 = sut.getActiveAt(daId, predecessor2a.upgradeTime.immediateSuccessor)
        } yield {
          unknown shouldBe Left(UnknownAlias(daName))
          daStableInactive shouldBe Left(NoActiveSynchronizer(daName))
          daStableActive shouldBe StoredSynchronizerConnectionConfig(
            getConfig(daStable),
            Active,
            KnownPhysicalSynchronizerId(daStable),
            None,
          )
          daStableActive2 shouldBe daStableActive
          daAlphaNotActive2 shouldBe Left(NoActiveSynchronizer(daName))
          daStableSource3 shouldBe StoredSynchronizerConnectionConfig(
            getConfig(daStable),
            LsuSource,
            KnownPhysicalSynchronizerId(daStable),
            None,
          )
          daAlphaNotActive3 shouldBe Left(NoActiveSynchronizer(daName))
          daStableActive4 shouldBe daStableActive
          daStableActive5 shouldBe daStableActive
          daAlpha1NotActive5 shouldBe Left(NoActiveSynchronizer(daName))
          daStableSource6 shouldBe daStableSource3
          daAlpha1Active6 shouldBe StoredSynchronizerConnectionConfig(
            getConfig(daAlpha1),
            Active,
            KnownPhysicalSynchronizerId(daAlpha1),
            Some(predecessor1a),
          )
          daStableSource7 shouldBe daStableSource3
          daAlpha1Source7 shouldBe StoredSynchronizerConnectionConfig(
            getConfig(daAlpha1),
            LsuSource,
            KnownPhysicalSynchronizerId(daAlpha1),
            Some(predecessor1a),
          )
          daAlpha1Source8 shouldBe daAlpha1Source7
          daDev1Target8 shouldBe Left(NoActiveSynchronizer(daName))
          daStableSource9 shouldBe daStableSource3
          daAlpha1Source9 shouldBe daAlpha1Source7
          daDev1Active9 shouldBe StoredSynchronizerConnectionConfig(
            getConfig(daDev1),
            Active,
            KnownPhysicalSynchronizerId(daDev1),
            Some(predecessor2a),
          )
          daStableSource10 shouldBe daStableSource3
          daAlpha1Source10 shouldBe daAlpha1Source7
          daDevSource10 shouldBe StoredSynchronizerConnectionConfig(
            getConfig(daDev1),
            HardMigratingSource,
            KnownPhysicalSynchronizerId(daDev1),
            Some(predecessor2a),
          )
          daStableInactive11 shouldBe Left(NoActiveSynchronizer(daName))
          daAlpha1Inactive11 shouldBe Left(NoActiveSynchronizer(daName))
          daDev1Inactive11 shouldBe Left(NoActiveSynchronizer(daName))
        }
      }
    }

    "deleting configs" should {
      "raise an error for unknown psids" in {
        for {
          sut <- mk
          resultE <- sut.delete(daStable).value
        } yield resultE shouldBe Left(UnknownPsid(daStable))
      }

      "work for any status" in {
        for {
          sut <- mk
          _ <- MonadUtil.sequentialTraverse(allStatuses)(status =>
            for {
              _ <- sut
                .put(getConfig(daStable), status, KnownPhysicalSynchronizerId(daStable), None)
                .valueOrFail("put daStable")
              _ = sut.get(daStable).valueOrFail("no config for daStable").status shouldBe status
              _ <- sut.delete(daStable).valueOrFail("deleting daStable")
              _ = sut.get(daStable).left.value shouldBe UnknownPsid(daStable)
            } yield ()
          )
        } yield succeed
      }
    }
  }
}
