// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block

import cats.data.EitherT
import com.digitalasset.canton.concurrent.FutureSupervisor
import com.digitalasset.canton.config.RequireTypes.{PositiveDouble, PositiveInt}
import com.digitalasset.canton.config.{
  CachingConfigs,
  DefaultProcessingTimeouts,
  ProcessingTimeout,
  TopologyConfig,
}
import com.digitalasset.canton.crypto.SynchronizerCryptoClient
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.environment.CantonNodeParameters
import com.digitalasset.canton.health.HealthComponent
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.logging.TracedLogger
import com.digitalasset.canton.resource.MemoryStorage
import com.digitalasset.canton.sequencer.admin.v30
import com.digitalasset.canton.sequencing.protocol.{
  AcknowledgeRequest,
  SequencerDeliverError,
  SignedContent,
}
import com.digitalasset.canton.sequencing.traffic.EventCostCalculator
import com.digitalasset.canton.synchronizer.block.*
import com.digitalasset.canton.synchronizer.block.BlockSequencerStateManager.ChunkState
import com.digitalasset.canton.synchronizer.block.data.memory.InMemorySequencerBlockStore
import com.digitalasset.canton.synchronizer.block.data.{BlockEphemeralState, BlockInfo}
import com.digitalasset.canton.synchronizer.block.update.{
  BlockProcessingParameters,
  BlockUpdate,
  BlockUpdateGenerator,
  OrderedBlockUpdate,
}
import com.digitalasset.canton.synchronizer.metrics.SequencerMetrics
import com.digitalasset.canton.synchronizer.sequencer.Sequencer.SignedSubmissionRequest
import com.digitalasset.canton.synchronizer.sequencer.block.BlockSequencerFactory.OrderingTimeFixMode
import com.digitalasset.canton.synchronizer.sequencer.config.{
  SequencerBatchingConfig,
  SequencerLsuConfig,
  SequencerNodeParameters,
  TimeAdvancingTopologyConfig,
}
import com.digitalasset.canton.synchronizer.sequencer.errors.SequencerError
import com.digitalasset.canton.synchronizer.sequencer.store.InMemorySequencerStore
import com.digitalasset.canton.synchronizer.sequencer.{BlockSequencerConfig, SequencerIntegration}
import com.digitalasset.canton.synchronizer.sequencing.traffic.store.memory.InMemoryTrafficPurchasedStore
import com.digitalasset.canton.synchronizer.sequencing.traffic.{
  RateLimitManagerTesting,
  SequencerRateLimitManagerImpl,
}
import com.digitalasset.canton.time.{Clock, SimClock}
import com.digitalasset.canton.topology.client.StoreBasedSynchronizerTopologyClient
import com.digitalasset.canton.topology.processing.{
  ApproximateTime,
  EffectiveTime,
  SequencedTime,
  TopologyTransactionTestFactory,
}
import com.digitalasset.canton.topology.store.TopologyStoreId.SynchronizerStore
import com.digitalasset.canton.topology.store.memory.InMemoryTopologyStore
import com.digitalasset.canton.topology.store.{NoPackageDependencies, ValidatedTopologyTransaction}
import com.digitalasset.canton.tracing.{TraceContext, Traced}
import com.digitalasset.canton.{BaseTest, HasExecutionContext, MockedNodeParameters}
import org.apache.pekko.NotUsed
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.scaladsl.{Flow, Keep, Source}
import org.apache.pekko.stream.{KillSwitch, KillSwitches, Materializer}
import org.scalatest.wordspec.AsyncWordSpec

import scala.concurrent.duration.DurationInt
import scala.concurrent.{Await, Future, Promise}

final class BlockSequencerTest
    extends AsyncWordSpec
    with BaseTest
    with HasExecutionContext
    with RateLimitManagerTesting {

  "BlockSequencer" should {
    "process a lot of blocks during catch up" in withEnv() { implicit env =>
      env.fakeBlockOrderer.completed.future.map(_ => succeed)
    }

    "save the pruning lower bound before pruning the traffic" in withEnv(
      interruptedPruneRateLimiter
    ) { env =>
      for {
        _ <- env.dbSequencerStore
          .registerMember(topologyTransactionFactory.sequencer1, CantonTimestamp.Epoch)
          .failOnShutdown
        status <- env.blockSequencer.pruningStatus.failOnShutdown
        pruneAt = status.safePruningTimestamp
        _ <- env.blockSequencer.prune(pruneAt).value.failOnShutdown
        lowerBound <- env.dbSequencerStore.fetchLowerBound().failOnShutdown
      } yield lowerBound.map(_._1) shouldBe Some(pruneAt)
    }
  }

  // Pruning the traffic is interrupted, as by a shutdown
  private def interruptedPruneRateLimiter: SequencerRateLimitManagerImpl =
    new SequencerRateLimitManagerImpl(
      defaultTrafficPurchasedManager,
      trafficConsumedStore,
      loggerFactory,
      timeouts,
      SequencerBatchingConfig(),
      SequencerMetrics.noop("sequencer-rate-limit-manager-test"),
      cryptoClient,
      testedProtocolVersion,
      sequencerTrafficConfig,
      eventCostCalculator = new EventCostCalculator(loggerFactory),
      lsuSequencingBounds = None,
    ) {
      override def prune(upToExclusive: CantonTimestamp)(implicit
          traceContext: TraceContext
      ): FutureUnlessShutdown[String] = FutureUnlessShutdown.abortedDueToShutdown
    }

  private val topologyTransactionFactory =
    new TopologyTransactionTestFactory(loggerFactory, executorService)

  private val N = 1_000_000

  private def withEnv[T](
      rateLimiter: => SequencerRateLimitManagerImpl = defaultRateLimiter
  )(test: Environment => Future[T]): Future[T] = {
    val env = new Environment(rateLimiter)
    complete {
      test(env)
    } lastly env.close()
  }

  private class Environment(rateLimiter: SequencerRateLimitManagerImpl) extends AutoCloseable {
    private val actorSystem = ActorSystem()
    implicit val materializer: Materializer = Materializer(actorSystem)

    private val synchronizerId = topologyTransactionFactory.synchronizerId1.toPhysical
    private val sequencer1 = topologyTransactionFactory.sequencer1
    private val topologyStore =
      new InMemoryTopologyStore(
        SynchronizerStore(synchronizerId),
        predecessor = None,
        testedProtocolVersion,
        loggerFactory,
        timeouts,
      )

    topologyStore
      .update(
        SequencedTime(CantonTimestamp.Epoch),
        EffectiveTime(CantonTimestamp.Epoch),
        removals = Map.empty,
        additions = Seq(
          topologyTransactionFactory.ns1k1_k1,
          topologyTransactionFactory.okmS1k7_k1,
          topologyTransactionFactory.dmp1_k1,
          topologyTransactionFactory.okm1bk5k1E_k1, // this one to allow verification of the sender's signature
        ).map(ValidatedTopologyTransaction(_, rejectionReason = None)),
      )
      .futureValueUS

    private val topologyClient = new StoreBasedSynchronizerTopologyClient(
      mock[Clock],
      defaultStaticSynchronizerParameters,
      topologyStore,
      NoPackageDependencies,
      topologyConfig = TopologyConfig(),
      DefaultProcessingTimeouts.testing,
      FutureSupervisor.Noop,
      loggerFactory,
    )
    topologyClient.updateHead(
      SequencedTime(CantonTimestamp.Epoch),
      EffectiveTime(CantonTimestamp.Epoch),
      ApproximateTime(CantonTimestamp.Epoch),
    )
    private val cryptoApi = SynchronizerCryptoClient.create(
      member = sequencer1,
      synchronizerId.logical,
      topologyClient,
      defaultStaticSynchronizerParameters,
      topologyTransactionFactory.syncCryptoClient.crypto,
      CachingConfigs.defaultPublicKeyConversionCache,
      DefaultProcessingTimeouts.testing,
      FutureSupervisor.Noop,
      loggerFactory,
    )

    private val balanceStore = new InMemoryTrafficPurchasedStore(loggerFactory)

    val fakeBlockOrderer = new FakeBlockOrderer(N)
    val sequencerMetrics = SequencerMetrics.noop("block-sequencer-test")
    private val fakeBlockSequencerStateManager = new FakeBlockSequencerStateManager
    val dbSequencerStore = new InMemorySequencerStore(
      testedProtocolVersion,
      sequencer1,
      loggerFactory,
      timeouts = timeouts,
      sequencerMetrics = sequencerMetrics,
    )
    private val storage = new MemoryStorage(loggerFactory, timeouts)
    private val store =
      new InMemorySequencerBlockStore(
        new InMemorySequencerStore(
          testedProtocolVersion,
          sequencer1,
          loggerFactory,
          timeouts = timeouts,
          sequencerMetrics = sequencerMetrics,
        ),
        loggerFactory,
      )

    val blockSequencer =
      new BlockSequencer(
        blockOrderer = fakeBlockOrderer,
        name = "test",
        cryptoApi = cryptoApi,
        sequencerId = sequencer1,
        fakeBlockSequencerStateManager,
        store,
        dbSequencerStore = dbSequencerStore,
        BlockSequencerConfig(),
        balanceStore,
        storage,
        FutureSupervisor.Noop,
        health = None,
        clock = new SimClock(loggerFactory = loggerFactory),
        blockRateLimitManager = rateLimiter,
        blockProcessingParameters = BlockProcessingParameters(
          orderingTimeFixMode = OrderingTimeFixMode.MakeStrictlyIncreasing,
          lsuSequencingBounds = None,
          parallelism = PositiveInt.two,
          enablePrevalidation = true,
          enableAsyncLoggingWithOutcome = false,
        ),
        parameters = SequencerNodeParameters(
          general = MockedNodeParameters.cantonNodeParameters(
            ProcessingTimeout()
          ),
          protocol = CantonNodeParameters.Protocol.Impl(
            devVersionSupport = false,
            alphaVersionSupport = false,
            betaVersionSupport = true,
            dontWarnOnDeprecatedPV = false,
          ),
          maxConfirmationRequestsBurstFactor = PositiveDouble.tryCreate(1.0),
          asyncWriter = AsyncWriterParameters(),
          timeAdvancingTopology = TimeAdvancingTopologyConfig(),
          delayRequestsBeforeLsuTrafficInit = false,
          lsuConfig = SequencerLsuConfig(),
          enablePrevalidation = true,
          enableAsyncSequencerLogging = false,
        ),
        metrics = SequencerMetrics.noop(this.getClass.getName),
        loggerFactory = loggerFactory,
        runtimeReady = FutureUnlessShutdown.unit,
      )

    override def close(): Unit = {
      blockSequencer.close()
      storage.close()
      topologyClient.close()
      topologyStore.close()
      materializer.shutdown()
      Await.result(actorSystem.terminate(), 10.seconds)
    }
  }

  class FakeBlockOrderer(n: Int) extends BlockOrderer {

    val completed: Promise[Unit] = Promise()

    override def subscribe()(implicit
        traceContext: TraceContext
    ): Source[Traced[RawLedgerBlock], KillSwitch] =
      Source
        .fromIterator { () =>
          LazyList
            .from(0)
            .takeWhile(_ < n)
            .map { i =>
              if (n == i + 1)
                completed.success(())
              Traced(
                RawLedgerBlock(
                  blockHeight = i.toLong,
                  baseSequencingTimeMicrosFromEpoch =
                    CantonTimestamp.Epoch.toMicros, // Not relevant for the test
                  Seq.empty,
                )
              )
            }
            .iterator
        }
        .viaMat(KillSwitches.single)(Keep.right)

    override def close(): Unit = ()

    // No need to implement these methods for the test
    override def send(signedSubmissionRequest: SignedSubmissionRequest)(implicit
        traceContext: TraceContext
    ): EitherT[Future, SequencerDeliverError, Unit] = ???
    override def health(implicit traceContext: TraceContext): Future[BlockOrdererHealthStatus] =
      ???
    override def acknowledge(signedAcknowledgeRequest: SignedContent[AcknowledgeRequest])(implicit
        traceContext: TraceContext
    ): EitherT[Future, SequencerDeliverError, Unit] = ???

    override def firstBlockHeight: Long = ???

    override def orderingTimeFixMode: OrderingTimeFixMode = ???

    override def sequencerSnapshotAdditionalInfo(
        timestamp: CantonTimestamp
    ): EitherT[Future, SequencerError, Option[v30.BftSequencerSnapshotAdditionalInfo]] = ???

    override def sequencingTime(implicit
        traceContext: TraceContext
    ): FutureUnlessShutdown[Option[CantonTimestamp]] = ???
  }

  class FakeBlockSequencerStateManager extends BlockSequencerStateManagerBase {
    override def processBlock(
        bug: BlockUpdateGenerator
    ): Flow[Traced[BlockEvents], Traced[OrderedBlockUpdate], NotUsed] =
      Flow[Traced[BlockEvents]].mapConcat(_ => Seq.empty)

    override def applyBlockUpdate(
        dbSequencerIntegration: SequencerIntegration
    ): Flow[Traced[BlockUpdate], Traced[CantonTimestamp], NotUsed] =
      Flow[Traced[BlockUpdate]].map(_.map(_ => CantonTimestamp.MinValue))

    override def getPersistenceHeadState
        : BlockSequencerStateManager.AccumulatedStatePersistingBlocks =
      BlockSequencerStateManager.AccumulatedStatePersistingBlocks(
        BlockInfo.initial,
        ChunkState.initial(BlockEphemeralState.empty),
      )

    override def getProcessingHeadState: BlockUpdateGenerator.AccumulatedStateProcessingBlocks = ???

    override def asyncWriterHealth: HealthComponent =
      new HealthComponent.AlwaysHealthyComponent(
        "fake-block-sequencer-async-writer",
        BlockSequencerTest.this.logger,
      )

    override protected def timeouts: ProcessingTimeout = BlockSequencerTest.this.timeouts
    override protected def logger: TracedLogger = BlockSequencerTest.this.logger

    // No need to implement these methods for the test
    override def waitForAcknowledgementToComplete(
        member: com.digitalasset.canton.topology.Member,
        timestamp: com.digitalasset.canton.data.CantonTimestamp,
    )(implicit
        traceContext: com.digitalasset.canton.tracing.TraceContext
    ): scala.concurrent.Future[Unit] = ???
  }
}
