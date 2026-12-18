// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.sequencing.client

import cats.data.EitherT
import cats.syntax.either.*
import cats.syntax.foldable.*
import com.daml.metrics.api.MetricsContext
import com.digitalasset.base.error.ErrorCode
import com.digitalasset.base.error.utils.DecodedCantonError
import com.digitalasset.canton.*
import com.digitalasset.canton.concurrent.Threading
import com.digitalasset.canton.config.RequireTypes.{
  NonNegativeDouble,
  NonNegativeInt,
  NonNegativeLong,
  Port,
  PositiveInt,
}
import com.digitalasset.canton.config.{
  DefaultProcessingTimeouts,
  LoggingConfig,
  ProcessingTimeout,
  SynchronizerTimeTrackerConfig,
  TestingConfigInternal,
}
import com.digitalasset.canton.crypto.provider.symbolic.SymbolicCrypto
import com.digitalasset.canton.crypto.signer.SyncCryptoSigner.SigningTimestampOverrides
import com.digitalasset.canton.crypto.{
  AsymmetricEncrypted,
  EncryptionAlgorithmSpec,
  Fingerprint,
  HashPurpose,
  SecureRandomness,
  SymmetricKeyScheme,
  SyncCryptoApi,
  SynchronizerCryptoClient,
  TestHash,
}
import com.digitalasset.canton.data.ViewType.TransactionViewType
import com.digitalasset.canton.data.{CantonTimestamp, SynchronizerPredecessor}
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.health.HealthComponent.AlwaysHealthyComponent
import com.digitalasset.canton.health.{HealthListener, HealthQuasiComponent}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{CloseContext, FutureUnlessShutdown, UnlessShutdown}
import com.digitalasset.canton.logging.pretty.{Pretty, PrettyInstances}
import com.digitalasset.canton.logging.{LogEntry, NamedLoggerFactory, SuppressionRule, TracedLogger}
import com.digitalasset.canton.metrics.{CommonMockMetrics, TrafficConsumptionMetrics}
import com.digitalasset.canton.networking.Endpoint
import com.digitalasset.canton.networking.grpc.{CantonGrpcUtil, GrpcError}
import com.digitalasset.canton.protocol.messages.{
  DefaultOpenEnvelope,
  EncryptedViewMessageUtils,
  UnsignedProtocolMessage,
}
import com.digitalasset.canton.protocol.{
  DynamicSynchronizerParametersLookup,
  StaticSynchronizerParameters,
  SynchronizerParametersLookup,
  TestSynchronizerParameters,
  ViewHash,
  v32,
}
import com.digitalasset.canton.sequencing.*
import com.digitalasset.canton.sequencing.client.SendAsyncClientError.SendAsyncClientResponseError
import com.digitalasset.canton.sequencing.client.SequencedEventValidationError.PreviousTimestampMismatch
import com.digitalasset.canton.sequencing.client.SequencerClient.CloseReason.{
  ClientShutdown,
  UnrecoverableError,
}
import com.digitalasset.canton.sequencing.client.SequencerClient.SequencerTransports
import com.digitalasset.canton.sequencing.client.SequencerClientSubscriptionError.{
  ApplicationHandlerException,
  EventValidationError,
}
import com.digitalasset.canton.sequencing.client.SequencerClientTest.SentSubmission
import com.digitalasset.canton.sequencing.client.SequencerSubscriptionError.{
  TrustAssumptionViolated,
  UnreachableTrustThreshold,
}
import com.digitalasset.canton.sequencing.client.SubscriptionCloseReason.{
  HandlerError,
  HandlerException,
}
import com.digitalasset.canton.sequencing.client.pool.Connection.ConnectionConfig
import com.digitalasset.canton.sequencing.client.pool.InternalSequencerConnection.{
  ConnectionAttributes,
  SequencerConnectionHealth,
}
import com.digitalasset.canton.sequencing.client.pool.SequencerConnectionPool.{
  SequencerConnectionPoolConfig,
  SequencerConnectionPoolError,
}
import com.digitalasset.canton.sequencing.client.pool.SequencerPenalties.PenaltyKind
import com.digitalasset.canton.sequencing.client.pool.{
  SequencerConnection,
  SequencerConnectionPool,
  SequencerConnectionWithPekkoSubscribe,
  SequencerPenalties,
}
import com.digitalasset.canton.sequencing.protocol.*
import com.digitalasset.canton.sequencing.traffic.{
  EventCostCalculator,
  TrafficConsumed,
  TrafficReceipt,
  TrafficStateController,
}
import com.digitalasset.canton.serialization.HasCryptographicEvidence
import com.digitalasset.canton.store.CursorPrehead.SequencerCounterCursorPrehead
import com.digitalasset.canton.store.SequencedEventStore.{
  ConnectionSequencedEvent,
  OrdinarySequencedEvent,
  SequencedEventWithTraceContext,
}
import com.digitalasset.canton.store.memory.{
  InMemorySendTrackerStore,
  InMemorySequencedEventStore,
  InMemorySequencerCounterTrackerStore,
}
import com.digitalasset.canton.store.{
  CursorPrehead,
  SequencedEventStore,
  SequencerCounterTrackerStore,
}
import com.digitalasset.canton.time.{
  MockTimeRequestSubmitter,
  NonNegativeFiniteDuration,
  SimClock,
  SynchronizerTimeTracker,
}
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.DefaultTestIdentities.{mediatorId, participant1}
import com.digitalasset.canton.topology.client.{SynchronizerTopologyClient, TopologySnapshot}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.Mutex
import com.digitalasset.canton.util.PekkoUtil.syntax.*
import com.digitalasset.canton.version.{
  IgnoreInSerializationTestExhaustivenessCheck,
  ProtocolVersion,
  RepresentativeProtocolVersion,
}
import com.digitalasset.nonempty.NonEmpty
import com.google.common.annotations.VisibleForTesting
import com.google.protobuf.ByteString
import io.grpc.Status
import org.apache.pekko.NotUsed
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.scaladsl.{Keep, Source}
import org.apache.pekko.stream.{BoundedSourceQueue, Materializer, QueueOfferResult}
import org.scalatest
import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.{Assertion, BeforeAndAfterAll}
import org.slf4j.event.Level

import java.time.temporal.ChronoUnit
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicLong, AtomicReference}
import scala.annotation.tailrec
import scala.concurrent.duration.{Duration, DurationInt}
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.jdk.CollectionConverters.*
import scala.jdk.DurationConverters.ScalaDurationOps
import scala.util.{Failure, Success}

final class SequencerClientTest
    extends AnyWordSpec
    with BaseTest
    with HasExecutionContext
    with CloseableTest
    with BeforeAndAfterAll
    with ProtocolVersionChecksAnyWordSpec {

  private lazy val metrics = CommonMockMetrics.sequencerClient
  private lazy val deliver: Deliver[Batch[Nothing]] =
    SequencerTestUtils.mockDeliver(
      CantonTimestamp.Epoch,
      synchronizerId = DefaultTestIdentities.physicalSynchronizerId,
    )
  private lazy val signedDeliver: ConnectionSerializedEvent =
    ConnectionSequencedEvent(SequencerTestUtils.sign(deliver))(traceContext)
  private lazy val storedDeliver: OrdinarySerializedEvent =
    OrdinarySequencedEvent(
      SequencerCounter(42),
      SequencerTestUtils.aggregate(signedDeliver.signedEvent),
    )(traceContext)

  private lazy val nextDeliver: Deliver[Batch[Nothing]] = SequencerTestUtils.mockDeliver(
    timestamp = CantonTimestamp.ofEpochSecond(1),
    previousTimestamp = Some(CantonTimestamp.Epoch),
    synchronizerId = DefaultTestIdentities.physicalSynchronizerId,
  )
  private lazy val deliver44: Deliver[Batch[Nothing]] = SequencerTestUtils.mockDeliver(
    timestamp = CantonTimestamp.ofEpochSecond(2),
    previousTimestamp = Some(CantonTimestamp.ofEpochSecond(1)),
    synchronizerId = DefaultTestIdentities.physicalSynchronizerId,
  )
  private lazy val deliver45: Deliver[Batch[Nothing]] = SequencerTestUtils.mockDeliver(
    timestamp = CantonTimestamp.ofEpochSecond(3),
    previousTimestamp = Some(CantonTimestamp.ofEpochSecond(2)),
    synchronizerId = DefaultTestIdentities.physicalSynchronizerId,
  )

  private var actorSystem: ActorSystem = _
  private lazy val materializer: Materializer = Materializer(actorSystem)
  private lazy val topologyWithTrafficControl =
    TestingTopology(Set(DefaultTestIdentities.physicalSynchronizerId))
      .withSimpleParticipants(participant1)
      .withDynamicSynchronizerParameters(
        DefaultTestIdentities.defaultDynamicSynchronizerParameters.tryUpdate(
          trafficControlParameters = Some(
            TrafficControlParameters(
              maxBaseTrafficAmount = NonNegativeLong.zero
            )
          )
        ),
        validFrom = CantonTimestamp.MinValue,
      )
      .build()
      .forOwnerAndSynchronizer(participant1)

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    actorSystem = ActorSystem("SequencerClientTest")
  }

  override def afterAll(): Unit = {
    actorSystem.terminate().futureValue
    super.afterAll()
  }

  private def deliver(i: Long): Deliver[Batch[Nothing]] = SequencerTestUtils.mockDeliver(
    timestamp = CantonTimestamp.Epoch.plusSeconds(i),
    previousTimestamp = if (i > 1) Some(CantonTimestamp.Epoch.plusSeconds(i - 1)) else None,
    DefaultTestIdentities.physicalSynchronizerId,
  )

  private lazy val alwaysSuccessfulHandler: PossiblyIgnoredApplicationHandler[ClosedEnvelope] =
    ApplicationHandler.success(UnthrottledAsync.immediate)
  private lazy val failureException = new IllegalArgumentException("application handler failed")
  private lazy val alwaysFailingHandler: PossiblyIgnoredApplicationHandler[ClosedEnvelope] =
    ApplicationHandler.create("always-fails")(_ =>
      HandlerResult.synchronous(FutureUnlessShutdown.failed(failureException))
    )

  private def sequencerClient(factory: EnvFactory[SequencerClient]): Unit = {
    "subscribe" should {
      "throws if more than one handler is subscribed" in {
        val env = factory.create()
        env.subscribeAfter().futureValueUS

        val assertions: Seq[LogEntry => scalatest.Assertion] =
          Seq(
            _.errorMessage shouldBe "An internal error has occurred.",
            { logEntry =>
              logEntry.errorMessage shouldBe "Sequencer subscription failed"
              logEntry.throwable.value.getMessage should (include(
                "Post aggregation handler already exists"
              ) or include("sequencer client already has a running subscription"))
            },
          )
        loggerFactory.assertLogs(
          env
            .subscribeAfter(CantonTimestamp.MinValue, alwaysSuccessfulHandler)
            .failed
            .futureValueUS,
          assertions*
        ) shouldBe a[RuntimeException]
        env.client.close()
      }

      "with no recorded events subscription should begin from None" in {
        val env = factory.create()
        env.subscribeAfter().futureValueUS
        val requestedTimestamp = env.subscriber.value.request.timestamp
        requestedTimestamp shouldBe None
      }

      "starts subscription at last stored event (for fork verification)" in {
        val env = factory.create(storedEvents = Seq(deliver))
        env.subscribeAfter().futureValueUS
        val startTimestamp = env.subscriber.value.request.timestamp
        startTimestamp shouldBe Some(deliver.timestamp)
        env.client.close()
      }

      "doesn't give prior event to the application handler" in {
        val validated = new AtomicBoolean()
        val processed = new AtomicBoolean()
        val env = factory.create(
          eventValidator = new SequencedEventValidator {
            override def validate(
                priorEvent: Option[ProcessingSerializedEvent],
                event: MaybeCompressedSerializedEvent,
                sequencerId: SequencerId,
            )(implicit
                traceContext: TraceContext
            ): EitherT[
              FutureUnlessShutdown,
              SequencedEventValidationError[Nothing],
              ConnectionSerializedEvent,
            ] = {
              validated.set(true)
              eventAlwaysValid.validate(priorEvent, event, sequencerId)
            }

            override def validateOnReconnect(
                priorEvent: Option[ProcessingSerializedEvent],
                reconnectEvent: MaybeCompressedSerializedEvent,
                sequencerId: SequencerId,
            )(implicit
                traceContext: TraceContext
            ): EitherT[
              FutureUnlessShutdown,
              SequencedEventValidationError[Nothing],
              ConnectionSerializedEvent,
            ] =
              validate(priorEvent, reconnectEvent, sequencerId)

            override def validatePekko[E: Pretty](
                subscription: SequencerSubscriptionPekko[E],
                priorReconnectEvent: Option[SequencedSerializedEvent],
                sequencerId: SequencerId,
            )(implicit
                traceContext: TraceContext
            ): SequencerSubscriptionPekko[SequencedEventValidationError[E]] = {
              val SequencerSubscriptionPekko(source, health) =
                eventAlwaysValid.validatePekko(subscription, priorReconnectEvent, sequencerId)
              val observeValidation = source.map { x =>
                validated.set(true)
                x
              }
              SequencerSubscriptionPekko(observeValidation, health)
            }

            override def close(): Unit = ()
          },
          storedEvents = Seq(deliver),
        )

        val testF = for {
          _ <- env.subscribeAfter(
            deliver.timestamp,
            ApplicationHandler.create("") { events =>
              processed.set(true)
              alwaysSuccessfulHandler(events)
            },
          )
          _ = env.subscriber.value.request.timestamp shouldBe Some(deliver.timestamp)
          _ <- env.subscriber.value.sendToHandler(signedDeliver)
        } yield {
          eventually() {
            validated.get() shouldBe true
          }
          processed.get() shouldBe false
        }

        testF.futureValueUS
        env.client.close()
      }

      "picks the last prior event" in {
        val triggerNextDeliverHandling = new AtomicBoolean()
        val env = factory.create(storedEvents = Seq(deliver, nextDeliver, deliver44))
        val testF = for {
          _ <- env.subscribeAfter(
            nextDeliver.timestamp.immediatePredecessor,
            ApplicationHandler.create("") { events =>
              if (events.value.exists(_.timestamp == nextDeliver.timestamp)) {
                triggerNextDeliverHandling.set(true)
              }
              HandlerResult.done
            },
          )
        } yield ()

        testF.futureValueUS
        triggerNextDeliverHandling.get shouldBe true
        env.client.close()
      }

      "replays messages from the SequencedEventStore" in {
        val processedEvents = new ConcurrentLinkedQueue[CantonTimestamp]

        val env = factory.create(storedEvents = Seq(deliver, nextDeliver, deliver44))
        env
          .subscribeAfter(
            deliver.timestamp,
            ApplicationHandler.create("") { events =>
              events.value.foreach(event => processedEvents.add(event.timestamp))
              alwaysSuccessfulHandler(events)
            },
          )
          .futureValueUS

        processedEvents.iterator().asScala.toSeq shouldBe Seq(
          nextDeliver.timestamp,
          deliver44.timestamp,
        )
        env.client.close()
      }

      "propagates errors during replay" in {
        val syncError =
          ApplicationHandlerException(
            failureException,
            nextDeliver.timestamp,
            nextDeliver.timestamp,
          )
        val syncExc = SequencerClientSubscriptionException(syncError)

        val env = factory.create(storedEvents = Seq(deliver, nextDeliver))

        loggerFactory.assertLogs(
          env.subscribeAfter(deliver.timestamp, alwaysFailingHandler).failed.futureValueUS,
          logEntry => {
            logEntry.errorMessage should include(
              s"Synchronous event processing failed for event batch with sequencing timestamps ${nextDeliver.timestamp} to ${nextDeliver.timestamp}"
            )
            logEntry.throwable shouldBe Some(failureException)
          },
          logEntry => {
            logEntry.errorMessage should include("Sequencer subscription failed")
            logEntry.throwable.value shouldBe syncExc
          },
        ) shouldBe syncExc
        env.client.close()
      }

      "throttle message batches" in {
        val counter = new AtomicInteger(0)
        val maxSeenCounter = new AtomicInteger(0)
        val maxSequencerCounter = new AtomicLong(0L)
        val lock = Mutex()
        val env = factory.create(
          initializeCounterAllocatorTo = Some(SequencerCounter(0)),
          options = SequencerClientConfig(
            eventInboxSize = PositiveInt.tryCreate(1),
            maximumInFlightEventBatches = PositiveInt.tryCreate(5),
          ),
        )

        env
          .subscribeAfter(
            CantonTimestamp.Epoch,
            ApplicationHandler.create("test-handler-throttling") { e =>
              val firstSc = e.value.head.counter
              val lastSc = e.value.last.counter
              logger.debug(s"Processing batch of events $firstSc to $lastSc")
              HandlerResult.asynchronousUnit(
                FutureUnlessShutdown.outcomeF(Future {
                  {
                    lock.exclusive {
                      val incrementedCounter = counter.incrementAndGet()
                      maxSeenCounter.updateAndGet(_.max(incrementedCounter)).discard
                    }
                  }
                  Threading.sleep(100)
                  counter.decrementAndGet().discard
                  maxSequencerCounter.updateAndGet(_ max lastSc.unwrap).discard
                }(SequencerClientTest.this.executorService))
              )
            },
          )
          .futureValueUS

        for (i <- 1 to 100) {
          env.subscriber.value.sendToHandler(deliver(i.toLong)).futureValueUS
        }

        eventually() {
          maxSequencerCounter.get shouldBe 100
        }

        maxSeenCounter.get() shouldBe 5
        env.client.close()
      }

      "time limit the synchronous application handler" in {
        val env = factory.create(
          initializeCounterAllocatorTo = Some(SequencerCounter(41)),
          storedEvents = Seq(deliver, nextDeliver, deliver44),
        )
        val promise = Promise[AsyncResult[UnthrottledAsync]]()

        val testF = loggerFactory.assertLogs(
          env.subscribeAfter(
            nextDeliver.timestamp.immediatePredecessor,
            ApplicationHandler.create("long running synchronous handler") { _ =>
              env.clock.advance(
                java.time.Duration.of(
                  DefaultProcessingTimeouts.testing.sequencedEventProcessingBound.asFiniteApproximation.toNanos,
                  ChronoUnit.NANOS,
                )
              )
              FutureUnlessShutdown.outcomeF(promise.future)
            },
          ),
          _.errorMessage should include(
            "Processing of event batch with sequencing timestamps 1970-01-01T00:00:01Z to 1970-01-01T00:00:02Z started at 1970-01-01T00:00:00Z did not complete by 1970-01-02T00:00:00Z"
          ),
        )

        // After the timeout has been logged as an error, complete the application handler so that the test can shut down gracefully.
        promise.success(AsyncResult.immediate)
        testF.futureValueUS
        env.client.close()
      }

      "time limit the asynchronous application handler" in {
        val env = factory.create(
          initializeCounterAllocatorTo = Some(SequencerCounter(41)),
          storedEvents = Seq(deliver, nextDeliver, deliver44),
        )
        val promise = Promise[Unit]()

        val testF = loggerFactory.assertLogs(
          env.subscribeAfter(
            nextDeliver.timestamp.immediatePredecessor,
            ApplicationHandler.create("long running asynchronous handler") { _ =>
              env.clock.advance(
                java.time.Duration.of(
                  DefaultProcessingTimeouts.testing.sequencedEventProcessingBound.asFiniteApproximation.toNanos,
                  ChronoUnit.NANOS,
                )
              )
              HandlerResult.asynchronousUnit(FutureUnlessShutdown.outcomeF(promise.future))
            },
          ),
          _.errorMessage should include(
            "Processing of event batch with sequencing timestamps 1970-01-01T00:00:01Z to 1970-01-01T00:00:02Z started at 1970-01-01T00:00:00Z did not complete by 1970-01-02T00:00:00Z"
          ),
        )

        // After the timeout has been logged as an error, complete the application handler so that the test can shut down gracefully.
        promise.success(())
        testF.futureValueUS
        env.client.close()
      }
    }
  }

  def richSequencerClient(): Unit = {
    "subscribe" should {
      "stores the event in the SequencedEventStore" in {
        val env = RichEnvFactory.create(
          initializeCounterAllocatorTo = Some(SequencerCounter(41))
        )
        import env.*
        val storedEventF = for {
          _ <- env.subscribeAfter()
          _ <- subscriber.value.sendToHandler(signedDeliver)
          _ <- client.flush()
          storedEvent <- sequencedEventStore.sequencedEvents()
        } yield storedEvent

        storedEventF.futureValueUS shouldBe Seq(
          storedDeliver
        )
        env.client.close()
      }

      "stores the event even if the handler fails" in {
        val env = RichEnvFactory.create(
          initializeCounterAllocatorTo = Some(SequencerCounter(41))
        )
        import env.*
        val storedEventF = for {
          _ <- env.subscribeAfter(eventHandler = alwaysFailingHandler)
          _ <- loggerFactory.assertLogs(
            for {
              _ <- subscriber.value.sendToHandler(signedDeliver)
              _ <- client.flush()
            } yield (),
            logEntry => {
              logEntry.errorMessage should be(
                "Synchronous event processing failed for event batch with sequencing timestamps 1970-01-01T00:00:00Z to 1970-01-01T00:00:00Z."
              )
              logEntry.throwable.value shouldBe failureException
            },
          )
          storedEvent <- sequencedEventStore.sequencedEvents()
        } yield storedEvent

        storedEventF.futureValueUS shouldBe Seq(
          storedDeliver
        )
        env.client.close()
      }

      "keeps retrying if the subscription closes due to an event validation error" in {
        val error = EventValidationError(
          PreviousTimestampMismatch(
            receivedPreviousTimestamp = Some(CantonTimestamp.ofEpochSecond(666)),
            expectedPreviousTimestamp = Some(CantonTimestamp.Epoch),
          )
        )

        val env = RichEnvFactory.create()
        import env.*
        val testF = for {
          _ <- env.subscribeAfter(CantonTimestamp.MinValue, alwaysSuccessfulHandler)
          subscription = subscriber
            // we know the sequencer subscription is using this type
            .map(_.subscription.asInstanceOf[MockSubscription[SequencerClientSubscriptionError]])
            .value
        } yield loggerFactory.assertEventuallyLogsSeq(SuppressionRule.LevelAndAbove(Level.WARN))(
          subscription.closeSubscription(error),
          logs => {
            forExactly(1, logs)(
              _.warningMessage should include(
                s"Closing sequencer subscription due to event validation error: $error"
              )
            )
            forExactly(1, logs)(_.shouldBeCantonError(TrustAssumptionViolated.code))
            forExactly(1, logs)(_.shouldBeCantonError(UnreachableTrustThreshold.code))
          },
        )
        testF.futureValueUS

        // The sequencer is penalized, and the client is not completed
        eventually() {
          pool.connectionPenalties.get(DefaultTestIdentities.daSequencerId).map(_.value) shouldBe
            Some(10.0)
        }
        client.completion.unwrap.isCompleted shouldBe false
        client.close()
        succeed
      }

      "completes the sequencer client if the application handler fails" in {
        val error = new RuntimeException("failed handler")
        val syncError = ApplicationHandlerException(error, deliver.timestamp, deliver.timestamp)
        val handler: PossiblyIgnoredApplicationHandler[ClosedEnvelope] =
          ApplicationHandler.create("async-failure")(_ =>
            FutureUnlessShutdown.failed[AsyncResult[UnthrottledAsync]](error)
          )

        val env = RichEnvFactory.create(
          initializeCounterAllocatorTo = Some(SequencerCounter(41))
        )
        import env.*
        val fatalHealthObserved = new AtomicBoolean(false)
        client.healthComponent.registerOnHealthChange(
          HealthListener("fatal-health-observer") {
            if (client.healthComponent.getState.isFatal) fatalHealthObserved.set(true)
          }
        )
        val closeReasonF = for {
          _ <- env.subscribeAfter(CantonTimestamp.MinValue, handler)
          closeReason <- loggerFactory.assertLogs(
            for {
              _ <- subscriber.value.sendToHandler(deliver)
              // Send the next event so that the client notices that an error has occurred.
              _ <- client.flush()
              _ <- subscriber.value.sendToHandler(nextDeliver)
              // wait until the subscription is closed (will emit an error)
              closeReason <- client.completion
            } yield closeReason,
            logEntry => {
              logEntry.errorMessage should be(
                s"Synchronous event processing failed for event batch with sequencing timestamps ${deliver.timestamp} to ${deliver.timestamp}."
              )
              logEntry.throwable shouldBe Some(error)
            },
            _.errorMessage should include(
              s"Permanently closing sequencer subscription due to application handler exception (this indicates a bug): $syncError"
            ),
          )

        } yield {
          // The client cannot recover by itself, so it reports a fatal health (e.g. to the liveness of mediators),
          // before closing overrides it
          fatalHealthObserved.get shouldBe true
          client.close() // make sure that we can still close the sequencer client
          closeReason
        }

        closeReasonF.futureValueUS should matchPattern {
          case e: UnrecoverableError
              if e.cause == s"application handler returned error: $syncError" =>
        }
      }

      "completes the sequencer client if the application handler shuts down synchronously" in {
        val handler: PossiblyIgnoredApplicationHandler[ClosedEnvelope] =
          ApplicationHandler.create("shutdown")(_ => FutureUnlessShutdown.abortedDueToShutdown)

        val env = RichEnvFactory.create(
          initializeCounterAllocatorTo = Some(SequencerCounter(41))
        )
        import env.*
        val closeReasonF = for {
          _ <- env.subscribeAfter(eventHandler = handler)
          closeReason <- {
            for {
              _ <- subscriber.value.sendToHandler(deliver)
              // Send the next event so that the client notices that an error has occurred.
              _ <- client.flush()
              _ <- subscriber.value.sendToHandler(nextDeliver)
              closeReason <- client.completion
            } yield closeReason
          }
        } yield {
          client.close() // make sure that we can still close the sequencer client
          closeReason
        }

        closeReasonF.futureValueUS shouldBe ClientShutdown
      }

      "completes the sequencer client if asynchronous event processing fails" in {
        val error = new RuntimeException("asynchronous failure")
        val asyncFailure = HandlerResult.asynchronous(FutureUnlessShutdown.failed(error))
        val asyncException =
          ApplicationHandlerException(error, deliver.timestamp, deliver.timestamp)

        val env = RichEnvFactory.create(
          initializeCounterAllocatorTo = Some(SequencerCounter(41))
        )
        import env.*
        val closeReasonF = for {
          _ <- env.subscribeAfter(
            eventHandler = ApplicationHandler.create("async-failure")(_ => asyncFailure)
          )
          closeReason <- loggerFactory.assertLogs(
            for {
              _ <- subscriber.value.sendToHandler(deliver)
              // Make sure that the asynchronous error has been noticed
              // We intentionally do two flushes. The first captures `handleReceivedEventsUntilEmpty` completing.
              // During this it may addToFlush a future for capturing `asyncSignalledF` however this may occur
              // after we've called `flush` and therefore won't guarantee completing all processing.
              // So our second flush will capture `asyncSignalledF` for sure.
              _ <- client.flush()
              _ <- client.flush()
              // Send the next event so that the client notices that an error has occurred.
              _ <- subscriber.value.sendToHandler(nextDeliver)
              _ <- client.flush()
              // wait until client completed (will write an error)
              closeReason <- client.completion
              _ = client.close() // make sure that we can still close the sequencer client
            } yield closeReason,
            logEntry => {
              logEntry.errorMessage should include(
                s"Asynchronous event processing failed for event batch with sequencing timestamps ${deliver.timestamp} to ${deliver.timestamp}"
              )
              logEntry.throwable shouldBe Some(error)
            },
            _.errorMessage should include(
              s"Permanently closing sequencer subscription due to application handler exception (this indicates a bug): $asyncException"
            ),
          )
        } yield closeReason

        closeReasonF.futureValueUS should matchPattern {
          case e: UnrecoverableError
              if e.cause == s"application handler returned error: $asyncException" =>
        }
      }

      "completes the sequencer client if unthrottled async event processing fails" in {
        val error = new RuntimeException("asynchronous failure")
        val asyncFailure = HandlerResult.asynchronous(
          FutureUnlessShutdown.pure(UnthrottledAsync(FutureUnlessShutdown.failed(error)))
        )
        val asyncException =
          ApplicationHandlerException(error, deliver.timestamp, deliver.timestamp)

        val env = RichEnvFactory.create(
          initializeCounterAllocatorTo = Some(SequencerCounter(41))
        )
        import env.*
        val closeReasonF = for {
          _ <- env.subscribeAfter(
            eventHandler = ApplicationHandler.create("async-failure")(_ => asyncFailure)
          )
          closeReason <- loggerFactory.assertLogs(
            for {
              _ <- subscriber.value.sendToHandler(deliver)
              // Make sure that the asynchronous error has been noticed
              // We intentionally do two flushes. The first captures `handleReceivedEventsUntilEmpty` completing.
              // During this it may addToFlush a future for capturing `asyncSignalledF` however this may occur
              // after we've called `flush` and therefore won't guarantee completing all processing.
              // So our second flush will capture `asyncSignalledF` for sure.
              _ <- client.flush()
              _ <- client.flush()
              // Send the next event so that the client notices that an error has occurred.
              _ <- subscriber.value.sendToHandler(nextDeliver)
              _ <- client.flush()
              // wait until client completed (will write an error)
              closeReason <- client.completion
              _ = client.close() // make sure that we can still close the sequencer client
            } yield closeReason,
            logEntry => {
              logEntry.errorMessage should include(
                s"Unthrottled event processing failed for event batch with sequencing timestamps ${deliver.timestamp} to ${deliver.timestamp}"
              )
              logEntry.throwable shouldBe Some(error)
            },
            _.errorMessage should include(
              s"Permanently closing sequencer subscription due to application handler exception (this indicates a bug): $asyncException"
            ),
          )
        } yield closeReason

        closeReasonF.futureValueUS should matchPattern {
          case e: UnrecoverableError
              if e.cause == s"application handler returned error: $asyncException" =>
        }
      }

      "completes the sequencer client if asynchronous event processing shuts down" in {
        val asyncShutdown = HandlerResult.asynchronous(FutureUnlessShutdown.abortedDueToShutdown)

        val env = RichEnvFactory.create(
          initializeCounterAllocatorTo = Some(SequencerCounter(41))
        )
        import env.*
        val closeReasonF = for {
          _ <- env.subscribeAfter(
            CantonTimestamp.MinValue,
            ApplicationHandler.create("async-shutdown")(_ => asyncShutdown),
          )
          closeReason <- {
            for {
              _ <- subscriber.value.sendToHandler(deliver)
              _ <- client.flushClean() // Make sure that the asynchronous error has been noticed
              // Send the next event so that the client notices that an error has occurred.
              _ <- subscriber.value.sendToHandler(nextDeliver)
              _ <- client.flush()
              closeReason <- client.completion
            } yield closeReason
          }
        } yield {
          client.close() // make sure that we can still close the sequencer client
          closeReason
        }

        closeReasonF.futureValueUS shouldBe ClientShutdown
      }

      "completes the sequencer client if unthrottled async event processing shuts down" in {
        val asyncShutdown = HandlerResult.asynchronous(
          FutureUnlessShutdown.pure(UnthrottledAsync(FutureUnlessShutdown.abortedDueToShutdown))
        )

        val env = RichEnvFactory.create(
          initializeCounterAllocatorTo = Some(SequencerCounter(41))
        )
        import env.*
        val closeReasonF = for {
          _ <- env.subscribeAfter(
            CantonTimestamp.MinValue,
            ApplicationHandler.create("async-shutdown")(_ => asyncShutdown),
          )
          closeReason <- {
            for {
              _ <- subscriber.value.sendToHandler(deliver)
              _ <- client.flushClean() // Make sure that the asynchronous error has been noticed
              // Send the next event so that the client notices that an error has occurred.
              _ <- subscriber.value.sendToHandler(nextDeliver)
              _ <- client.flush()
              closeReason <- client.completion
            } yield closeReason
          }
        } yield {
          client.close() // make sure that we can still close the sequencer client
          closeReason
        }

        closeReasonF.futureValueUS shouldBe ClientShutdown
      }

      "invokes exit on fatal error handler due to a fatal error" in {
        val error = ApplicationHandlerException(
          new RuntimeException("failed handler"),
          CantonTimestamp.Epoch,
          CantonTimestamp.Epoch,
        )

        var errorReport: String = "not reported"
        def mockExitOnFatalError(message: String, logger: TracedLogger)(
            traceContext: TraceContext
        ): Unit = {
          logger.info(s"Reporting mock fatal/exit error $message")(traceContext)
          errorReport = message
        }

        val env = RichEnvFactory.create(mockExitOnFatalErrorO = Some(mockExitOnFatalError))
        import env.*
        val closeReasonF = for {
          _ <- env.subscribeAfter(CantonTimestamp.MinValue, alwaysSuccessfulHandler)
          subscription = subscriber
            // we know the resilient sequencer subscription is using this type
            .map(_.subscription.asInstanceOf[MockSubscription[SequencerClientSubscriptionError]])
            .value
          closeReason <- loggerFactory.assertLogs(
            {
              subscription.closeSubscription(error)
              client.completion
            },
            _.errorMessage should include(
              s"Permanently closing sequencer subscription due to application handler exception (this indicates a bug): $error"
            ),
          )
        } yield closeReason

        closeReasonF.futureValueUS should matchPattern {
          case e: UnrecoverableError if e.cause == s"application handler returned error: $error" =>
        }
        env.client.close()
        // The connection pool, unlike the ResilientSequencerSubscription, does not use a `maybeExitOnFatalError`
        // (see `maybeExitOnFatalError` in SequencerClient).
      }

      "acknowledgeSigned should take upgrade time into account" in {
        def test(usePredecessor: Boolean) = {
          val psid = DefaultTestIdentities.physicalSynchronizerId
          val nextPSid = psid.incrementSerial.value

          val upgradeTime = CantonTimestamp.now()
          val synchronizerPredecessor =
            Option.when(usePredecessor)(
              SynchronizerPredecessor(psid, upgradeTime, isLateUpgrade = false)
            )

          val env = RichEnvFactory.create(
            psid = nextPSid,
            synchronizerPredecessor = synchronizerPredecessor,
          )

          val res = for {
            _ <- env.client.acknowledgeSigned(upgradeTime.immediatePredecessor).value
            _ <- env.client.acknowledgeSigned(upgradeTime).value
            _ <- env.client.acknowledgeSigned(upgradeTime.immediateSuccessor).value

            expectedAcknowledgedTimestamps =
              if (usePredecessor) {
                // The predecessor and upgradeTime are not acknowledged because it is before the upgraded (so belongs to old synchronizer)
                Set(upgradeTime.immediateSuccessor)
              } else
                Set(upgradeTime.immediatePredecessor, upgradeTime, upgradeTime.immediateSuccessor)

            acknowledgedTimestamps = env.pool.acknowledgedTimestamps.get

            _ = acknowledgedTimestamps shouldBe expectedAcknowledgedTimestamps

          } yield ()

          res.futureValueUS

          env.client.close()
        }

        test(usePredecessor = false)
        test(usePredecessor = true)
      }
    }

    "subscribeTracking" should {
      "updates sequencer counter prehead" in {
        val env = RichEnvFactory.create(
          initializeCounterAllocatorTo = Some(SequencerCounter(41))
        )
        import env.*
        val preHeadF = for {
          _ <- client.subscribeTracking(
            sequencerCounterTrackerStore,
            alwaysSuccessfulHandler,
            timeTracker,
          )
          _ <- subscriber.value.sendToHandler(signedDeliver)
          _ <- client.flushClean()
          preHead <- sequencerCounterTrackerStore.preheadSequencerCounter
        } yield preHead.value

        preHeadF.futureValueUS shouldBe CursorPrehead(SequencerCounter(42), deliver.timestamp)
        client.close()
      }

      "replays from the sequencer counter prehead" in {
        val processedEvents = new ConcurrentLinkedQueue[SequencerCounter]
        val env = RichEnvFactory.create(
          initializeCounterAllocatorTo = Some(SequencerCounter(41)),
          storedEvents = Seq(deliver, nextDeliver, deliver44, deliver45),
          cleanPrehead = Some(CursorPrehead(SequencerCounter(43), nextDeliver.timestamp)),
        )
        import env.*
        val preheadF = for {
          _ <- client.subscribeTracking(
            sequencerCounterTrackerStore,
            ApplicationHandler.create("") { events =>
              events.value.foreach(event => processedEvents.add(event.counter))
              alwaysSuccessfulHandler(events)
            },
            timeTracker,
          )
          _ <- client.flushClean()
          prehead <-
            sequencerCounterTrackerStore.preheadSequencerCounter
        } yield prehead.value

        preheadF.futureValueUS shouldBe CursorPrehead(SequencerCounter(45), deliver45.timestamp)
        processedEvents.iterator().asScala.toSeq shouldBe Seq(
          SequencerCounter(44),
          SequencerCounter(45),
        )
        client.close()
      }

      "resubscribes after replay" in {
        val processedEvents = new ConcurrentLinkedQueue[SequencerCounter]

        val env = RichEnvFactory.create(
          initializeCounterAllocatorTo = Some(SequencerCounter(41)),
          storedEvents = Seq(deliver, nextDeliver, deliver44),
          cleanPrehead = Some(CursorPrehead(SequencerCounter(43), nextDeliver.timestamp)),
        )
        import env.*
        val preheadF = for {
          _ <- client.subscribeTracking(
            sequencerCounterTrackerStore,
            ApplicationHandler.create("") { events =>
              events.value.foreach(event => processedEvents.add(event.counter))
              alwaysSuccessfulHandler(events)
            },
            timeTracker,
          )
          _ <- subscriber.value.sendToHandler(deliver45)
          _ <- client.flushClean()
          prehead <- sequencerCounterTrackerStore.preheadSequencerCounter
        } yield prehead.value

        preheadF.futureValueUS shouldBe CursorPrehead(SequencerCounter(45), deliver45.timestamp)

        processedEvents.iterator().asScala.toSeq shouldBe Seq(
          SequencerCounter(44),
          SequencerCounter(45),
        )
        client.close()
      }

      "does not update the prehead if the application handler fails" in {
        val env = RichEnvFactory.create(
          initializeCounterAllocatorTo = Some(SequencerCounter(41))
        )
        import env.*
        val preHeadF = for {
          _ <- client.subscribeTracking(
            sequencerCounterTrackerStore,
            alwaysFailingHandler,
            timeTracker,
          )
          _ <- loggerFactory.assertLogs(
            for {
              _ <- subscriber.value.sendToHandler(signedDeliver)
              _ <- client.flushClean()
            } yield (),
            logEntry => {
              logEntry.errorMessage should be(
                "Synchronous event processing failed for event batch with sequencing timestamps 1970-01-01T00:00:00Z to 1970-01-01T00:00:00Z."
              )
              logEntry.throwable.value shouldBe failureException
            },
          )
          preHead <- sequencerCounterTrackerStore.preheadSequencerCounter
        } yield preHead

        preHeadF.futureValueUS shouldBe None
        client.close()
      }

      "updates the prehead only after the asynchronous processing has been completed" in {
        val promises = Map[SequencerCounter, Promise[UnlessShutdown[Unit]]](
          SequencerCounter(43) -> Promise[UnlessShutdown[Unit]](),
          SequencerCounter(44) -> Promise[UnlessShutdown[Unit]](),
        )

        def handler: PossiblyIgnoredApplicationHandler[ClosedEnvelope] =
          ApplicationHandler.create("") { events =>
            assert(events.value.sizeIs == 1)
            promises.get(events.value(0).counter) match {
              case None => HandlerResult.done
              case Some(promise) =>
                HandlerResult.asynchronousUnit(FutureUnlessShutdown(promise.future))
            }
          }

        val env = RichEnvFactory.create(
          initializeCounterAllocatorTo = Some(SequencerCounter(41)),
          options = SequencerClientConfig(eventInboxSize = PositiveInt.tryCreate(1)),
        )
        import env.*
        val testF = for {
          _ <- client.subscribeTracking(sequencerCounterTrackerStore, handler, timeTracker)
          _ <- subscriber.value.sendToHandler(deliver)
          _ <- client.flushClean()
          prehead42 <-
            sequencerCounterTrackerStore.preheadSequencerCounter
          _ <- subscriber.value.sendToHandler(nextDeliver)
          prehead43 <-
            sequencerCounterTrackerStore.preheadSequencerCounter
          _ <- subscriber.value.sendToHandler(deliver44)
          _ = promises(SequencerCounter(44)).success(UnlessShutdown.unit)
          prehead43a <-
            sequencerCounterTrackerStore.preheadSequencerCounter
          _ = promises(SequencerCounter(43)).success(
            UnlessShutdown.unit
          ) // now we can advance the prehead
          _ <- client.flushClean()
          prehead44 <-
            sequencerCounterTrackerStore.preheadSequencerCounter
        } yield {
          prehead42 shouldBe Some(CursorPrehead(SequencerCounter(42), deliver.timestamp))
          prehead43 shouldBe Some(CursorPrehead(SequencerCounter(42), deliver.timestamp))
          prehead43a shouldBe Some(CursorPrehead(SequencerCounter(42), deliver.timestamp))
          prehead44 shouldBe Some(CursorPrehead(SequencerCounter(44), deliver44.timestamp))
        }

        testF.futureValueUS
        client.close()
      }
    }

    "submissionCost" should {
      "compute submission cost and update traffic state when receiving the receipt" in {
        val env = RichEnvFactory.create(
          topologyO = Some(topologyWithTrafficControl)
        )
        val messageId = MessageId.tryCreate("mock-deliver")
        val trafficReceipt = TrafficReceipt(
          consumedCost = NonNegativeLong.tryCreate(4),
          extraTrafficConsumed = NonNegativeLong.tryCreate(4),
          baseTrafficRemainder = NonNegativeLong.zero,
        )
        val testF = for {
          _ <- env.subscribeAfter()
          _ <- env
            .sendAsync(
              Batch.of(
                testedProtocolVersion,
                (new TestProtocolMessage(), Recipients.cc(participant1)),
              ),
              messageId = messageId,
            )
            .value
          _ <- env.subscriber.value.sendToHandler(
            ConnectionSequencedEvent(
              SequencerTestUtils.sign(
                SequencerTestUtils.mockDeliver(
                  CantonTimestamp.MinValue.immediateSuccessor,
                  synchronizerId = DefaultTestIdentities.physicalSynchronizerId,
                  messageId = Some(messageId),
                  trafficReceipt = Some(trafficReceipt),
                )
              )
            )(
              traceContext
            )
          )
          _ <- env.client.flushClean()
        } yield {
          env.trafficStateController.getTrafficConsumed shouldBe TrafficConsumed(
            mediatorId,
            CantonTimestamp.MinValue.immediateSuccessor,
            trafficReceipt.extraTrafficConsumed,
            trafficReceipt.baseTrafficRemainder,
            trafficReceipt.consumedCost,
          )
        }

        testF.futureValueUS
        env.client.close()
      }

      "send the request with the cost computed when preparing" in {
        val env = RichEnvFactory.create(
          topologyO = Some(topologyWithTrafficControl)
        )
        val testF = for {
          _ <- env.subscribeAfter()
          prepared <- env.prepareSend(
            Batch.of(
              testedProtocolVersion,
              (new TestProtocolMessage(), Recipients.cc(participant1)),
            )
          )
          _ = prepared.trafficCost shouldBe defined
          _ = env.pool.connection.lastSend.get() shouldBe None
          _ <- prepared
            .sendAsync(
              SendCallback.empty,
              amplify = false,
              useConfirmationResponseAmplificationParameters = false,
            )
            .value
            .flatMap(identity)
            .valueOrFail("sendAsync")
        } yield {
          val sentCost = env.pool.connection.lastSend
            .get()
            .flatMap(_.request.submissionCost)
            .map(_.cost.unwrap)
          sentCost shouldBe prepared.trafficCost
        }

        testF.futureValueUS
        env.client.close()
      }

      "consume traffic from deliver errors" in {
        val env = RichEnvFactory.create(
          topologyO = Some(topologyWithTrafficControl)
        )
        val messageId = MessageId.tryCreate("mock-deliver")
        val trafficReceipt = TrafficReceipt(
          NonNegativeLong.tryCreate(4),
          NonNegativeLong.tryCreate(4),
          NonNegativeLong.zero,
        )
        val testF = for {
          _ <- env.subscribeAfter()
          _ <- env
            .sendAsync(
              Batch.of(
                testedProtocolVersion,
                (new TestProtocolMessage(), Recipients.cc(participant1)),
              ),
              messageId = messageId,
            )
            .value
          _ <- env.sendDeliverErrorToHandler(messageId, Some(trafficReceipt))
          _ <- env.client.flushClean()
        } yield {
          env.trafficStateController.getTrafficConsumed shouldBe TrafficConsumed(
            mediatorId,
            CantonTimestamp.MinValue.immediateSuccessor,
            trafficReceipt.extraTrafficConsumed,
            trafficReceipt.baseTrafficRemainder,
            trafficReceipt.consumedCost,
          )
        }

        testF.futureValueUS
        env.client.close()
      }
    }

    "a synchronous error" should {
      val amplificationConfig = SubmissionRequestAmplification(
        factor = PositiveInt.two,
        patience = NonNegativeFiniteDuration.Zero,
      )

      "trigger amplification if it is 'overloaded' and the flag is set" in {
        val env = RichEnvFactory.create(
          options = SequencerClientConfig(enableAmplificationImprovements = true),
          amplificationConfig = amplificationConfig,
          firstSendAsyncResponseO = Some(Left(overloadedError)),
        )

        env
          .sendAsync(Batch.empty(testedProtocolVersion), amplify = true)
          .futureValueUS shouldBe Right(())

        env.client.close()
      }

      "not trigger amplification if it is 'overloaded' and the flag is not set" in {
        val env = RichEnvFactory.create(
          options = SequencerClientConfig(enableAmplificationImprovements = false),
          amplificationConfig = amplificationConfig,
          firstSendAsyncResponseO = Some(Left(overloadedError)),
        )

        env
          .sendAsync(Batch.empty(testedProtocolVersion), amplify = true)
          .futureValueUS shouldBe Left(overloadedError)

        env.client.close()
      }

      "trigger amplification on 'max sequencing time too far' error and if the flag is set" in {
        val env = RichEnvFactory.create(
          options = SequencerClientConfig(amplifyOnMaxSequencingTimeTooFar = true),
          amplificationConfig = amplificationConfig,
          firstSendAsyncResponseO = Some(Left(maxSequencingTimeTooFarError)),
        )

        env
          .sendAsync(Batch.empty(testedProtocolVersion), amplify = true)
          .futureValueUS shouldBe Right(())

        env.client.close()
      }

      "not trigger amplification on 'max sequencing time too far' and if the flag is not set" in {
        val env = RichEnvFactory.create(
          options = SequencerClientConfig(amplifyOnMaxSequencingTimeTooFar = false),
          amplificationConfig = amplificationConfig,
          firstSendAsyncResponseO = Some(Left(maxSequencingTimeTooFarError)),
        )

        env
          .sendAsync(Batch.empty(testedProtocolVersion), amplify = true)
          .futureValueUS shouldBe Left(maxSequencingTimeTooFarError)

        env.client.close()
      }

      "not trigger amplification if it is not 'overloaded' and the flag is set" in {
        val env = RichEnvFactory.create(
          options = SequencerClientConfig(enableAmplificationImprovements = true),
          amplificationConfig = amplificationConfig,
          firstSendAsyncResponseO = Some(Left(senderUnknownError)),
        )

        env
          .sendAsync(Batch.empty(testedProtocolVersion), amplify = true)
          .futureValueUS shouldBe Left(senderUnknownError)

        env.client.close()
      }
    }

    "request size" should {
      "refuse a request whose declared decompressed sizes sum to more than maxRequestSize" onlyRunWithOrGreaterThan ProtocolVersion.declaredViewDecompressedSize in {
        val env = RichEnvFactory.create()
        val viewMessage = EncryptedViewMessageUtils
          .exampleEncryptedSingleView(TransactionViewType)(
            None,
            ViewHash(TestHash.digest(1)),
            NonEmpty.mk(
              Seq,
              AsymmetricEncrypted[SecureRandomness](
                ByteString.copyFromUtf8("ciphertext"),
                EncryptionAlgorithmSpec.RsaOaepSha256,
                Fingerprint.tryFromString("fingerprint"),
              ),
            ),
            ByteString.copyFromUtf8("view"),
            DefaultTestIdentities.physicalSynchronizerId,
            SymmetricKeyScheme.Aes128Gcm,
            testedProtocolVersion,
          )
          .copy(declaredDecompressedSize = NonNegativeInt.maxValue)

        inside(
          env
            .sendAsync(Batch.of(testedProtocolVersion, viewMessage -> Recipients.cc(participant1)))
            .futureValueUS
        ) { case Left(SendAsyncClientError.RequestInvalid(message)) =>
          message should include(s"declare a decompressed size of ${Int.MaxValue} bytes")
        }

        env.client.close()
      }
    }

    "penalties" should {
      "be given to the sequencer of a connection that returns an overloaded error" in {
        val env = RichEnvFactory.create(
          firstSendAsyncResponseO = Some(Left(overloadedError))
        )

        env
          .sendAsync(Batch.empty(testedProtocolVersion))
          .futureValueUS shouldBe Left(overloadedError)

        env.pool.connectionPenalties shouldBe Map(
          DefaultTestIdentities.daSequencerId -> NonNegativeDouble.one
        )

        env.client.close()
      }

      "not be given for a non-overloaded error" in {
        // until other penalties are defined

        val env = RichEnvFactory.create(
          firstSendAsyncResponseO = Some(Left(senderUnknownError))
        )

        env
          .sendAsync(Batch.empty(testedProtocolVersion))
          .futureValueUS shouldBe Left(senderUnknownError)

        env.pool.connectionPenalties shouldBe empty

        env.client.close()
      }
    }

    "amplification" should {
      val amplificationConfig = SubmissionRequestAmplification(
        factor = PositiveInt.two,
        patience = NonNegativeFiniteDuration.tryOfSeconds(10),
      )

      def lastSubmissionTime(env: Env[?]): CantonTimestamp =
        env.pool.connection.lastSubmissionTime.value

      def checkTimeOfAmplification(env: Env[?], expected: CantonTimestamp): Assertion = {
        env.clock.advanceTo(expected.immediatePredecessor)
        // Not yet sent...
        lastSubmissionTime(env) shouldBe CantonTimestamp.Epoch

        env.clock.advanceTo(expected)
        // Now it is
        eventually() { // The scheduling might happen asynchronously
          lastSubmissionTime(env) shouldBe expected
        }
      }

      "be scheduled after the transport delay if the flag is not set" in {
        val env = RichEnvFactory.create(
          options = SequencerClientConfig(enableAmplificationImprovements = false),
          amplificationConfig = amplificationConfig,
          firstSendAsyncResponseO = Some(Right(_.advance(3.seconds.toJava))),
        )

        env
          .sendAsync(Batch.empty(testedProtocolVersion), amplify = true)
          .futureValueUS shouldBe Right(())

        checkTimeOfAmplification(env, CantonTimestamp.ofEpochSecond(13))

        env.client.close()
      }

      "take into account the transport delay if the flag is set" in {
        val env = RichEnvFactory.create(
          options = SequencerClientConfig(enableAmplificationImprovements = true),
          amplificationConfig = amplificationConfig,
          firstSendAsyncResponseO = Some(Right(_.advance(3.seconds.toJava))),
        )

        env
          .sendAsync(Batch.empty(testedProtocolVersion), amplify = true)
          .futureValueUS shouldBe Right(())

        checkTimeOfAmplification(env, CantonTimestamp.ofEpochSecond(10))

        env.client.close()
      }

      "ignore the confirmation response amplification parameters if usage is not enabled" in {
        val env = RichEnvFactory.create(
          options = SequencerClientConfig(enableAmplificationImprovements = true),
          amplificationConfig = amplificationConfig.copy(confirmationResponsePatienceO =
            Some(NonNegativeFiniteDuration.tryOfSeconds(3))
          ),
          firstSendAsyncResponseO = Some(Right(_ => ())),
        )

        env
          .sendAsync(
            Batch.empty(testedProtocolVersion),
            amplify = true,
            useConfirmationResponseAmplificationParameters = false,
          )
          .futureValueUS shouldBe Right(())

        checkTimeOfAmplification(env, CantonTimestamp.ofEpochSecond(10))

        env.client.close()
      }

      "use the confirmation response  amplification parameters if usage is enabled" in {
        val env = RichEnvFactory.create(
          options = SequencerClientConfig(enableAmplificationImprovements = true),
          amplificationConfig = amplificationConfig.copy(confirmationResponsePatienceO =
            Some(NonNegativeFiniteDuration.tryOfSeconds(3))
          ),
          firstSendAsyncResponseO = Some(Right(_ => ())),
        )

        env
          .sendAsync(
            Batch.empty(testedProtocolVersion),
            amplify = true,
            useConfirmationResponseAmplificationParameters = true,
          )
          .futureValueUS shouldBe Right(())

        checkTimeOfAmplification(env, CantonTimestamp.ofEpochSecond(3))

        env.client.close()
      }

      "be scheduled after the transport delay if it exceeds the patience and the flag is not set" in {
        val env = RichEnvFactory.create(
          options = SequencerClientConfig(enableAmplificationImprovements = false),
          amplificationConfig = amplificationConfig,
          firstSendAsyncResponseO = Some(Right(_.advance(13.seconds.toJava))),
        )

        env
          .sendAsync(Batch.empty(testedProtocolVersion), amplify = true)
          .futureValueUS shouldBe Right(())

        // Amplification did not yet take place
        lastSubmissionTime(env) shouldBe CantonTimestamp.ofEpochSecond(0)

        checkTimeOfAmplification(env, CantonTimestamp.ofEpochSecond(23))

        env.client.close()
      }

      "be scheduled immediately if the transport delay exceeds the patience and the flag is set" in {
        val env = RichEnvFactory.create(
          options = SequencerClientConfig(enableAmplificationImprovements = true),
          amplificationConfig = amplificationConfig,
          firstSendAsyncResponseO = Some(Right(_.advance(13.seconds.toJava))),
        )

        env
          .sendAsync(Batch.empty(testedProtocolVersion), amplify = true)
          .futureValueUS shouldBe Right(())

        // Amplification already took place
        eventually() { // The scheduling might happen asynchronously
          lastSubmissionTime(env) shouldBe CantonTimestamp.ofEpochSecond(13)
        }

        env.client.close()
      }
    }

    "mayHaveSentMultipleCopies" should {
      def prepareAndSend(
          env: Env[SequencerClient],
          messageId: MessageId,
          callback: SendCallback = SendCallback.empty,
      ): SequencerClientSend.PreparedSubmission = {
        val prepared =
          env.prepareSend(Batch.empty(testedProtocolVersion), messageId).futureValueUS
        prepared
          .sendAsync(
            callback,
            amplify = true,
            useConfirmationResponseAmplificationParameters = false,
          )
          .value
          .flatMap(identity)
          .value
          .futureValueUS shouldBe Right(())
        prepared
      }

      "count a copy sent after the patience" in {
        val env = RichEnvFactory.create(
          amplificationConfig = SubmissionRequestAmplification(
            factor = PositiveInt.two,
            patience = NonNegativeFiniteDuration.tryOfSeconds(10),
          )
        )

        val prepared = prepareAndSend(env, MessageId.tryCreate("one-copy"))
        prepared.mayHaveSentMultipleCopies shouldBe false

        env.clock.advance(10.seconds.toJava)
        eventually()(env.pool.connection.sendAsyncCount.get() shouldBe 2)
        prepared.mayHaveSentMultipleCopies shouldBe true

        env.client.close()
      }

      "count a copy that the sequencer already has" in {
        val env = RichEnvFactory.create(
          amplificationConfig = SubmissionRequestAmplification(
            factor = PositiveInt.two,
            patience = NonNegativeFiniteDuration.tryOfSeconds(10),
          )
        )

        val prepared = prepareAndSend(env, MessageId.tryCreate("already-exists"))
        val secondAttempt = env.pool.connection.holdNextSendAsync()
        env.clock.advance(10.seconds.toJava)
        eventually()(env.pool.connection.sendAsyncCount.get() shouldBe 2)

        secondAttempt.success(Left(SendAsyncClientError.RequestAlreadyExists("already exists")))
        always(durationOfSuccess = 1.second) {
          prepared.mayHaveSentMultipleCopies shouldBe true
        }

        env.client.close()
      }

      "not count a copy that the sequencer refused" in {
        val env = RichEnvFactory.create(
          options = SequencerClientConfig(enableAmplificationImprovements = true),
          amplificationConfig = SubmissionRequestAmplification(
            factor = PositiveInt.two,
            patience = NonNegativeFiniteDuration.Zero,
          ),
          firstSendAsyncResponseO = Some(Left(overloadedError)),
        )

        val prepared = prepareAndSend(env, MessageId.tryCreate("refused-copy"))
        env.pool.connection.sendAsyncCount.get() shouldBe 2
        prepared.mayHaveSentMultipleCopies shouldBe false

        env.client.close()
      }

      "not send another copy once the result is known" in {
        val env = RichEnvFactory.create(
          amplificationConfig = SubmissionRequestAmplification(
            factor = PositiveInt.tryCreate(3),
            patience = NonNegativeFiniteDuration.tryOfSeconds(10),
          )
        )
        val messageId = MessageId.tryCreate("result-known")
        val sendResult = Promise[UnlessShutdown[SendResult]]()
        env.subscribeAfter().futureValueUS

        val prepared =
          prepareAndSend(env, messageId, result => sendResult.trySuccess(result).discard)

        val secondAttempt = env.pool.connection.holdNextSendAsync()
        env.clock.advance(10.seconds.toJava)
        eventually()(env.pool.connection.sendAsyncCount.get() shouldBe 2)
        prepared.mayHaveSentMultipleCopies shouldBe true

        env.sendDeliverErrorToHandler(messageId).futureValueUS
        env.client.flushClean().futureValueUS
        sendResult.future.futureValue should matchPattern {
          case UnlessShutdown.Outcome(_: SendResult.Error) =>
        }

        secondAttempt.success(Left(SendAsyncClientError.RequestFailed("connection lost")))
        always(durationOfSuccess = 1.second) {
          env.pool.connection.sendAsyncCount.get() shouldBe 2
        }
        prepared.mayHaveSentMultipleCopies shouldBe false

        env.client.close()
      }
    }

    // TODO(i27260): Decide whether these tests should be ported for the new pool or removed altogether
//    "changeTransport" should {
//      "create second subscription from the same counter as the previous one when there are no events" ignore {
//        val env = RichEnvFactory.create()
//        val secondTransport = MockTransport(env.clock)
//
//        val testF = for {
//          _ <- env.subscribeAfter()
//          _ <- env.changeTransport(secondTransport, None)
//        } yield {
//          val originalSubscriber = env.transport.subscriber.value
//          originalSubscriber.request.timestamp shouldBe None
//          originalSubscriber.subscription.isClosing shouldBe true // old subscription gets closed
//          env.transport.isClosing shouldBe true
//
//          val newSubscriber = secondTransport.subscriber.value
//          newSubscriber.request.timestamp shouldBe None
//          newSubscriber.subscription.isClosing shouldBe false
//          secondTransport.isClosing shouldBe false
//
//          env.client.completion.isCompleted shouldBe false
//        }
//
//        testF.futureValueUS
//        env.client.close()
//      }
//
//      "create second subscription from the same counter as the previous one when there are events" ignore {
//        val env = RichEnvFactory.create(initializeCounterAllocatorTo = Some(SequencerCounter(41)))
//        val secondTransport = MockTransport(env.clock)
//
//        val testF = for {
//          _ <- env.subscribeAfter()
//
//          _ <- env.transport.subscriber.value.sendToHandler(deliver)
//          _ <- env.transport.subscriber.value.sendToHandler(nextDeliver)
//          _ <- env.client.flushClean()
//
//          _ <- env.changeTransport(secondTransport, None)
//        } yield {
//          val originalSubscriber = env.transport.subscriber.value
//          originalSubscriber.request.timestamp shouldBe None
//
//          val newSubscriber = secondTransport.subscriber.value
//          newSubscriber.request.timestamp shouldBe Some(nextDeliver.timestamp)
//
//          env.client.completion.isCompleted shouldBe false
//        }
//
//        testF.futureValueUS
//      }
//
//      "have new transport be used for sends" ignore {
//        val env = RichEnvFactory.create()
//        val secondTransport = MockTransport(env.clock)
//
//        val testF = for {
//          _ <- env.changeTransport(secondTransport, None)
//          _ <- env.sendAsync(Batch.empty(testedProtocolVersion)).value
//        } yield {
//          env.transport.lastSend.get() shouldBe None
//          secondTransport.lastSend.get() should not be None
//
//          env.transport.isClosing shouldBe true
//          secondTransport.isClosing shouldBe false
//        }
//
//        testF.futureValueUS
//        env.client.close()
//      }
//
//      "have new transport be used for logout" ignore {
//        val env = RichEnvFactory.create()
//        val secondTransport = MockTransport(env.clock)
//
//        val testF = for {
//          _ <- env.changeTransport(secondTransport, None)
//          _ <- env.logout().value
//        } yield {
//          env.transport.logoutCalled shouldBe false
//          secondTransport.logoutCalled shouldBe true
//        }
//
//        testF.futureValueUS
//        env.client.close()
//      }
//
//      "have new transport be used for sends when there is subscription" ignore {
//        val env = RichEnvFactory.create()
//        val secondTransport = MockTransport(env.clock)
//
//        val testF = for {
//          _ <- env.subscribeAfter()
//          _ <- env.changeTransport(secondTransport, None)
//          _ <- env.sendAsync(Batch.empty(testedProtocolVersion)).value
//        } yield {
//          env.transport.lastSend.get() shouldBe None
//          secondTransport.lastSend.get() should not be None
//        }
//
//        testF.futureValueUS
//        env.client.close()
//      }
//
//      "have new transport be used with same sequencerId but different sequencer alias" ignore {
//        val env = RichEnvFactory.create()
//        val secondTransport = MockTransport(env.clock)
//
//        val testF = for {
//          _ <- env.subscribeAfter()
//          _ <- env.changeTransport(
//            SequencerTransports.single(
//              SequencerAlias.tryCreate("somethingElse"),
//              daSequencerId,
//              secondTransport,
//            ),
//            None,
//          )
//          _ <- env.sendAsync(Batch.empty(testedProtocolVersion)).value
//        } yield {
//          env.transport.lastSend.get() shouldBe None
//          secondTransport.lastSend.get() should not be None
//        }
//
//        testF.futureValueUS
//        env.client.close()
//      }
//    }
  }

  "RichSequencerClientImpl" should {
    behave like sequencerClient(RichEnvFactory)
    behave like richSequencerClient()
  }

  "SequencerClientImplPekko" should {
    behave like sequencerClient(PekkoEnvFactory)
  }

  private sealed trait Subscriber[E] {
    def request: SubscriptionRequest
    def subscription: MockSubscription[E]
    def sendToHandler(event: ConnectionSerializedEvent): FutureUnlessShutdown[Unit]

    def sendToHandler(
        event: DecompressedSequencedEvent[ClosedEnvelope]
    ): FutureUnlessShutdown[Unit] =
      sendToHandler(ConnectionSequencedEvent(SequencerTestUtils.sign(event))(traceContext))
  }

  private case class OldStyleSubscriber[E](
      override val request: SubscriptionRequest,
      private val handler: MaybeCompressedSequencedEventHandler[E],
      override val subscription: MockSubscription[E],
  ) extends Subscriber[E] {
    override def sendToHandler(event: ConnectionSerializedEvent): FutureUnlessShutdown[Unit] =
      handler(event).transform {
        case Success(UnlessShutdown.Outcome(Right(_))) => Success(UnlessShutdown.unit)
        case Success(UnlessShutdown.Outcome(Left(err))) =>
          subscription.closeSubscription(err)
          Success(UnlessShutdown.unit)
        case Failure(ex) =>
          subscription.closeSubscription(ex)
          Success(UnlessShutdown.unit)
        case Success(UnlessShutdown.AbortedDueToShutdown) =>
          Success(UnlessShutdown.unit)
      }
  }

  private case class SubscriberPekko[E](
      override val request: SubscriptionRequest,
      private val queue: BoundedSourceQueue[ConnectionSerializedEvent],
      override val subscription: MockSubscription[E],
  ) extends Subscriber[E] {
    override def sendToHandler(event: ConnectionSerializedEvent): FutureUnlessShutdown[Unit] =
      queue.offer(event) match {
        case QueueOfferResult.Enqueued =>
          // TODO(#13789) This may need more synchronization
          FutureUnlessShutdown.unit
        case QueueOfferResult.Failure(ex) =>
          logger.error(s"Failed to enqueue event", ex)
          fail("Failed to enqueue event")
        case other =>
          fail(s"Could not enqueue event $event: $other")
      }
  }

  private case class Env[+Client <: SequencerClient](
      client: Client,
      pool: MockPool,
      sequencerCounterTrackerStore: SequencerCounterTrackerStore,
      sequencedEventStore: SequencedEventStore,
      timeTracker: SynchronizerTimeTracker,
      trafficStateController: TrafficStateController,
      clock: SimClock,
  ) {
    def subscriber: Option[Subscriber[?]] =
      pool.connection.subscriber

    def subscribeAfter(
        priorTimestamp: CantonTimestamp = CantonTimestamp.MinValue,
        eventHandler: PossiblyIgnoredApplicationHandler[ClosedEnvelope] = alwaysSuccessfulHandler,
    ): FutureUnlessShutdown[Unit] =
      client.subscribeAfter(
        priorTimestamp,
        None,
        eventHandler,
        timeTracker,
        PeriodicAcknowledgements.noAcknowledgements,
      )

    def changeTransport(
        newConnectionPoolConfig: SequencerConnectionPoolConfig
    )(implicit ev: Client <:< RichSequencerClient): FutureUnlessShutdown[Unit] =
      changeTransport(
        SequencerTransports.default,
        newConnectionPoolConfig,
      )

    def changeTransport(
        sequencerTransports: SequencerTransports,
        newConnectionPoolConfig: SequencerConnectionPoolConfig,
    )(implicit
        ev: Client <:< RichSequencerClient
    ): FutureUnlessShutdown[Unit] =
      EitherT
        .fromEither[FutureUnlessShutdown](
          ev(client)
            .changeTransport(sequencerTransports, newConnectionPoolConfig)
        )
        .valueOrFail("changeTransport")

    def sendAsync(
        batch: Batch[DefaultOpenEnvelope],
        messageId: MessageId = client.generateMessageId,
        amplify: Boolean = false,
        useConfirmationResponseAmplificationParameters: Boolean = false,
    )(implicit
        traceContext: TraceContext
    ): EitherT[FutureUnlessShutdown, SendAsyncClientError, Unit] = {
      implicit val metricsContext: MetricsContext = MetricsContext.Empty
      client.send(
        batch,
        // we send fake unsigned messages in the tests, so we let the sequencer client retrieve the latest snapshot itself.
        currentSnapshotApproximation = None,
        messageId = messageId,
        amplify = amplify,
        useConfirmationResponseAmplificationParameters =
          useConfirmationResponseAmplificationParameters,
      )
    }

    def prepareSend(
        batch: Batch[DefaultOpenEnvelope],
        messageId: MessageId = client.generateMessageId,
    )(implicit
        traceContext: TraceContext
    ): FutureUnlessShutdown[SequencerClientSend.PreparedSubmission] = {
      implicit val metricsContext: MetricsContext = MetricsContext.Empty
      val now = clock.now
      client
        .prepareSend(
          batch,
          currentSnapshotApproximation = None,
          timestamps = SequencerClientSend.SendRequestTimestamps(
            approximateTimestampForSigning = now,
            maxSequencingTime = client.generateMaxSequencingTime(now),
          ),
          messageId = messageId,
          aggregationRule = None,
        )
        .valueOrFail("prepareSend")
    }

    def sendDeliverErrorToHandler(
        messageId: MessageId,
        trafficReceipt: Option[TrafficReceipt] = None,
    ): FutureUnlessShutdown[Unit] =
      subscriber.value.sendToHandler(
        SequencerTestUtils.mockDeliverError(
          CantonTimestamp.MinValue.immediateSuccessor,
          DefaultTestIdentities.physicalSynchronizerId,
          messageId = messageId,
          trafficReceipt = trafficReceipt,
        )
      )

    def logout(): EitherT[FutureUnlessShutdown, Status, Unit] = client.logout()
  }

  private class MockSubscription[E] extends SequencerSubscription[E] {
    override protected def loggerFactory: NamedLoggerFactory =
      SequencerClientTest.this.loggerFactory

    override protected def timeouts: ProcessingTimeout = DefaultProcessingTimeouts.testing

    override private[canton] def complete(reason: SubscriptionCloseReason[E])(implicit
        traceContext: TraceContext
    ): Unit = {
      closeReasonPromise.success(reason)
      close()
    }

    def closeSubscription(reason: E): Unit = this.closeReasonPromise.success(HandlerError(reason))

    def closeSubscription(error: Throwable): Unit =
      this.closeReasonPromise.success(HandlerException(error))
  }

  /** A sendAsync response: either a sync error, or an action before returning Unit.
    */
  type SendAsyncResponse = Either[SendAsyncClientResponseError, SimClock => Unit]

  private class MockConnection(
      override val name: String,
      ack: CantonTimestamp => Unit,
      clock: SimClock,
      firstSendAsyncResponseO: Option[SendAsyncResponse],
      penalties: SequencerPenalties,
  ) extends SequencerConnectionWithPekkoSubscribe {
    override val health: SequencerConnectionHealth =
      new SequencerConnectionHealth.AlwaysValidated(s"$name-health", logger)

    private val sendAsyncResponseRef =
      new AtomicReference[Option[SendAsyncResponse]](firstSendAsyncResponseO)

    override def config: ConnectionConfig = ConnectionConfig(
      name = name,
      endpoint = Endpoint("dummy-endpoint", Port.tryCreate(0)),
      transportSecurity = false,
      customTrustCertificates = None,
      expectedSequencerIdO = None,
    )

    override def attributes: ConnectionAttributes =
      ConnectionAttributes(
        DefaultTestIdentities.physicalSynchronizerId,
        DefaultTestIdentities.daSequencerId,
        defaultStaticSynchronizerParameters,
      )

    override def fail(reason: String)(implicit traceContext: TraceContext): Unit = ()

    override def fatal(reason: String)(implicit traceContext: TraceContext): Unit = ()

    override def increasePenalty(kind: PenaltyKind, reason: String)(implicit
        traceContext: TraceContext
    ): Unit =
      penalties.increase(attributes.sequencerId, PenaltyValues.default.penalty(kind), reason)

    val lastSend = new AtomicReference[Option[SentSubmission]](None)
    def lastSubmissionTime: Option[CantonTimestamp] = lastSend.get.map(_.submissionTime)

    val sendAsyncCount = new AtomicInteger(0)

    private val heldSendAsync =
      new AtomicReference[Option[Promise[Either[SendAsyncClientResponseError, Unit]]]](None)

    /** Makes the next `sendAsync` return only once the promise completes. */
    def holdNextSendAsync(): Promise[Either[SendAsyncClientResponseError, Unit]] = {
      val promise = Promise[Either[SendAsyncClientResponseError, Unit]]()
      heldSendAsync.set(Some(promise))
      promise
    }

    override def sendAsync(request: SignedContent[SubmissionRequest], timeout: Duration)(implicit
        traceContext: TraceContext
    ): EitherT[FutureUnlessShutdown, SendAsyncClientResponseError, Unit] = {
      lastSend.set(Some(SentSubmission(clock.now, request.content)))
      sendAsyncCount.incrementAndGet().discard

      heldSendAsync.getAndSet(None) match {
        case Some(held) => EitherT(FutureUnlessShutdown.outcomeF(held.future))
        case None =>
          val responseE = sendAsyncResponseRef.getAndSet(None) match {
            case None => Right(())
            case Some(Left(error)) => Left(error)
            case Some(Right(action)) => Right(action.apply(clock))
          }
          responseE.toEitherT
      }
    }

    override def acknowledgeSigned(
        signedRequest: SignedContent[AcknowledgeRequest],
        timeout: Duration,
    )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, String, Boolean] = {
      ack(signedRequest.content.timestamp)

      EitherT.rightT(true)
    }

    override def getTrafficStateForMember(
        request: GetTrafficStateForMemberRequest,
        timeout: Duration,
        logPolicy: CantonGrpcUtil.GrpcLogPolicy,
    )(implicit
        traceContext: TraceContext
    ): EitherT[FutureUnlessShutdown, String, GetTrafficStateForMemberResponse] = ???

    override def logout()(implicit
        traceContext: TraceContext
    ): EitherT[FutureUnlessShutdown, Status, Unit] = ???

    override def getTime(timeout: Duration)(implicit
        traceContext: TraceContext
    ): EitherT[FutureUnlessShutdown, String, Option[CantonTimestamp]] = ???

    private val subscriberRef = new AtomicReference[Option[Subscriber[?]]](None)

    // When using a parallel execution context, the order of asynchronous operations within the SequencerClient
    // is not deterministic which can delay the subscription. This is why we add some retry policy to avoid flaky tests
    def subscriber: Option[Subscriber[?]] = {
      @tailrec def subscriber(retry: Int): Option[Subscriber[?]] =
        subscriberRef.get() match {
          case Some(value) => Some(value)
          case None if retry >= 0 =>
            logger.debug(
              s"Subscriber reference is not defined, will retry after sleeping. Retry: $retry"
            )
            Threading.sleep(5)
            subscriber(retry - 1)
          case None => None
        }

      subscriber(retry = 100)
    }

    override def subscribe[E](
        request: SubscriptionRequest,
        handler: MaybeCompressedSequencedEventHandler[E],
        timeout: Duration,
    )(implicit traceContext: TraceContext): Either[String, SequencerSubscription[E]] = {
      val subscription = new MockSubscription[E]

      if (
        !subscriberRef.compareAndSet(None, Some(OldStyleSubscriber(request, handler, subscription)))
      ) {
        fail("subscribe has already been called by this client")
      }

      Right(subscription)
    }

    override def subscriptionRetryPolicy: SubscriptionErrorRetryPolicy =
      SubscriptionErrorRetryPolicy.never

    override protected def timeouts: ProcessingTimeout = DefaultProcessingTimeouts.testing

    override protected def loggerFactory: NamedLoggerFactory =
      SequencerClientTest.this.loggerFactory

    override def downloadTopologyStateForInitHash(
        request: TopologyStateForInitRequest,
        timeout: Duration,
    )(implicit
        traceContext: TraceContext
    ): EitherT[FutureUnlessShutdown, String, TopologyStateForInitHashResponse] = ???

    override type SubscriptionError = Uninhabited

    override def subscribe(request: SubscriptionRequest)(implicit
        traceContext: TraceContext
    ): SequencerSubscriptionPekko[SubscriptionError] = {
      // Choose a sufficiently large queue size so that we can test throttling
      val (queue, sourceQueue) =
        Source.queue[ConnectionSerializedEvent](200).preMaterialize()(materializer)

      val subscriber = SubscriberPekko(request, queue, new MockSubscription[Uninhabited]())
      subscriberRef.set(Some(subscriber))

      val source = sourceQueue
        .map(Either.right)
        .withUniqueKillSwitchMat()(Keep.right)
        .watchTermination()(Keep.both)

      SequencerSubscriptionPekko(
        source,
        new AlwaysHealthyComponent("sequencer-client-test-source", logger),
      )
    }

    override def subscriptionRetryPolicyPekko
        : SubscriptionErrorRetryPolicyPekko[SubscriptionError] =
      SubscriptionErrorRetryPolicyPekko.never

    override def streamTopologyStateForInit(
        request: TopologyStateForInitRequest,
        timeout: Duration,
    )(implicit
        traceContext: TraceContext
    ): Either[String, Source[TopologyStateForInitResponse, NotUsed]] = ???
  }

  private class MockPool(
      clock: SimClock,
      firstSendAsyncResponseO: Option[SendAsyncResponse],
  ) extends SequencerConnectionPool {
    val acknowledgedTimestamps: AtomicReference[Set[CantonTimestamp]] = new AtomicReference(
      Set.empty
    )

    private val penalties = new SequencerPenalties(loggerFactory)

    val connection =
      new MockConnection(
        name = "test",
        ack = ts => acknowledgedTimestamps.getAndUpdate(_ + ts),
        clock = clock,
        firstSendAsyncResponseO = firstSendAsyncResponseO,
        penalties = penalties,
      )

    override protected def loggerFactory: NamedLoggerFactory =
      SequencerClientTest.this.loggerFactory

    override def physicalSynchronizerIdO: Option[PhysicalSynchronizerId] = None

    override def staticSynchronizerParametersO: Option[StaticSynchronizerParameters] = ???

    override def start()(implicit
        traceContext: TraceContext
    ): EitherT[FutureUnlessShutdown, SequencerConnectionPoolError, Unit] = ???

    override def config: SequencerConnectionPool.SequencerConnectionPoolConfig =
      SequencerConnectionPoolConfig(
        connections = NonEmpty(Seq, connection.config),
        trustThreshold = PositiveInt.one,
        minRestartConnectionDelay = NonNegativeFiniteDuration.Zero,
        maxRestartConnectionDelay = NonNegativeFiniteDuration.Zero,
        minStableConnectionDuration = NonNegativeFiniteDuration.Zero,
        warnConnectionValidationDelay = NonNegativeFiniteDuration.Zero,
        sequencerConnectionPenaltyConfig = SequencerConnectionPenaltyConfig.default,
      )

    override def updateConfig(newConfig: SequencerConnectionPool.SequencerConnectionPoolConfig)(
        implicit traceContext: TraceContext
    ): Either[SequencerConnectionPool.SequencerConnectionPoolError, Unit] = ???

    override def health: SequencerConnectionPool.SequencerConnectionPoolHealth = ???

    override def getConnectionsHealthStatus: Seq[HealthQuasiComponent] = ???

    override def nbSequencers: NonNegativeInt = ???

    override def nbConnections: NonNegativeInt = ???

    override def getConnections(
        requester: String,
        nb: PositiveInt,
        excluded: Set[SequencerId],
        acceptableO: Option[Set[SequencerId]],
    )(implicit
        traceContext: TraceContext
    ): Set[SequencerConnection] = Set(connection)

    override def getOneConnectionPerSequencer(
        requester: String,
        acceptableO: Option[Set[SequencerId]],
    )(implicit
        traceContext: TraceContext
    ): Map[SequencerId, SequencerConnection] = ???

    override def getAllConnections: Seq[SequencerConnection] = ???

    override def getAllSequencerIds(implicit
        traceContext: TraceContext
    ): Map[SequencerAlias, SequencerId] = ???

    @VisibleForTesting
    override def contents: Map[SequencerId, Set[SequencerConnection]] = ???

    @VisibleForTesting
    override def connectionPenalties: Map[SequencerId, NonNegativeDouble] = penalties.snapshot

    override protected val timeouts: ProcessingTimeout = DefaultProcessingTimeouts.testing

    override def isThresholdStillReachable(
        threshold: PositiveInt,
        ignored: Set[SequencerId],
    )(implicit
        traceContext: TraceContext
    ): Either[SequencerConnectionPoolError.ThresholdUnreachableError, Unit] =
      Either.cond(
        !ignored.contains(DefaultTestIdentities.daSequencerId),
        (),
        SequencerConnectionPoolError.ThresholdUnreachableError("unreachable", 0),
      )

    override val metricsContext: MetricsContext = MetricsContext.Empty
  }

  private object MockPool {
    def apply(
        clock: SimClock,
        firstSendAsyncResponseO: Option[SendAsyncResponse] = None,
    ): MockPool =
      new MockPool(clock, firstSendAsyncResponseO)
  }

  def clientErrorWithCantonErrorCode(errorCode: ErrorCode): SendAsyncClientError.RequestRefused =
    SendAsyncClientError.RequestRefused(
      SendAsyncError.SendAsyncErrorGrpc(
        GrpcError.GrpcRequestRefusedByServer(
          request = "test-request",
          serverName = "test-server",
          status = Status.UNAVAILABLE,
          optTrailers = None,
          decodedCantonError = Some(
            DecodedCantonError(
              code = errorCode,
              cause = "test-cause",
              correlationId = None,
              traceId = None,
              context = Map.empty,
              resources = Seq.empty,
            )
          ),
        )
      )
    )

  private val overloadedError = clientErrorWithCantonErrorCode(SequencerErrors.Overloaded.code)
  private val senderUnknownError = clientErrorWithCantonErrorCode(
    SequencerErrors.SenderUnknown.code
  )
  private val maxSequencingTimeTooFarError =
    clientErrorWithCantonErrorCode(SequencerErrors.MaxSequencingTimeTooFar.code)

  private implicit class EnrichedSequencerClient(client: RichSequencerClient) {
    // flush needs to be called twice in order to finish asynchronous processing
    // (see comment around shutdown in SequencerClient). So we have this small
    // helper for the tests.
    def flushClean(): FutureUnlessShutdown[Unit] = for {
      _ <- client.flush()
      _ <- client.flush()
    } yield ()
  }

  private val eventAlwaysValid: SequencedEventValidator = SequencedEventValidator.noValidation(
    DefaultTestIdentities.physicalSynchronizerId,
    SequencedEventValidator.DecompressionPolicyProvider
      .fixed(DecompressionPolicy.MaxValueUnsafe),
    warn = false,
  )

  private trait EnvFactory[+Client <: SequencerClient] {
    def create(
        psid: PhysicalSynchronizerId = DefaultTestIdentities.physicalSynchronizerId,
        storedEvents: Seq[DecompressedSequencedEvent[ClosedEnvelope]] = Seq.empty,
        cleanPrehead: Option[SequencerCounterCursorPrehead] = None,
        eventValidator: SequencedEventValidator = eventAlwaysValid,
        options: SequencerClientConfig = SequencerClientConfig(),
        topologyO: Option[SynchronizerCryptoClient] = None,
        initializeCounterAllocatorTo: Option[SequencerCounter] = None,
        mockExitOnFatalErrorO: Option[(String, TracedLogger) => TraceContext => Unit] = None,
        synchronizerPredecessor: Option[SynchronizerPredecessor] = None,
        amplificationConfig: SubmissionRequestAmplification =
          SubmissionRequestAmplification.NoAmplification,
        firstSendAsyncResponseO: Option[SendAsyncResponse] = None,
    )(implicit closeContext: CloseContext): Env[Client]

    protected def preloadStores(
        storedEvents: Seq[DecompressedSequencedEvent[ClosedEnvelope]],
        cleanPrehead: Option[SequencerCounterCursorPrehead],
        sequencedEventStore: SequencedEventStore,
        sequencerCounterTrackerStore: SequencerCounterTrackerStore,
        initializeCounterAllocatorTo: Option[SequencerCounter],
    ): Unit = {
      val signedEvents =
        storedEvents.map(event => SequencerTestUtils.aggregate(SequencerTestUtils.sign(event)))
      val preloadStores = for {
        _ <- initializeCounterAllocatorTo.traverse_(counter =>
          sequencedEventStore.reinitializeFromDbOrSetLowerBound(counter)
        )
        _ <- sequencedEventStore.store(
          signedEvents.map(SequencedEventWithTraceContext(_)(TraceContext.empty))
        )
        _ <- cleanPrehead.traverse_(prehead =>
          sequencerCounterTrackerStore.advancePreheadSequencerCounterTo(prehead)
        )
      } yield ()
      preloadStores.futureValueUS
    }

    protected def maxRequestSizeLookup: DynamicSynchronizerParametersLookup[
      SynchronizerParametersLookup.SequencerSynchronizerParameters
    ] = {
      val topologyClient = mock[SynchronizerTopologyClient]
      val mockTopologySnapshot = mock[TopologySnapshot]
      when(topologyClient.currentSnapshotApproximation(any[TraceContext]))
        .thenReturn(FutureUnlessShutdown.pure(mockTopologySnapshot))
      when(
        mockTopologySnapshot.findDynamicSynchronizerParametersOrDefault(
          any[ProtocolVersion],
          anyBoolean,
        )(any[TraceContext])
      )
        .thenReturn(FutureUnlessShutdown.pure(TestSynchronizerParameters.defaultDynamic))
      SynchronizerParametersLookup.forSequencerSynchronizerParameters(
        None,
        topologyClient,
        loggerFactory,
      )
    }

  }

  private object MockRequestSigner extends RequestSigner {
    override def signRequest[A <: HasCryptographicEvidence](
        request: A,
        hashPurpose: HashPurpose,
        snapshot: SyncCryptoApi,
        signingTimestampOverrides: Option[SigningTimestampOverrides],
    )(implicit
        ec: ExecutionContext,
        traceContext: TraceContext,
    ): EitherT[FutureUnlessShutdown, String, SignedContent[A]] = {
      val signedContent = SignedContent(
        request,
        SymbolicCrypto.emptySignature,
        None,
        testedProtocolVersion,
      )
      EitherT(FutureUnlessShutdown.pure(Either.right[String, SignedContent[A]](signedContent)))
    }
  }

  private class ConstantSequencedEventValidatorFactory(eventValidator: SequencedEventValidator)
      extends SequencedEventValidatorFactory {
    override def create(loggerFactory: NamedLoggerFactory)(implicit
        traceContext: TraceContext
    ): SequencedEventValidator =
      eventValidator
  }

  private object TestProtocolMessage
  private class TestProtocolMessage()
      extends UnsignedProtocolMessage
      with IgnoreInSerializationTestExhaustivenessCheck {
    override def psid: PhysicalSynchronizerId = fail("shouldn't be used")

    override def representativeProtocolVersion: RepresentativeProtocolVersion[companionObj.type] =
      fail("shouldn't be used")

    override protected val companionObj: AnyRef = TestProtocolMessage

    override def toProtoSomeEnvelopeContentV32: v32.EnvelopeContent.SomeEnvelopeContent =
      v32.EnvelopeContent.SomeEnvelopeContent.Empty

    override def productElement(n: Int): Any = fail("shouldn't be used")
    override def productArity: Int = fail("shouldn't be used")
    override def canEqual(that: Any): Boolean = fail("shouldn't be used")
  }

  private object RichEnvFactory extends EnvFactory[RichSequencerClient] {
    override def create(
        psid: PhysicalSynchronizerId = DefaultTestIdentities.physicalSynchronizerId,
        storedEvents: Seq[DecompressedSequencedEvent[ClosedEnvelope]],
        cleanPrehead: Option[SequencerCounterCursorPrehead],
        eventValidator: SequencedEventValidator,
        options: SequencerClientConfig,
        topologyO: Option[SynchronizerCryptoClient],
        initializeCounterAllocatorTo: Option[SequencerCounter],
        mockExitOnFatalErrorO: Option[(String, TracedLogger) => TraceContext => Unit],
        synchronizerPredecessor: Option[SynchronizerPredecessor],
        amplificationConfig: SubmissionRequestAmplification,
        firstSendAsyncResponseO: Option[SendAsyncResponse],
    )(implicit closeContext: CloseContext): Env[RichSequencerClient] = {
      val clock = new SimClock(loggerFactory = loggerFactory)
      val timeouts = DefaultProcessingTimeouts.testing
      val sendTrackerStore = new InMemorySendTrackerStore()
      val sequencedEventStore = new InMemorySequencedEventStore(loggerFactory, timeouts)
      val sequencerCounterTrackerStore =
        new InMemorySequencerCounterTrackerStore(loggerFactory, timeouts)
      val timeTracker = new SynchronizerTimeTracker(
        SynchronizerTimeTrackerConfig(),
        clock,
        new MockTimeRequestSubmitter(),
        timeouts,
        loggerFactory,
      )
      val eventValidatorFactory = new ConstantSequencedEventValidatorFactory(eventValidator)

      val topologyClient =
        topologyO.getOrElse(
          TestingTopology(Set(DefaultTestIdentities.physicalSynchronizerId))
            .build(loggerFactory)
            .forOwnerAndSynchronizer(mediatorId)
        )
      val trafficStateController = new TrafficStateController(
        mediatorId,
        loggerFactory,
        topologyClient,
        TrafficState.empty(CantonTimestamp.MinValue),
        testedProtocolVersion,
        new EventCostCalculator(loggerFactory),
        TrafficConsumptionMetrics.noop,
        DefaultTestIdentities.physicalSynchronizerId,
      )
      val sendTracker =
        new SendTracker(
          Map.empty,
          sendTrackerStore,
          metrics,
          loggerFactory,
          timeouts,
          Some(trafficStateController),
        )

      val connectionPool = MockPool(clock, firstSendAsyncResponseO)

      val transports = SequencerTransports
        .from(
          sequencerSignatureThreshold = PositiveInt.one,
          sequencerLivenessMargin = NonNegativeInt.zero,
          submissionRequestAmplification = amplificationConfig,
          sequencerConnectionPoolDelays = SequencerConnectionPoolDelays.default,
          subscriptionLivenessLimits = SubscriptionLivenessLimits.default,
        )

      val client = new RichSequencerClientImpl(
        psid,
        synchronizerPredecessor = synchronizerPredecessor,
        mediatorId,
        transports,
        connectionPool = connectionPool,
        options,
        TestingConfigInternal(),
        maxRequestSizeLookup,
        timeouts,
        eventValidatorFactory,
        clock,
        MockRequestSigner,
        sequencedEventStore,
        sendTracker,
        CommonMockMetrics.sequencerClient,
        None,
        replayConfigO = None,
        topologyClient,
        new BftTopologyForInitDownloader(loggerFactory),
        LoggingConfig(),
        Some(trafficStateController),
        exitOnFatalErrors = mockExitOnFatalErrorO.nonEmpty, // only "exit" when exit mock specified
        loggerFactory,
        futureSupervisor,
      )(parallelExecutionContext, tracer) {
        override protected def exitOnFatalError(
            message: String,
            logger: TracedLogger,
        )(implicit traceContext: TraceContext): Unit =
          mockExitOnFatalErrorO match {
            case None => super.exitOnFatalError(message, logger)(traceContext)
            case Some(exitOnFatalError) => exitOnFatalError(message, logger)(traceContext)
          }
      }

      preloadStores(
        storedEvents,
        cleanPrehead,
        sequencedEventStore,
        sequencerCounterTrackerStore,
        initializeCounterAllocatorTo,
      )

      Env(
        client,
        connectionPool,
        sequencerCounterTrackerStore,
        sequencedEventStore,
        timeTracker,
        trafficStateController,
        clock,
      )
    }
  }

  private object PekkoEnvFactory extends EnvFactory[SequencerClient] {
    override def create(
        psid: PhysicalSynchronizerId,
        storedEvents: Seq[DecompressedSequencedEvent[ClosedEnvelope]],
        cleanPrehead: Option[SequencerCounterCursorPrehead],
        eventValidator: SequencedEventValidator,
        options: SequencerClientConfig,
        topologyO: Option[SynchronizerCryptoClient],
        initializeCounterAllocatorTo: Option[SequencerCounter],
        mockExitOnFatalErrorO: Option[(String, TracedLogger) => TraceContext => Unit],
        synchronizerPredecessor: Option[SynchronizerPredecessor],
        amplificationConfig: SubmissionRequestAmplification,
        firstSendAsyncResponseO: Option[SendAsyncResponse],
    )(implicit closeContext: CloseContext): Env[SequencerClient] = {
      val clock = new SimClock(loggerFactory = loggerFactory)
      val timeouts = DefaultProcessingTimeouts.testing
      val sendTrackerStore = new InMemorySendTrackerStore()
      val sequencedEventStore = new InMemorySequencedEventStore(loggerFactory, timeouts)
      val sequencerCounterTrackerStore =
        new InMemorySequencerCounterTrackerStore(loggerFactory, timeouts)
      val timeTracker = new SynchronizerTimeTracker(
        SynchronizerTimeTrackerConfig(),
        clock,
        new MockTimeRequestSubmitter(),
        timeouts,
        loggerFactory,
      )
      val eventValidatorFactory = new ConstantSequencedEventValidatorFactory(eventValidator)
      val topologyClient = topologyO.getOrElse(
        TestingTopology()
          .build(loggerFactory)
          .forOwnerAndSynchronizer(participant1, DefaultTestIdentities.physicalSynchronizerId)
      )
      val trafficStateController = new TrafficStateController(
        participant1,
        loggerFactory,
        topologyClient,
        TrafficState.empty(CantonTimestamp.MinValue),
        testedProtocolVersion,
        new EventCostCalculator(loggerFactory),
        TrafficConsumptionMetrics.noop,
        DefaultTestIdentities.physicalSynchronizerId,
      )
      val sendTracker =
        new SendTracker(
          Map.empty,
          sendTrackerStore,
          metrics,
          loggerFactory,
          timeouts,
          Some(trafficStateController),
        )

      val connectionPool = MockPool(clock)

      val client = new SequencerClientImplPekko(
        DefaultTestIdentities.physicalSynchronizerId,
        participant1,
        SequencerClient.wrapConnection(connectionPool.connection),
        SequencerTransports.default,
        connectionPool = connectionPool,
        options,
        maxRequestSizeLookup,
        timeouts,
        eventValidatorFactory,
        clock,
        MockRequestSigner,
        sequencedEventStore,
        sendTracker,
        CommonMockMetrics.sequencerClient,
        None,
        replayEnabled = false,
        topologyClient,
        new BftTopologyForInitDownloader(loggerFactory),
        LoggingConfig(),
        Some(trafficStateController),
        exitOnTimeout = false,
        loggerFactory,
        futureSupervisor,
      )(PrettyInstances.prettyUninhabited, parallelExecutionContext, tracer, materializer)

      preloadStores(
        storedEvents,
        cleanPrehead,
        sequencedEventStore,
        sequencerCounterTrackerStore,
        initializeCounterAllocatorTo,
      )

      Env(
        client,
        connectionPool,
        sequencerCounterTrackerStore,
        sequencedEventStore,
        timeTracker,
        trafficStateController,
        clock,
      )
    }
  }
}

object SequencerClientTest {
  private final case class SentSubmission(
      submissionTime: CantonTimestamp,
      request: SubmissionRequest,
  )
}
