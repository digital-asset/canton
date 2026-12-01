// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencing.service

import cats.data.EitherT
import com.digitalasset.canton.crypto.provider.symbolic.SymbolicCrypto
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.sequencer.api.v30
import com.digitalasset.canton.sequencing.*
import com.digitalasset.canton.sequencing.SequencerTestUtils.MockMessageContent
import com.digitalasset.canton.sequencing.client.SequencerSubscription
import com.digitalasset.canton.sequencing.client.SequencerSubscriptionError.SequencedEventError
import com.digitalasset.canton.sequencing.client.transports.ServerSubscriptionCloseReason
import com.digitalasset.canton.sequencing.protocol.*
import com.digitalasset.canton.sequencing.traffic.TrafficReceipt
import com.digitalasset.canton.store.SequencedEventStore.SequencedEventWithTraceContext
import com.digitalasset.canton.synchronizer.sequencer.errors.CreateSubscriptionError
import com.digitalasset.canton.topology.{
  DefaultTestIdentities,
  ParticipantId,
  SynchronizerId,
  UniqueIdentifier,
}
import com.digitalasset.canton.tracing.SerializableTraceContext
import com.digitalasset.canton.{BaseTest, HasExecutionContext}
import io.grpc.Status.Code
import io.grpc.StatusException
import org.mockito.ArgumentCaptor
import org.scalatest.wordspec.AnyWordSpec

import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Promise}

class GrpcManagedSubscriptionTest extends AnyWordSpec with BaseTest with HasExecutionContext {

  @SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
  private class Env {
    val sequencerSubscription = mock[SequencerSubscription[SequencedEventError]]
    val synchronizerId = SynchronizerId(
      UniqueIdentifier.tryFromProtoPrimitive("da::default")
    ).toPhysical
    var handler: Option[SequencedEventOrErrorHandler[SequencedEventError]] = None
    val member = ParticipantId(DefaultTestIdentities.uid)
    val observer = mock[GrpcObserverHandle[v30.SubscriptionResponse]]

    def createSequencerSubscription(
        newHandler: SequencedEventOrErrorHandler[SequencedEventError]
    ): EitherT[FutureUnlessShutdown, CreateSubscriptionError, SequencerSubscription[
      SequencedEventError
    ]] = {
      handler = Some(newHandler)
      EitherT.rightT[FutureUnlessShutdown, CreateSubscriptionError](sequencerSubscription)
    }

    def deliver(): Unit = {
      val message = MockMessageContent.toByteString
      val event = SignedContent(
        Deliver.create(
          None,
          CantonTimestamp.Epoch,
          synchronizerId,
          Some(MessageId.tryCreate("test-deliver")),
          Batch(
            List(
              ClosedUncompressedEnvelope
                .create(message, Recipients.cc(member), Seq.empty, testedProtocolVersion)
            ),
            testedProtocolVersion,
          ),
          Option.empty[TrafficReceipt],
          testedProtocolVersion,
        ),
        SymbolicCrypto.emptySignature,
        None,
        testedProtocolVersion,
      )
      handler.fold(fail("handler not registered"))(h =>
        Await.result(h(Right(SequencedEventWithTraceContext(event)(traceContext))), 5.seconds)
      )
    }

    private def toSubscriptionResponseV30(event: SequencedSerializedEvent) =
      v30.SubscriptionResponse(
        signedSequencedEvent = event.signedEvent.toByteString,
        Some(SerializableTraceContext(event.traceContext).toProtoV30),
      )

    def newManagedSubscription(
        createSubscription: SequencedEventOrErrorHandler[SequencedEventError] => EitherT[
          FutureUnlessShutdown,
          CreateSubscriptionError,
          SequencerSubscription[SequencedEventError],
        ],
        ec: ExecutionContext = parallelExecutionContext,
    ) =
      new GrpcManagedSubscription(
        createSubscription,
        observer,
        member,
        None,
        timeouts,
        loggerFactory,
        toSubscriptionResponseV30,
      )(ec)

    def createManagedSubscription() = {
      val subscription = newManagedSubscription(createSequencerSubscription)
      subscription.initialize().futureValueUS
      subscription
    }
  }

  "GrpcManagedSubscription" should {
    "send received events" in new Env {
      createManagedSubscription()
      when(observer.onNext(any[v30.SubscriptionResponse])).thenReturn(FutureUnlessShutdown.unit)
      deliver()
      verify(observer).onNext(any[v30.SubscriptionResponse])
    }

    "if closed externally the observer is completed, the subscription is closed, but the closed callback is not called" in new Env {
      val subscription = createManagedSubscription()
      subscription.close()
      verify(sequencerSubscription).close()
      verify(observer).onCompleted()
    }

    "if the close is transient, the observer receives an UNAVAILABLE status with the transient reason, the subscription is closed, but the closed callback is not called" in new Env {
      val subscription = createManagedSubscription()
      val closeReason = ServerSubscriptionCloseReason.TokenExpired
      subscription.transientClose(closeReason)

      verify(sequencerSubscription).close()
      val argCapture = ArgumentCaptor.forClass(classOf[Throwable])
      verify(observer).onError(argCapture.capture())
      inside(argCapture.getValue) { case exc: StatusException =>
        val status = exc.getStatus
        status.getCode shouldBe Code.UNAVAILABLE
        status.getDescription shouldBe closeReason.description
      }
    }

    "close the underlying subscription if it is created after the managed subscription was closed" in new Env {
      // Runs every callback immediately on the completing thread
      val sameThreadEc: ExecutionContext = new ExecutionContext {
        override def execute(runnable: Runnable): Unit = runnable.run()
        override def reportFailure(cause: Throwable): Unit = throw cause
      }
      val created =
        Promise[Either[CreateSubscriptionError, SequencerSubscription[SequencedEventError]]]()
      val subscription = newManagedSubscription(
        _ => EitherT(FutureUnlessShutdown.outcomeF(created.future)(sameThreadEc)),
        sameThreadEc,
      )

      // Mirrors SubscriptionPool.create closing a cancelled subscription as soon as initialize() completes
      val closedF = subscription.initialize().map(_ => subscription.close())(sameThreadEc)
      created.success(Right(sequencerSubscription))
      closedF.futureValueUS

      verify(observer).onCompleted()
      verify(sequencerSubscription).close()
    }
  }
}
