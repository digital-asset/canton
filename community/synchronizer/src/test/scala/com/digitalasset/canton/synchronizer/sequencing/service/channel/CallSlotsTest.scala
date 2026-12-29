// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencing.service.channel

import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.synchronizer.sequencing.service.channel.SequencerChannelInternalError.{
  Internal,
  MemberChannelsExhausted,
  PoolCapacityExhausted,
  PoolClosed,
}
import com.digitalasset.canton.topology.{Member, ParticipantId}
import com.digitalasset.canton.{BaseTest, HasExecutionContext}
import org.scalatest.wordspec.AnyWordSpec

import scala.concurrent.{Future, Promise}

final class CallSlotsTest extends AnyWordSpec with BaseTest with HasExecutionContext {

  private val member1 = ParticipantId("member-1")
  private val member2 = ParticipantId("member-2")

  private def accept: Either[SequencerChannelInternalError, Unit] = Right(())
  private def notRun: Either[SequencerChannelInternalError, Unit] =
    fail("accept must not run for a rejected call")

  "CallSlots" should {

    "admit calls while slots are free" in {
      val slots = new CallSlots(PositiveInt.one, PositiveInt.MaxValue)

      slots.withSlot(None, 0, Future.never)(_ => accept) shouldBe Right(())
      slots.withSlot(Some(member1), 0, Future.never)(_ => accept) shouldBe Right(())
      slots.numOfAvailable shouldBe 0
      slots.withSlot(Some(member2), 0, Future.never)(_ => notRun) shouldBe Left(
        PoolCapacityExhausted
      )
    }

    "hold a call's slot until gRPC has ended the call" in {
      val slots = new CallSlots(PositiveInt.one, PositiveInt.one)
      val callEnd = Promise[Unit]()

      slots.withSlot(Some(member1), 0, callEnd.future)(_ => accept) shouldBe Right(())
      slots.numOfAvailable shouldBe 1
      slots.withSlot(Some(member1), 0, Future.never)(_ => notRun) shouldBe
        Left(MemberChannelsExhausted(member1, PositiveInt.one))

      callEnd.success(())
      slots.numOfAvailable shouldBe 2
      slots.withSlot(Some(member1), 0, Future.never)(_ => accept) shouldBe Right(())
    }

    "release the slot if accepting the call fails or throws" in {
      val slots = new CallSlots(PositiveInt.one, PositiveInt.one)
      val failure = new RuntimeException("accept failed")

      slots.withSlot(Some(member1), 0, Future.never)(_ => Left(PoolClosed)) shouldBe Left(
        PoolClosed
      )
      slots.withSlot(Some(member1), 0, Future.never)(_ => throw failure) shouldBe
        Left(Internal("Failed to accept the call.", Some(failure)))
      slots.numOfAvailable shouldBe 2
      slots.withSlot(Some(member1), 0, Future.never)(_ => accept) shouldBe Right(())
    }

    "take no slot for a rejected call" in {
      val slots = new CallSlots(PositiveInt.two, PositiveInt.two)
      val callEnd = Promise[Unit]()

      slots.withSlot(Some(member1), 0, callEnd.future)(_ => accept) shouldBe Right(())
      slots.withSlot(Some(member1), 0, Future.never)(_ => accept) shouldBe Right(())
      // Rejected by the member's limit: the pool's slots stay free
      slots.withSlot(Some(member1), 0, Future.never)(_ => notRun) shouldBe
        Left(MemberChannelsExhausted(member1, PositiveInt.two))
      slots.numOfAvailable shouldBe 2

      slots.withSlot(Some(member2), 0, Future.never)(_ => accept) shouldBe Right(())
      slots.withSlot(None, 0, Future.never)(_ => accept) shouldBe Right(())
      // Rejected by the pool's limit: member2 keeps its second slot
      slots.withSlot(Some(member2), 0, Future.never)(_ => notRun) shouldBe Left(
        PoolCapacityExhausted
      )
      callEnd.success(())
      slots.withSlot(Some(member2), 0, Future.never)(_ => accept) shouldBe Right(())
    }

    "give a member at its limit a slot for each channel opened to it" in {
      val slots = new CallSlots(PositiveInt.tryCreate(10), PositiveInt.one)

      slots.withSlot(Some(member1), 0, Future.never)(_ => accept) shouldBe Right(())
      slots.withSlot(Some(member1), 0, Future.never)(_ => notRun) shouldBe
        Left(MemberChannelsExhausted(member1, PositiveInt.one))
      slots.withSlot(Some(member1), 1, Future.never)(_ => accept) shouldBe Right(())
      slots.withSlot(Some(member1), 1, Future.never)(_ => notRun) shouldBe
        Left(MemberChannelsExhausted(member1, PositiveInt.one))
      // Never more than twice its limit
      slots.withSlot(Some(member1), 2, Future.never)(_ => notRun) shouldBe
        Left(MemberChannelsExhausted(member1, PositiveInt.one))
    }

    "let a call open a channel only within its member's limit" in {
      val slots = new CallSlots(PositiveInt.tryCreate(10), PositiveInt.one)

      slots.withSlot(Some(member1), 0, Future.never)(slots.checkOpen) shouldBe Right(())
      // Admitted for a channel opened to member1, which is at its limit
      slots.withSlot(Some(member1), 1, Future.never)(slots.checkOpen) shouldBe
        Left(MemberChannelsExhausted(member1, PositiveInt.one))
      slots.numOfAvailable shouldBe 19
    }

    "count a call that joined another member's channel only toward its member's calls" in {
      val slots = new CallSlots(PositiveInt.tryCreate(10), PositiveInt.one)
      val callEnd = Promise[Unit]()

      slots.withSlot(Some(member1), 0, callEnd.future) { slot =>
        slots.joined(slot, openedBy = member2)
        accept
      } shouldBe Right(())
      // member1 can still open a channel, but then holds twice its limit of calls
      slots.withSlot(Some(member1), 0, Future.never)(slots.checkOpen) shouldBe Right(())
      slots.withSlot(Some(member1), 1, Future.never)(_ => notRun) shouldBe
        Left(MemberChannelsExhausted(member1, PositiveInt.one))
      slots.numOfAvailable shouldBe 18

      // Ending the joined call frees one of member1's calls
      callEnd.success(())
      slots.numOfAvailable shouldBe 19
      slots.withSlot(Some(member1), 1, Future.never)(_ => accept) shouldBe Right(())
    }

    "keep counting a call that joined its member's own channel" in {
      val slots = new CallSlots(PositiveInt.tryCreate(10), PositiveInt.two)

      slots.withSlot(Some(member1), 0, Future.never)(_ => accept) shouldBe Right(())
      slots.withSlot(Some(member1), 0, Future.never) { slot =>
        slots.joined(slot, openedBy = member1)
        accept
      } shouldBe Right(())
      // A channel to itself takes two of member1's slots
      slots.withSlot(Some(member1), 0, Future.never)(_ => notRun) shouldBe
        Left(MemberChannelsExhausted(member1, PositiveInt.two))
    }

    "admit no more calls than its limits allow when calls arrive concurrently" in {
      val slots = new CallSlots(PositiveInt.tryCreate(50), PositiveInt.tryCreate(60))
      val callEnd = Promise[Unit]()

      val admitted = Future
        .traverse((1 to 200).toList) { i =>
          val member = if (i % 2 == 0) member1 else member2
          Future(member -> slots.withSlot(Some(member), 0, callEnd.future)(_ => accept))
        }
        .futureValue
        .collect { case (member, Right(())) => member }

      // All 100 slots of the pool are taken, and neither member holds more than 60
      admitted should have size 100
      admitted.count(_ == member1) should be <= 60
      admitted.count(_ == member2) should be <= 60
      slots.numOfAvailable shouldBe 0

      callEnd.success(())
      slots.numOfAvailable shouldBe 100
    }

    "report who holds the calls" in {
      val slots = new CallSlots(PositiveInt.tryCreate(10), PositiveInt.MaxValue)
      def takeSlot(memberO: Option[Member], callEnd: Future[Unit] = Future.never): Unit =
        slots.withSlot(memberO, 0, callEnd)(_ => accept).value

      slots.holders shouldBe empty

      val member1CallEnd = Promise[Unit]()
      takeSlot(Some(member1), member1CallEnd.future)
      takeSlot(Some(member2))
      takeSlot(Some(member2))
      takeSlot(None)

      // Most calls first; ties in a fixed order
      slots.holders shouldBe Seq(Some(member2) -> 2L, None -> 1L, Some(member1) -> 1L)

      // A member whose calls have all ended holds none
      member1CallEnd.success(())
      slots.holders shouldBe Seq(Some(member2) -> 2L, None -> 1L)
    }
  }
}
