// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencing.service.channel

import cats.Eq
import cats.syntax.eq.*
import com.digitalasset.canton.concurrent.DirectExecutionContext.directExecutionContext
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.synchronizer.sequencing.service.channel.CallSlots.CallSlot
import com.digitalasset.canton.synchronizer.sequencing.service.channel.SequencerChannelInternalError.{
  Internal,
  MemberChannelsExhausted,
  PoolCapacityExhausted,
}
import com.digitalasset.canton.topology.Member

import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import scala.concurrent.Future
import scala.util.Try

/** Slots for the calls of sequencer channels: 2 * maxActiveChannels in total. A call holds its slot
  * until gRPC has ended the call, which can be after its channel is closed.
  *
  * An authenticated member may hold 2 * maxActiveChannelsPerMember calls. Of these, the calls that
  * have not joined a channel another member opened to it may open channels, up to
  * maxActiveChannelsPerMember. A member at that limit still gets a slot for each waiting channel
  * that another member opened to it, but such a call can only join another member's channel. So
  * members at their limits never wait for each other: at most half of their calls wait for another
  * member.
  *
  * For opening, joining and waiting channels, see [[GrpcSequencerChannel]].
  */
private[channel] final class CallSlots(
    maxActiveChannels: PositiveInt,
    maxActiveChannelsPerMember: PositiveInt,
) {

  // Replaced as a whole, so that the pool's and the members' counts change together. Update only
  // with getAndUpdate/updateAndGet, never with get then set, which can lose a concurrent update.
  // Their update functions may run more than once: keep them pure.
  private val state = new AtomicReference(
    CallSlots.State(available = 2L * maxActiveChannels.value, perMember = Map.empty)
  )

  def numOfAvailable: Long = state.get().available

  /** Who holds the calls, most first: each authenticated member with its calls, and None with the
    * calls without an authenticated member. From one snapshot of the state.
    */
  def holders: Seq[(Option[Member], Long)] = {
    val current = state.get()
    val byMember = current.perMember.toSeq.map { case (member, held) =>
      Option(member) -> held.calls.toLong
    }
    val unauthenticated =
      2L * maxActiveChannels.value - current.available - byMember.map(_._2).sum
    (byMember :+ (None -> unauthenticated))
      .filter { case (_, calls) => calls > 0 }
      .sortBy { case (memberO, calls) => (-calls, memberO.fold("")(_.toProtoPrimitive)) }
  }

  /** Takes a slot for a call of `memberO` and runs `accept`. If `accept` fails or throws, releases
    * the slot; otherwise the call holds the slot until `callEnd` completes.
    *
    * @param openedTo
    *   the waiting channels that other members opened to `memberO`
    */
  def withSlot[T](memberO: Option[Member], openedTo: Int, callEnd: Future[Unit])(
      accept: CallSlot => Either[SequencerChannelInternalError, T]
  ): Either[SequencerChannelInternalError, T] =
    acquire(memberO, openedTo).flatMap { _ =>
      val slot = new CallSlot(memberO)
      val result: Either[SequencerChannelInternalError, T] =
        Try(accept(slot)).fold(
          error => Left(Internal("Failed to accept the call.", Some(error))),
          identity,
        )
      result match {
        case Right(_) => callEnd.onComplete(_ => release(slot))(directExecutionContext)
        case Left(_) => release(slot)
      }
      result
    }

  /** Whether a call of `memberO` would get a slot now, without taking one. */
  def checkFreeForPing(
      memberO: Option[Member],
      openedTo: Int,
  ): Either[SequencerChannelInternalError, Unit] =
    state.get().acquire(memberO, openedTo, maxActiveChannelsPerMember).map(_ => ())

  /** Whether the call may open a new channel, or join its member's own channel: only if its member
    * is within its limit.
    */
  def checkOpen(slot: CallSlot): Either[SequencerChannelInternalError, Unit] =
    slot.memberO match {
      case Some(member)
          if state.get().heldBy(member).notJoined > maxActiveChannelsPerMember.value =>
        Left(MemberChannelsExhausted(member, maxActiveChannelsPerMember))
      case _ => Right(())
    }

  /** The call has joined a channel that `openedBy` opened. If that is another member, the call no
    * longer counts toward the channels its member may open.
    */
  def joined(slot: CallSlot, openedBy: Member): Unit =
    slot.memberO.filter(_ =!= openedBy).foreach { member =>
      if (slot.notJoined.compareAndSet(true, false))
        state.updateAndGet(_.joined(member)).discard
    }

  private def acquire(
      memberO: Option[Member],
      openedTo: Int,
  ): Either[SequencerChannelInternalError, Unit] = {
    val before = state.getAndUpdate(current =>
      current.acquire(memberO, openedTo, maxActiveChannelsPerMember).getOrElse(current)
    )
    // `before` is the state that the update replaced. `State.acquire` is pure, so applying it to
    // `before` again gives the decision that was applied: the slot, or the reason for rejecting.
    before.acquire(memberO, openedTo, maxActiveChannelsPerMember).map(_ => ())
  }

  private def release(slot: CallSlot): Unit = {
    val notJoined = slot.notJoined.getAndSet(false)
    state.updateAndGet(_.release(slot.memberO, notJoined)).discard
  }
}

private[channel] object CallSlots {

  /** The slot of one call. */
  final class CallSlot private[CallSlots] (val memberO: Option[Member]) {
    // Cleared once, by `joined` or when gRPC ends the call: whichever is first updates the count.
    private[CallSlots] val notJoined = new AtomicBoolean(memberO.isDefined)
  }

  /** @param calls
    *   the member's calls that hold a slot
    * @param notJoined
    *   those of them that have not joined a channel another member opened to it
    */
  private final case class MemberCalls(calls: Int, notJoined: Int)
  private object MemberCalls {
    implicit val eqMemberCalls: Eq[MemberCalls] = Eq.fromUniversalEquals
  }
  private val NoCalls = MemberCalls(0, 0)

  /** @param available
    *   the pool's free slots
    * @param perMember
    *   the calls of each member; members with none have no entry
    */
  private final case class State(available: Long, perMember: Map[Member, MemberCalls]) {

    /** The state with one more call of `memberO`, or why the call gets no slot. A call without an
      * authenticated member counts only toward the pool.
      *
      * @param openedTo
      *   the waiting channels that other members opened to `memberO`
      */
    def acquire(
        memberO: Option[Member],
        openedTo: Int,
        maxActiveChannelsPerMember: PositiveInt,
    ): Either[SequencerChannelInternalError, State] = {
      val limit = maxActiveChannelsPerMember.value.toLong
      val held = memberO.fold(NoCalls)(heldBy)
      memberO match {
        // The member's limits: at most 2 * limit calls, joined or not. And at most `limit` calls
        // that have not joined another member's channel, plus one for each waiting channel opened
        // to the member; an extra call can only join another member's channel (see `checkOpen`).
        case Some(member) if held.calls >= 2 * limit || held.notJoined >= limit + openedTo =>
          Left(MemberChannelsExhausted(member, maxActiveChannelsPerMember))
        // The pool's limit: 2 * maxActiveChannels calls.
        case _ if available <= 0 => Left(PoolCapacityExhausted)
        // Take a slot. The call counts as not joined until it joins another member's channel.
        case _ =>
          val added = MemberCalls(held.calls + 1, held.notJoined + 1)
          Right(State(available - 1, memberO.fold(perMember)(perMember.updated(_, added))))
      }
    }

    def heldBy(member: Member): MemberCalls = perMember.getOrElse(member, NoCalls)

    /** Frees the slot of an ended call and its member's counts. */
    def release(memberO: Option[Member], notJoined: Boolean): State = {
      val notJoinedEnded = if (notJoined) 1 else 0
      State(
        available + 1,
        memberO.fold(perMember)(updated(_) { held =>
          MemberCalls(held.calls - 1, held.notJoined - notJoinedEnded)
        }),
      )
    }

    def joined(member: Member): State =
      State(available, updated(member)(held => held.copy(notJoined = held.notJoined - 1)))

    // Removes an entry only once both counts are 0: `joined` and `release` of one call may
    // apply in either order.
    private def updated(member: Member)(
        update: MemberCalls => MemberCalls
    ): Map[Member, MemberCalls] =
      perMember.updatedWith(member)(_.map(update).filter(_ =!= NoCalls))
  }
}
