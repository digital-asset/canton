// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencing.service.channel

import cats.syntax.either.*
import cats.syntax.eq.*
import com.daml.nameof.NameOf.functionFullName
import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveInt}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.lifecycle.{FlagCloseable, HasCloseContext, UnlessShutdown}
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.sequencer.api.v30
import com.digitalasset.canton.sequencing.protocol.channel.{
  SequencerChannelId,
  SequencerChannelMetadata,
}
import com.digitalasset.canton.synchronizer.metrics.SequencerChannelMetrics
import com.digitalasset.canton.synchronizer.metrics.SequencerChannelMetrics.{
  CallSlotState,
  ClosedReason,
  RejectionReason,
}
import com.digitalasset.canton.synchronizer.sequencing.authentication.{
  MemberAuthenticationStore,
  StoredAuthenticationToken,
}
import com.digitalasset.canton.synchronizer.sequencing.service.channel.SequencerChannelInternalError.{
  Internal,
  InvalidRequest,
  MemberChannelsExhausted,
  PendingConnectionClosed,
  PermissionDenied,
  PoolCapacityExhausted,
  PoolClosed,
  Unavailable,
}
import com.digitalasset.canton.time.Clock.ClockHandle
import com.digitalasset.canton.time.{Clock, PositiveFiniteDuration}
import com.digitalasset.canton.topology.Member
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.tracing.TraceContext.withNewTraceContext
import com.digitalasset.canton.util.Mutex
import com.digitalasset.canton.version.ProtocolVersion
import io.grpc.stub.StreamObserver

import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal

/** GrpcSequencerChannelPool tracks active sequencer channels.
  *
  * The dynamically changing channels are kept up to date in response to
  *   1. sequencer-server initiated reasons such as sequencer shutdown or when a member's topology
  *      permissions are revoked and
  *   1. reasons arising in the sequencer channel such as when the sequencer channel conversation
  *      completes.
  *
  * As channels are initialized in a delayed fashion, the pool tracks initialized and uninitialized
  * channels separately.
  *
  * The pool holds at most maxActiveChannels channels, waiting or active, and 2 * maxActiveChannels
  * calls, each holding a slot until gRPC has ended it. So every channel can get its second member.
  *
  * Each sequencer channel has a TTL measured from when the first member connects.
  *
  * @param maxActiveChannelsPerMember
  *   How many channels one authenticated member may open, counted by its calls that have not joined
  *   a channel another member opened to it. All its calls are limited to twice this number (see
  *   [[CallSlots]]).
  */
@SuppressWarnings(Array("com.digitalasset.canton.RequireBlocking"))
private[channel] final class GrpcSequencerChannelPool(
    clock: Clock,
    memberAuthenticationStore: MemberAuthenticationStore,
    protocolVersion: ProtocolVersion, // technically the channel protocol is separate from the canton protocol, but use for now at least
    override protected val timeouts: ProcessingTimeout,
    maxActiveChannels: PositiveInt,
    maxActiveChannelsPerMember: PositiveInt,
    channelTtl: PositiveFiniteDuration,
    maxMetadataWaitingTime: PositiveFiniteDuration,
    metrics: SequencerChannelMetrics,
    protected val loggerFactory: NamedLoggerFactory,
)(implicit executionContext: ExecutionContext)
    extends FlagCloseable
    with HasCloseContext
    with NamedLogging {

  // Initialized channels merely mean that the pool has identified the members that are intending to connect to the channel,
  // but not necessarily that both members have already connected. To be more precise, at least one member has connected
  // to an initialized channel.
  // Changed only under the lock, like `uninitializedChannels`. Immutable, so that it can be read
  // without the lock: readers then use only a channel's members and `isFullyConnected`, which are
  // thread-safe.
  private val initializedChannels =
    new AtomicReference(Map.empty[SequencerChannelId, GrpcSequencerChannel])
  // The pending connections, compared by reference. Changed only under the lock, like
  // `initializedChannels`, and immutable for the same reason: the gauge reads its size without the
  // lock.
  private val uninitializedChannels =
    new AtomicReference(Vector.empty[UninitializedGrpcSequencerChannel])
  private val lock = new Mutex()

  // A call's slot is released only once gRPC has ended the call (see GrpcSequencerChannelCallEnd),
  // not when the pool closes the call.
  private val callSlots = new CallSlots(maxActiveChannels, maxActiveChannelsPerMember)

  // Exposed for tests and metrics.
  private[channel] def size: Int = initializedChannels.get().size
  private[channel] def numOfActiveChannels: Int =
    initializedChannels.get().count(_._2.isFullyConnected)
  private[channel] def numOfWaitingChannels: Int =
    initializedChannels.get().count(!_._2.isFullyConnected)
  private[channel] def numOfPendingConnections: Int = uninitializedChannels.get().size
  private[channel] def numOfAvailableSlots: Long = callSlots.numOfAvailable
  // The calls that still hold a slot, but that the pool no longer tracks: mostly calls that the
  // sequencer has closed, but gRPC has not ended yet. An active channel holds two slots, a waiting
  // channel and a pending connection one each. Read without a common snapshot, hence the clamp.
  private[channel] def numOfEndingCalls: Long = {
    val channels = initializedChannels.get().values
    val active = channels.count(_.isFullyConnected)
    val tracked = 2L * active + (channels.size - active) + numOfPendingConnections
    (2L * maxActiveChannels.value - numOfAvailableSlots - tracked).max(0L)
  }
  private[channel] def callHolders: Seq[(Option[Member], Long)] = callSlots.holders

  // Read only when the metrics are collected. Registration reads every state once, so this must
  // come after the state of the pool that the gauge reads.
  private val callSlotsGauge: AutoCloseable = metrics.registerCallSlotsGauge {
    case CallSlotState.Free => numOfAvailableSlots
    case CallSlotState.Pending => numOfPendingConnections.toLong
    case CallSlotState.Waiting => numOfWaitingChannels.toLong
    case CallSlotState.Active => 2L * numOfActiveChannels
    case CallSlotState.Ending => numOfEndingCalls
  }

  /** Whether a call of `memberO` would get a slot now, without taking one. */
  def checkFreeSlotForPing(memberO: Option[Member]): Either[SequencerChannelInternalError, Unit] =
    callSlots.checkFreeForPing(memberO, memberO.fold(0)(channelsOpenedTo))

  /** The waiting channels that other members opened to `member`. Read without the lock, so that a
    * ping never waits for it. The count is a snapshot either way, as callers use it after the lock
    * would have been released.
    */
  private def channelsOpenedTo(member: Member): Int =
    initializedChannels.get().values.count { channel =>
      !channel.isFullyConnected && channel.secondMember === member && channel.firstMember =!= member
    }

  private def checkAuthenticationToken(
      tokenO: Option[StoredAuthenticationToken]
  ): Either[SequencerChannelInternalError, Unit] =
    tokenO match {
      case Some(token) =>
        Either.cond(
          memberAuthenticationStore
            .tokenForMemberAt(token.member, token.token, clock.now)
            .isDefined,
          (),
          PermissionDenied("Authentication token has expired or been revoked."),
        )
      case None => Right(())
    }

  /** @param flowControl
    *   Manual inbound flow control of this member's call; also owns the response observer used to
    *   send to this member's client.
    * @param callEnd
    *   Completes once gRPC has ended this member's call; only then is the call's slot released
    * @param authenticatedMemberO
    *   The authenticated owner of the stream, before channel metadata is available
    * @param authenticationTokenO
    *   The captured sequencer token, rechecked during registration and initialization and used to
    *   schedule expiry
    * @param authenticationCheck
    *   Checks the initiating member's identity upon channel initialization
    * @param maxRequestSize
    *   Largest serialized request that the sequencer accepts, reported to the members on connect
    * @return
    *   GRPC request observer needed by GrpcSequencerChannelService
    */
  def createUninitializedChannel(
      flowControl: GrpcSequencerChannelFlowControl[v30.ConnectToSequencerChannelResponse],
      callEnd: Future[Unit],
      authenticatedMemberO: Option[Member],
      authenticationTokenO: Option[StoredAuthenticationToken],
      authenticationCheck: Member => Either[String, Unit],
      maxRequestSize: NonNegativeInt,
      timeouts: ProcessingTimeout,
      loggerFactory: NamedLoggerFactory,
  )(implicit
      traceContext: TraceContext
  ): Either[SequencerChannelInternalError, StreamObserver[v30.ConnectToSequencerChannelRequest]] = {
    val result = synchronizeWithClosingSync(functionFullName) {
      callSlots.withSlot(
        authenticatedMemberO,
        authenticatedMemberO.fold(0)(channelsOpenedTo),
        callEnd,
      ) { slot =>
        // The member could be revoked after the token check but before this stream is added.
        // The lock makes disconnection wait, so it can find and close this stream too.
        lock.exclusive(checkAuthenticationToken(authenticationTokenO).map { _ =>
          val authTokenExpiresAtO = authenticationTokenO.map(_.expireAt)
          val (pendingConnectionExpiresAt, pendingExpiryReason, channelExpiresAt) = {
            val now = clock.now
            val metadataExpiresAt = now.add(maxMetadataWaitingTime.duration)
            // The pending connection is closed at whichever comes first: the end of the metadata
            // wait or the expiry of the member's token.
            val (pendingExpiresAt, pendingExpiryReason) = authTokenExpiresAtO match {
              case Some(tokenExpiresAt) if tokenExpiresAt < metadataExpiresAt =>
                (tokenExpiresAt, RejectionReason.PermissionDenied)
              case _ => (metadataExpiresAt, RejectionReason.MetadataTimeout)
            }

            (pendingExpiresAt, pendingExpiryReason, now.add(channelTtl.duration))
          }
          val pendingTtlHandle = new AtomicReference[ClockHandle[Unit]](ClockHandle.Dummy)
          val channel = new UninitializedGrpcSequencerChannel(
            flowControl,
            authenticatedMemberO,
            authTokenExpiresAtO,
            authenticationCheck,
            channel => {
              // Cancel the pending connection's TTL job.
              pendingTtlHandle.get.cancel(UnlessShutdown.unit)
              onUninitializedChannelCompleted(channel)
            },
            (channel, err) =>
              GrpcSequencerChannelPool
                .rejectionReason(err)
                .foreach(reason => detachPendingConnection(channel, Some(reason)).discard),
            protocolVersion,
            maxRequestSize,
            timeouts,
            loggerFactory,
          ) {

            /** Transitions an uninitialized channel to a newly initialized channel or an existing
              * channel already created by the "opposite" side/member, guarding the limits on
              * channels: returns Left(PoolCapacityExhausted) if the pool already holds
              * maxActiveChannels channels, and Left(MemberChannelsExhausted) if the member may not
              * open another channel.
              *
              * Also schedules closing of the channel upon member token or channel TTL expiration.
              *
              * @param metadata
              *   Sequencer channel metadata that uniquely identifies the channel and includes the
              *   members.
              * @param uninitializedChannel
              *   The uninitialized channel to initialize.
              * @param tokenExpiresAt
              *   Token expiration time
              * @param createChannel
              *   Helper to build the initialized channel from the metadata
              * @return
              *   the newly created "first" or "second" member message handler (determined by the
              *   order in which the members connect)
              */
            override protected def ensureChannelAndConnect(
                metadata: SequencerChannelMetadata,
                uninitializedChannel: UninitializedGrpcSequencerChannel,
                tokenExpiresAt: Option[CantonTimestamp],
                createChannel: SequencerChannelMetadata => GrpcSequencerChannel,
                tc: TraceContext,
            ): Either[SequencerChannelInternalError, GrpcSequencerChannelMemberMessageHandler] = {
              implicit val traceContext: TraceContext = tc
              synchronizeWithClosingSync(functionFullName) {
                lock.exclusive {
                  if (!uninitializedChannels.get().contains(uninitializedChannel))
                    Left(PendingConnectionClosed)
                  else
                    for {
                      _ <- checkAuthenticationToken(authenticationTokenO)
                      channelInfo <- initializedChannels.get().get(metadata.channelId) match {
                        case None if initializedChannels.get().sizeIs < maxActiveChannels.value =>
                          callSlots.checkOpen(slot).map { _ =>
                            logger.debug(
                              s"Creating new channel in response to connect request by first member ${metadata.initiatingMember}"
                            )
                            val newChannel = createChannel(metadata)
                            initializedChannels
                              .updateAndGet(_.updated(metadata.channelId, newChannel))
                              .discard
                            newChannel
                              .onClosed(() => removeChannel(newChannel, ClosedReason.MembersLeft))
                            // The removal on close runs later, so remove a waiting channel as soon
                            // as its first member leaves: a member joining it would wait in vain.
                            newChannel.onMemberLeaving(() => removeWaitingChannel(newChannel))
                            val handle = scheduleOwnedJob(
                              "closing channel at TTL expiry",
                              channelExpiresAt,
                            ) { _ =>
                              logger.info(
                                s"Closing channel ${metadata.channelId} because the channel TTL expired at $channelExpiresAt"
                              )
                              closeChannel(newChannel, ClosedReason.ChannelTtlExpired)
                            }
                            newChannel.onClosed(() => handle.cancel(UnlessShutdown.unit))
                            (newChannel, newChannel.firstMemberHandler)
                          }
                        case None =>
                          logger.debug(
                            s"Cannot create channel ${metadata.channelId} initiated by ${metadata.initiatingMember}: ${PoolCapacityExhausted.message}"
                          )
                          Left(PoolCapacityExhausted)
                        case Some(existingChannel) =>
                          for {
                            _ <- Either.cond(
                              !existingChannel.isFullyConnected,
                              (),
                              InvalidRequest(
                                s"Sequencer channel ${metadata.channelId} already exists: $metadata"
                              ),
                            )
                            _ = logger.debug(
                              s"Attaching to existing channel in response to connect request by second member ${metadata.initiatingMember}"
                            )
                            // If channel already exists, we expect the opposite member positions to reflect that
                            // channel.firstMemberToConnect has already connected and channel.secondMemberToConnect
                            // is now connecting and that each request to the channel expects the other member.
                            _ <- Either.cond(
                              existingChannel.secondMember === metadata.initiatingMember,
                              (),
                              InvalidRequest(
                                s"Sequencer channel ${metadata.channelId} initiating member mismatch: Expected ${existingChannel.secondMember}, but request contains ${metadata.initiatingMember}."
                              ),
                            )
                            _ <- Either.cond(
                              existingChannel.firstMember === metadata.receivingMember,
                              (),
                              InvalidRequest(
                                s"Sequencer channel ${metadata.channelId} connect-to member mismatch: Expected ${existingChannel.firstMember}, but request contains ${metadata.receivingMember}."
                              ),
                            )
                            // Joining its own channel still counts toward what the member may open
                            _ <-
                              if (existingChannel.firstMember === metadata.initiatingMember)
                                callSlots.checkOpen(slot)
                              else Either.unit
                            handler <- existingChannel.addSecondMemberToConnectHandler(
                              uninitializedChannel.flowControl
                            )
                            _ = callSlots.joined(slot, existingChannel.firstMember)
                          } yield (existingChannel, handler)
                      }
                      _ = uninitializedChannels
                        .updateAndGet(_.filterNot(_ eq uninitializedChannel))
                        .discard
                      // Cancel the pending connection's TTL job.
                      _ = pendingTtlHandle.get.cancel(UnlessShutdown.unit)
                      (channel, handler) = channelInfo
                      // schedule expiring the channel once token expires
                      // this could potentially happen immediately if the expiration has already passed.
                      _ = tokenExpiresAt.foreach { ts =>
                        val handle = scheduleOwnedJob(
                          "closing channel at member token expiry",
                          ts,
                        ) { _ =>
                          logger.info(
                            s"Closing channel ${metadata.channelId} because the token of ${metadata.initiatingMember} expired at $ts"
                          )
                          closeChannel(channel, ClosedReason.TokenExpired)
                        }
                        channel.onClosed(() => handle.cancel(UnlessShutdown.unit))
                      }
                    } yield handler
                }
              } onShutdown Left(PoolClosed)
            }
          }
          uninitializedChannels.updateAndGet(_ :+ channel).discard

          val handle = scheduleOwnedJob(
            "closing pending channel connection at TTL expiry",
            pendingConnectionExpiresAt,
          ) { _ =>
            closeIfStillPending(channel, pendingExpiryReason)
          }
          pendingTtlHandle.set(handle)

          channel.requestObserverAdapter
        })
      }
    } onShutdown Left(PoolClosed)
    result match {
      case Left(error) =>
        GrpcSequencerChannelPool.rejectionReason(error).foreach(metrics.markRejected)
      // Counted by its pending connection if that is rejected later
      case Right(_) => ()
    }
    result
  }

  /** Schedules `action` at `ts`. The job is cancelled when the pool closes and through the returned
    * handle (normal path). The action does nothing if the pool is already closing.
    */
  private def scheduleOwnedJob(taskName: String, ts: CantonTimestamp)(action: TraceContext => Unit)(
      implicit traceContext: TraceContext
  ): ClockHandle[Unit] =
    clock
      .scheduleAtCancellable[Unit](
        _ =>
          synchronizeWithClosingSync(taskName)(action(traceContext))
            .onShutdown(logger.debug(s"Skipping '$taskName': pool is closing")),
        s"${getClass.getName}: $taskName",
        ts,
      )
      ._2

  /** Removes `channel` from the pending connections. Returns false if someone else already removed
    * it (initialized, completed or closed). Acquires pool `lock`.
    *
    * @param rejectedFor
    *   Why the call is rejected, if it is: counted only if this call detaches the channel, so that
    *   each call is counted at most once
    */
  private def detachPendingConnection(
      channel: UninitializedGrpcSequencerChannel,
      rejectedFor: Option[RejectionReason] = None,
  ): Boolean =
    lock.exclusive {
      val detached =
        uninitializedChannels.getAndUpdate(_.filterNot(_ === channel)).exists(_ === channel)
      if (detached) rejectedFor.foreach(metrics.markRejected)
      detached
    }

  /** Removes `channel` from the pool, if it is still the channel registered under its id. Does not
    * close it.
    *
    * @param channel
    *   The channel to be removed
    * @param reason
    *   Why the channel is removed; counted only if this call removes it
    */
  @SuppressWarnings(Array("org.wartremover.warts.Equals"))
  private def removeChannel(channel: GrpcSequencerChannel, reason: ClosedReason)(implicit
      traceContext: TraceContext
  ): Unit =
    lock.exclusive {
      initializedChannels.get().get(channel.channelId) match {
        case Some(ch) if ch eq channel =>
          initializedChannels.updateAndGet(_ - channel.channelId).discard
          metrics.markClosed(reason)
          logger.debug(s"Removed channel ${channel.channelId}")
        case _ =>
          // No-op - channel already removed or replaced by a newer channel with the same id
          ()
      }
    }

  private def removeWaitingChannel(channel: GrpcSequencerChannel)(implicit
      traceContext: TraceContext
  ): Unit =
    lock.exclusive(
      if (!channel.isFullyConnected) removeChannel(channel, ClosedReason.MembersLeft)
    )

  private def closeChannel(
      channel: GrpcSequencerChannel,
      reason: ClosedReason,
      waitForClosed: Boolean = false,
  )(implicit traceContext: TraceContext): Unit = {
    removeChannel(channel, reason)
    try {
      logger.debug(s"Closing channel ${channel.channelId}")
      channel.close()
      if (waitForClosed) {
        timeouts.network.await(s"closing channel ${channel.channelId}")(channel.closedF)
      }
    } catch {
      // We don't want to throw if closing fails because it will stop the chain of closing subsequent channels
      case NonFatal(e) => logger.warn(s"Failed to close channel ${channel.channelId}", e)
    }
  }

  def closeChannels(
      memberO: Option[Member] = None, // None means close all channels i.e. of all members
      waitForClosed: Boolean = false,
  )(implicit
      traceContext: TraceContext
  ): Unit = {
    // Channels and pending connections are closed with the pool, or because their member was
    // disconnected.
    val (channelReason, pendingReason) =
      if (isClosing) (ClosedReason.PoolClosed, RejectionReason.PoolClosed)
      else (ClosedReason.MemberDisconnected, RejectionReason.PendingConnectionClosed)
    val (channels, pending) = lock.exclusive {
      val channels = initializedChannels.get().toList.filter { case (_, ch) =>
        memberO.forall(m => m === ch.firstMember || m === ch.secondMember)
      }
      channels.foreach { case (_, ch) => removeChannel(ch, channelReason) }
      val pending = uninitializedChannels.get().filter { ch =>
        memberO.forall(ch.authenticatedMemberO.contains)
      }
      pending.foreach(ch => detachPendingConnection(ch, Some(pendingReason)).discard)
      (channels, pending)
    }
    pending.foreach { ch =>
      // A failure to close one pending connection must not stop closing the others.
      try ch.close()
      catch {
        case NonFatal(e) => logger.warn("Failed to close pending connection", e)
      }
    }
    channels.foreach { case (_, ch) => closeChannel(ch, channelReason, waitForClosed) }
  }

  private def onUninitializedChannelCompleted(
      channel: UninitializedGrpcSequencerChannel
  )(implicit traceContext: TraceContext): Unit =
    if (!detachPendingConnection(channel)) logger.debug("Pending connection already detached")

  private def closeIfStillPending(
      channel: UninitializedGrpcSequencerChannel,
      reason: RejectionReason,
  )(implicit traceContext: TraceContext): Unit =
    if (detachPendingConnection(channel, Some(reason))) {
      logger.info(s"Closing pending sequencer channel connection at its deadline: ${reason.label}")
      channel.close()
    }

  override def onClosed(): Unit =
    withNewTraceContext("close_grpc_channel") { implicit traceContext =>
      logger.debug("Closing all channels in pool")
      // Wait for the channels to actually close in case they are already in the process of closing
      // in which case FlagClosable doesn't wait.
      try closeChannels(waitForClosed = true)
      finally callSlotsGauge.close()
    }
}

private[channel] object GrpcSequencerChannelPool {

  /** The reason under which a call rejected with `err` is counted, if it is counted at all.
    * [[SequencerChannelInternalError.Unavailable]] and [[SequencerChannelInternalError.Internal]]
    * are faults of the sequencer, not rejections by the pool.
    */
  def rejectionReason(err: SequencerChannelInternalError): Option[RejectionReason] =
    err match {
      case PoolCapacityExhausted => Some(RejectionReason.PoolCapacityExhausted)
      case _: MemberChannelsExhausted => Some(RejectionReason.MemberChannelsExhausted)
      case _: PermissionDenied => Some(RejectionReason.PermissionDenied)
      case _: InvalidRequest => Some(RejectionReason.InvalidRequest)
      case PendingConnectionClosed => Some(RejectionReason.PendingConnectionClosed)
      case PoolClosed => Some(RejectionReason.PoolClosed)
      case _: Unavailable | _: Internal => None
    }
}
