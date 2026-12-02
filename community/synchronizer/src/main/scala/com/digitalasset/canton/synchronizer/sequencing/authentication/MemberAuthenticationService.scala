// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencing.authentication

import cats.data.EitherT
import cats.syntax.bifunctor.*
import com.daml.nameof.NameOf.functionFullName
import com.digitalasset.canton.SequencerCounter
import com.digitalasset.canton.config.{BatchingConfig, ProcessingTimeout}
import com.digitalasset.canton.crypto.*
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.error.FatalError
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{
  FlagCloseable,
  FutureUnlessShutdown,
  HasCloseContext,
  UnlessShutdown,
}
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.sequencing.authentication.MemberAuthentication.*
import com.digitalasset.canton.sequencing.authentication.grpc.AuthenticationTokenWithExpiry
import com.digitalasset.canton.sequencing.authentication.{AuthenticationToken, MemberAuthentication}
import com.digitalasset.canton.synchronizer.config.SequencerPublicApiAuthConfig
import com.digitalasset.canton.time.{Clock, NonNegativeFiniteDuration}
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.client.TopologySnapshot
import com.digitalasset.canton.topology.processing.*
import com.digitalasset.canton.topology.transaction.*
import com.digitalasset.canton.topology.transaction.SignedTopologyTransaction.GenericSignedTopologyTransaction
import com.digitalasset.canton.tracing.{TraceContext, Traced}
import com.digitalasset.canton.util.{EitherTUtil, MonadUtil}
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.nonempty.NonEmpty

import java.time.Duration
import scala.concurrent.ExecutionContext

/** Issues bearer tokens to active members after verifying a challenge response against their
  * topology-authorized authentication signing keys. Tokens authenticate connections to the
  * sequencer, including sequencer-to-sequencer P2P connections.
  *
  * Assuming the synchronizer already knows the member's public keys:
  *   1. The member requests a challenge. 2. The service returns a nonce and the fingerprints of
  *      acceptable signing keys. 3. The member signs a hash of the nonce and physical synchronizer
  *      ID and returns the signature. For sequencer members from protocol version 38, the hash
  *      additionally binds a versioned domain separator, the verifier's sequencer ID, and the
  *      host/port of the endpoint dialed. 4. The service verifies the signature, consumes the
  *      unexpired nonce, and issues an expiring token. For verifier-bound authentication,
  *      verification uses the local sequencer's configured identity and external endpoint, not
  *      values supplied by the requester. 5. The member presents the token on subsequent
  *      authenticated calls.
  *
  * Sequencer authentication from protocol version 38 requires verifier binding and does not fall
  * back to the legacy handshake. Participant and mediator authentication, and sequencer
  * authentication below protocol version 38, retain the nonce-and-synchronizer-ID signature.
  *
  * @param invalidateMemberCallback
  *   Called when a member is explicitly deactivated on the synchronizer so all active subscriptions
  *   for this member should be terminated.
  */
class MemberAuthenticationService(
    synchronizerId: PhysicalSynchronizerId,
    cryptoApi: SynchronizerCryptoClient,
    store: MemberAuthenticationStore,
    clock: Clock,
    nonceExpirationInterval: Duration,
    val maxTokenExpirationInterval: Duration,
    useExponentialRandomTokenExpiration: Boolean,
    invalidateMemberCallback: Traced[Member] => Unit,
    isTopologyInitialized: FutureUnlessShutdown[Unit],
    override val timeouts: ProcessingTimeout,
    batchingConfig: BatchingConfig,
    val loggerFactory: NamedLoggerFactory,
    authConfig: SequencerPublicApiAuthConfig = SequencerPublicApiAuthConfig(),
)(implicit ec: ExecutionContext, traceContext: TraceContext)
    extends NamedLogging
    with FlagCloseable
    with HasCloseContext {

  /** Synchronizer generates or retrieves the unique nonce for the participant to use, concatenates
    * it with the allowed signing key fingerprints and returns the tuple as the challenge. We expect
    * to find a key with usage 'SequencerAuthentication' to sign these messages.
    */
  def generateChallenge(member: Member)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, AuthenticationError, (Nonce, NonEmpty[Seq[Fingerprint]])] =
    for {
      _ <- EitherT.right(waitForInitialized)
      snapshot <- EitherT.liftF(cryptoApi.ips.currentSnapshotApproximation)
      _ <- isActive(member)
      fingerprints <- EitherT(
        snapshot
          .signingKeys(member, SigningKeyUsage.SequencerAuthenticationOnly)
          .map { keys =>
            NonEmpty
              .from(keys.map(_.fingerprint))
              .toRight(
                NoKeysWithCorrectUsageRegistered(
                  member,
                  SigningKeyUsage.SequencerAuthenticationOnly,
                ): AuthenticationError
              )
          }
      )
      now = clock.now
      // It will only run if the store is empty.
      // If not, it simply retrieves the existing nonce.
      // Thus, the same unique nonce will be returned to any member
      // until it is consumed through a signature or expires.
      // This prevents the blocking of legitimate actors from
      // authenticating through constant nonce replacement/deletion.
      storedNonce = store.fetchOrGenerateNonce(
        member,
        now, {
          val rawNonce = Nonce.generate(cryptoApi.pureCrypto)
          StoredNonce(member, rawNonce, now, nonceExpirationInterval)
        },
      )
    } yield {
      (storedNonce.nonce, fingerprints)
    }

  private def waitForInitialized(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] =
    // avoid logging if we're already done
    if (isTopologyInitialized.isCompleted) isTopologyInitialized
    else {
      logger.debug(s"Waiting for topology to be initialized")

      isTopologyInitialized.map { _ =>
        logger.debug(s"Topology has been initialized")
      }
    }

  /** Verify and consume the member's challenge before issuing a token (step 4).
    *
    * @param verifierO
    *   The local sequencer's configured identity and external endpoint, supplied by the
    *   verifier-bound RPC service, not by the remote member. Required for sequencers from PV38.
    */
  def validateSignature(
      member: Member,
      signature: Signature,
      providedNonce: Nonce,
      verifierO: Option[MemberAuthentication.Verifier] = None,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, AuthenticationError, AuthenticationTokenWithExpiry] =
    for {
      // Also enforce binding here, independently of RPC routing, to reject legacy proofs at PV38.
      _ <- EitherT.cond[FutureUnlessShutdown](
        !MemberAuthentication
          .requiresVerifier(member, synchronizerId.protocolVersion) || verifierO.nonEmpty,
        (),
        InvalidSignature(member): AuthenticationError,
      )
      _ <- EitherT.right(waitForInitialized)
      _ <- isActive(member)

      // Match the provided nonce with the nonce in the store and fail the method if it is not found
      storedNonce <- EitherT
        .fromEither[FutureUnlessShutdown](
          store
            .fetchNonceIfMatches(member, providedNonce)
            .toRight(MissingNonce(member): AuthenticationError)
        )

      StoredNonce(_, nonce, generatedAt, expireAt) = storedNonce

      // Ensure the nonce is not expired
      _ <- {
        val now = clock.now
        EitherTUtil.condUnitET[FutureUnlessShutdown](
          expireAt > now,
          ExpiredNonce(member, expireAt, now, generatedAt),
        )
      }

      // Reconstruct the expected signing input locally. A relayed proof binds the other endpoint
      //  or identity and therefore fails signature verification against this verifier's binding.
      authentication <- EitherT.fromEither[FutureUnlessShutdown](MemberAuthentication(member))
      hash = authentication.hashSynchronizerNonce(
        nonce,
        synchronizerId,
        cryptoApi.pureCrypto,
        verifierO,
      )
      snapshot <- EitherT.liftF(cryptoApi.currentSnapshotApproximation)

      // Pre-generation verification
      _ <- snapshot
        .verifySignature(
          hash,
          member,
          signature,
          SigningKeyUsage.SequencerAuthenticationOnly,
        )
        .leftFlatMap {
          case err: SignatureCheckError.SignatureWithWrongKey =>
            logger.info(s"Member $member attempted auth with a wrong key. Details: $err")
            EitherT.leftT[FutureUnlessShutdown, Unit](InvalidSignature(member): AuthenticationError)
          case err =>
            logger.info(s"Member $member provided invalid signature. Details: $err")
            EitherT.leftT[FutureUnlessShutdown, Unit](InvalidSignature(member): AuthenticationError)
        }

      // Delete the token from the store if it is still there.
      // If this fails, it means another thread has consumed the nonce
      // already or that it expired in the time after it was fetched.
      // We defer the deletion to after the signature verification to ensure that
      // deletion cannot be triggered by illegitimate actors.
      // This blocks DoS situations where an attacker floods the endpoint with junk
      // signatures only to knock out the nonce
      // and prevent the legitimate actor from authenticating.
      _ <- EitherT.cond[FutureUnlessShutdown](
        store.removeNonceIfMatches(member, nonce),
        (),
        MissingNonce(member): AuthenticationError,
      )
      token = AuthenticationToken.generate(cryptoApi.pureCrypto)
      maybeRandomTokenExpirationTime =
        if (useExponentialRandomTokenExpiration) {
          val randomSeconds = MemberAuthenticationService.truncatedExponentialRandomDelay(
            scale = maxTokenExpirationInterval.toSeconds.toDouble * 0.75,
            min = maxTokenExpirationInterval.toSeconds / 2.0,
            max = maxTokenExpirationInterval.toSeconds.toDouble,
          )
          Duration.ofSeconds(randomSeconds.toLong)
        } else {
          maxTokenExpirationInterval
        }
      tokenExpiry = clock.now.add(maybeRandomTokenExpirationTime)
      storedToken = StoredAuthenticationToken(
        member,
        tokenExpiry,
        token,
        signature.authorizingLongTermKey,
      )

      // Save the token to the database
      _ = store.saveToken(storedToken)

      // Check the active status of the member again. This is required to detect member deactivations that take place
      // during the running of the validateSignature method, after the initial check. The observed method would miss out
      // on the corresponding deactivations (through the removal of STC/PSP transactions) because the token would not exist
      // in the store yet.
      _ <- isActive(member).leftMap { err =>
        logger.info(
          s"Mid-flight member deactivation detected for $member during the running of validateSignature. Rolling back the newly issued token."
        )
        // Rollback the newly issued token. The remaining tokens in the store, if any, should have been deactived by the logic in observed.
        store.invalidateTokensByFingerprint(signature.authorizingLongTermKey)
        err
      }

      // Check the active keys of the member again (this was done once during verifySignature).
      // This is required to detect key revocations that take place
      // during the running of the validateSignature method, after the initial verifySignature. The observed method would miss out
      // on the corresponding deactivations (through the removal/replacement of OTK transactions) because the token would not exist
      // in the store yet.
      activeKeys <- EitherT.liftF(
        cryptoApi.headSnapshot.ipsSnapshot
          .signingKeys(member, SigningKeyUsage.SequencerAuthenticationOnly)
      )

      _ <- EitherT
        .cond[FutureUnlessShutdown](
          activeKeys.exists(_.fingerprint == signature.authorizingLongTermKey),
          (),
          InvalidSignature(member): AuthenticationError,
        )
        .leftMap { err =>
          logger.info(
            s"Mid-flight key revocation detected for $member during the running of validateSignature. Rolling back the newly issued token."
          )
          store.invalidateTokensByFingerprint(signature.authorizingLongTermKey)
          err
        }

    } yield {
      logger.info(
        s"$member authenticated, issuing new token with expiry $tokenExpiry"
      )
      AuthenticationTokenWithExpiry(token, tokenExpiry)
    }

  /** Generates a token for test purposes for the given member. This token does NOT need to be
    * signed by the member. This should ONLY be used for testing and troubleshooting purposes.
    */
  def generateAuthenticationToken(member: Member, expiresIn: Option[NonNegativeFiniteDuration])(
      implicit traceContext: TraceContext
  ): StoredAuthenticationToken = {
    val tokenDuration = expiresIn
      .map(_.duration)
      .filter(_.toMillis <= maxTokenExpirationInterval.toMillis)
      .getOrElse(maxTokenExpirationInterval)
    val tokenExpiry = clock.now.add(tokenDuration)
    logger.info(s"Generating authentication token for member $member expiring at $tokenExpiry")
    val token = AuthenticationToken.generate(cryptoApi.pureCrypto)
    val testFingerprint = member.fingerprint
    val storedToken = StoredAuthenticationToken(member, tokenExpiry, token, testFingerprint)
    store.saveToken(storedToken)
    storedToken
  }

  /** synchronizer checks if the token given by the member is the one previously assigned to it for
    * authentication. The member also provides the synchronizer id for which they think they are
    * connecting to. If this id does not match this synchronizer's id, it means the member was
    * previously connected to a different synchronizer on the same address and now should be
    * informed that this address now hosts a different synchronizer.
    */
  def validateToken(
      intendedSynchronizerId: PhysicalSynchronizerId,
      member: Member,
      token: AuthenticationToken,
  ): Either[AuthenticationError, StoredAuthenticationToken] =
    for {
      _ <- correctSynchronizer(member, intendedSynchronizerId)
      validTokenO = store.tokenForMemberAt(member, token, clock.now)
      validToken <- validTokenO.toRight(MissingToken(member)).leftWiden[AuthenticationError]
    } yield validToken

  def invalidateMemberWithToken(
      token: AuthenticationToken
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Either[LogoutTokenDoesNotExist.type, Unit]] =
    for {
      _ <- waitForInitialized
      memberO = store.fetchMemberOfTokenForInvalidation(token)
      res <- memberO match {
        case None => FutureUnlessShutdown.pure(Left(LogoutTokenDoesNotExist))
        case Some(member) =>
          // Force invalidation, whether the member is actually active or not
          invalidateAndExpire(isActiveCheck = (_: Member) => FutureUnlessShutdown.pure(false))(
            member
          ).map(Right(_))
      }
    } yield res

  private val cleanupFallbackDuration = Duration.ofMinutes(1)

  private val cleanupInterval: Duration = {
    val interval =
      if (nonceExpirationInterval.compareTo(Duration.ZERO) > 0) nonceExpirationInterval
      else if (maxTokenExpirationInterval.compareTo(Duration.ZERO) > 0) maxTokenExpirationInterval
      else cleanupFallbackDuration
    logger.info(s"Periodic expiration cleanup interval set to $interval")(traceContext)
    interval
  }

  // Kick off the background cleanup loop as soon as the service is instantiated
  startPeriodicCleanup()(traceContext)

  private def startPeriodicCleanup()(implicit traceContext: TraceContext): Unit = {
    def run(): Unit = synchronizeWithClosingSync(functionFullName) {
      val now = clock.now
      try {
        logger.debug(s"Expiring nonces and tokens up to $now")
        store.expireNoncesAndTokens(now)
        // Success path: schedule the next cycle
        startPeriodicCleanup()(traceContext)
      } catch {
        case scala.util.control.NonFatal(e) =>
          val msg = s"Background expiration sweep failed at $now. Error: $e"
          // Failure path: crash the node (the store is in-memory, a failure to expire is a fatal error)
          FatalError.exitOnFatalError(msg, logger)
      }
    }.onShutdown(())

    clock
      .scheduleAfterCancelledOnShutdown(
        _ => run(),
        s"${getClass.getName}: scheduling periodic expiration cleanup",
        cleanupInterval,
      )
      .discard
  }

  private def isActive(
      member: Member
  )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, AuthenticationError, Unit] =
    if (authConfig.denyLogin.contains(member.uid))
      EitherT.leftT[FutureUnlessShutdown, Unit](MemberAccessDisabled(member): AuthenticationError)
    else
      member match {
        case participant: ParticipantId =>
          EitherT(isParticipantActive(participant).map {
            Either.cond(_, (), MemberAccessDisabled(participant))
          })
        case mediator: MediatorId =>
          EitherT(isMediatorActive(mediator).map {
            Either.cond(_, (), MemberAccessDisabled(mediator))
          })
        case sequencer: SequencerId =>
          // TODO(#24306) allow sequencer-sequencer authentication only for BFT sequencers on P2P endpoints
          EitherT(isSequencerActive(sequencer).map {
            Either.cond(_, (), MemberAccessDisabled(sequencer))
          })
      }

  // public wrapper method around isActive for use by the GrpcSequencerService
  // to check active state immediately next to creation of subscriptions
  def isMemberCurrentlyActive(member: Member)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Boolean] =
    isActive(member).isRight

  private def correctSynchronizer(
      member: Member,
      intendedSynchronizerId: PhysicalSynchronizerId,
  ): Either[AuthenticationError, Unit] =
    Either.cond(
      intendedSynchronizerId == synchronizerId,
      (),
      NonMatchingSynchronizerId(member, intendedSynchronizerId),
    )

  protected def isMemberActive(check: TopologySnapshot => FutureUnlessShutdown[Boolean])(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Boolean] =
    // we are a bit more conservative here. a member needs to be active NOW and the head state (i.e. effective in the future)
    MonadUtil
      .parTraverseWithLimit(batchingConfig.parallelism)(
        Seq(
          FutureUnlessShutdown.pure(cryptoApi.headSnapshot),
          cryptoApi.currentSnapshotApproximation,
        )
          .map(_.map(_.ipsSnapshot))
      )(_.flatMap(check(_)))
      .map(_.forall(identity))

  protected def isParticipantActive(participant: ParticipantId)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Boolean] = isMemberActive { snapshot =>
    if (authConfig.allowLogin.contains(participant.uid))
      snapshot.isParticipantActive(participant)
    else snapshot.isParticipantActiveAndCanLoginAt(participant, snapshot.timestamp)
  }

  protected def isMediatorActive(mediator: MediatorId)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Boolean] = isMemberActive(_.isMediatorActive(mediator))

  protected def isSequencerActive(sequencer: SequencerId)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Boolean] = isMemberActive(_.isSequencerActive(sequencer))

  protected def invalidateAndExpire[T <: Member](
      isActiveCheck: T => FutureUnlessShutdown[Boolean]
  )(memberId: T)(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] =
    isActiveCheck(memberId).map { isActive =>
      if (!isActive) {
        logger.info(s"Expiring all auth-tokens of $memberId")
        // first, remove all auth tokens
        store.invalidateMember(memberId)
        // second, ensure the sequencer client gets disconnected
        invalidateMemberCallback(Traced(memberId))
      }
    }

}

object MemberAuthenticationService {

  /** Generates a random delay between min and max, following an exponential distribution with the
    * given scale. The delay is truncated to the range [min, max]. The interval should be
    * sufficiently large around the scale, to avoid long sampling times or even running
    * indefinitely.
    */
  private[authentication] def truncatedExponentialRandomDelay(
      scale: Double,
      min: Double,
      max: Double,
  ): Double =
    Iterator
      .continually {
        -math.log(scala.util.Random.nextDouble()) * scale
      }
      .filter(d => d >= min && d <= max)
      .next()
}

class MemberAuthenticationServiceImpl(
    synchronizerId: PhysicalSynchronizerId,
    cryptoApi: SynchronizerCryptoClient,
    store: MemberAuthenticationStore,
    clock: Clock,
    nonceExpirationInterval: Duration,
    maxTokenExpirationInterval: Duration,
    useExponentialRandomTokenExpiration: Boolean,
    invalidateMemberCallback: Traced[Member] => Unit,
    isTopologyInitialized: FutureUnlessShutdown[Unit],
    timeouts: ProcessingTimeout,
    batchingConfig: BatchingConfig,
    loggerFactory: NamedLoggerFactory,
    authConfig: SequencerPublicApiAuthConfig = SequencerPublicApiAuthConfig(),
)(implicit ec: ExecutionContext, traceContext: TraceContext)
    extends MemberAuthenticationService(
      synchronizerId,
      cryptoApi,
      store,
      clock,
      nonceExpirationInterval = nonceExpirationInterval,
      maxTokenExpirationInterval = maxTokenExpirationInterval,
      useExponentialRandomTokenExpiration = useExponentialRandomTokenExpiration,
      invalidateMemberCallback,
      isTopologyInitialized,
      timeouts,
      batchingConfig,
      loggerFactory,
      authConfig,
    )
    with TopologyTransactionProcessingSubscriber {

  // ensure the authentication service receives topology transactions last
  override val executionOrder: Int = Int.MaxValue

  private def safelyRevokeLeavers[T <: Member](
      leavers: Set[T],
      isActiveCheck: T => FutureUnlessShutdown[Boolean],
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] =
    if (leavers.isEmpty) FutureUnlessShutdown.unit
    else {
      val memberType = leavers.headOption
        .map(_.getClass.getSimpleName.stripSuffix("$").stripSuffix("Id"))
        .getOrElse("Member")
      logger.info(s"Calling invalidateAndExpire for all $memberType members in $leavers")
      MonadUtil.parTraverseWithLimit_(batchingConfig.parallelism)(leavers.toList) { leaver =>
        // use .recover to ensure that a failure in revoking one member
        // does not abort the parallel processing of other leavers.
        invalidateAndExpire(isActiveCheck)(leaver).recover { case ex =>
          logger.error(s"Failed to revoke tokens for $memberType $leaver", ex)
          UnlessShutdown.unit
        }
      }
    }

  /** synchronizer topology client subscriber used to remove member tokens if they get disabled */
  override def observed(
      sequencerTimestamp: SequencedTime,
      effectiveTimestamp: EffectiveTime,
      sc: SequencerCounter,
      transactions: Seq[GenericSignedTopologyTransaction],
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] =
    synchronizeWithClosing(functionFullName) {
      FutureUnlessShutdown.sequence(transactions.map(_.transaction).map {

        // case 1: a SynchronizerTrustCertificate topology mapping (for a participant) was removed or replaced
        case TopologyTransaction(
              operation,
              _serial,
              cert: SynchronizerTrustCertificate,
            ) =>
          val participant = cert.participantId
          //  if the certificate is removed, check the snapshot to confirm not active, revoke tokens. otherwise do nothing
          operation match {
            case TopologyChangeOp.Remove =>
              logger.info(
                s"Received topology transaction for removal of SynchronizerTrustCertificate for Participant $participant. Calling invalidateAndExpire"
              )
              invalidateAndExpire(isParticipantActive)(participant)
            case TopologyChangeOp.Replace =>
              FutureUnlessShutdown.unit
          }

        // case 2: a ParticipantSynchronizerPermission topology mapping was replaced (loginAfter may be in the future)
        case TopologyTransaction(
              TopologyChangeOp.Replace,
              _serial,
              cert: ParticipantSynchronizerPermission,
            ) =>
          val participant = cert.participantId
          // if the loginAfter is in the future, check the snapshot to confirm not active, revoke tokens. otherwise do nothing
          if (cert.loginAfter.exists(_ > effectiveTimestamp.value)) {
            logger.info(
              s"Received topology transaction shifting loginAfter for Participant $participant to the future. Calling invalidateAndExpire"
            )
            invalidateAndExpire(isParticipantActive)(participant)
          } else {
            FutureUnlessShutdown.unit
          }

        // case 3: a ParticipantSynchronizerPermission topology mapping was removed (participant removed) up to PV 37
        case TopologyTransaction(
              TopologyChangeOp.Remove,
              _serial,
              cert: ParticipantSynchronizerPermission,
            ) =>
          if (synchronizerId.protocolVersion <= ProtocolVersion.v37) {
            val participant = cert.participantId
            logger.info(
              s"Received topology transaction for revoking $participant's access. Calling invalidateAndExpire."
            )
            invalidateAndExpire(isParticipantActive)(participant)
          } else FutureUnlessShutdown.unit

        // case 4: a SequencerSynchronizerState removal topology transaction is received (a sequencer group removed)
        case TopologyTransaction(
              TopologyChangeOp.Remove,
              _serial,
              newState: SequencerSynchronizerState, // state being removed
            ) =>
          val allRemovedSequencers = newState.allSequencers.toSet
          logger.info(
            s"Received topology transaction for removing sequencer group on ${newState.synchronizerId}."
          )
          safelyRevokeLeavers(allRemovedSequencers, isSequencerActive)

        // case 5: a MediatorSynchronizerState removal topology transaction is received (a mediator group removed)
        case TopologyTransaction(
              TopologyChangeOp.Remove,
              _serial,
              newState: MediatorSynchronizerState, // state being removed
            ) =>
          val allRemovedMediators = newState.allMediatorsInGroup.toSet
          logger.info(
            s"Received topology transaction for removing mediator group ${newState.group}."
          )
          safelyRevokeLeavers(allRemovedMediators, isMediatorActive)

        // case 6: a replace SequencerSynchronizerState topology mapping was replaced (subset of sequencers removed)
        // we obtain the topology state at the previous timestamp and compare
        case TopologyTransaction(
              TopologyChangeOp.Replace,
              _serial,
              newState: SequencerSynchronizerState,
            ) =>
          val newSequencerSet = newState.allSequencers.toSet

          // we want to capture the timestamp at the previous state, but we do not use .immediatePredecessor here
          // because the state changes at time T are captured only at T+1
          val measuredTimestampPreviousState = effectiveTimestamp.value

          for {
            snapshot <- cryptoApi.ipsSnapshot(
              measuredTimestampPreviousState
            ) // get the snapshot at the previous timestamp
            group <- snapshot.sequencerGroup() // get the modified group
            oldSequencerSet = group
              .map(g => (g.active.forgetNE ++ g.passive).toSet)
              .getOrElse(Set.empty[SequencerId]) // get the set of all sequencers in the group
            leavers = oldSequencerSet.diff(newSequencerSet)
            _ = logger.info(
              s"Received topology transaction for removing some sequencers on ${newState.synchronizerId}."
            )
            _ <- safelyRevokeLeavers(leavers, isSequencerActive)
          } yield ()

        // case 7: a replace MediatorSynchronizerState topology transaction is received (mediator group replaced, subset of mediators removed)
        case TopologyTransaction(
              TopologyChangeOp.Replace,
              _serial,
              newState: MediatorSynchronizerState, // state being replaced
            ) =>
          val modifiedMediatorIndex = newState.group // group index
          val newMediatorSet: Set[MediatorId] = newState.allMediatorsInGroup.toSet

          // we want to capture the timestamp at the previous state, but we do not use .immediatePredecessor here
          // because the state changes at time T are captured only at T+1
          val measuredTimestampPreviousState = effectiveTimestamp.value
          for {
            snapshot <- cryptoApi
              .ipsSnapshot(measuredTimestampPreviousState)
            groups <- snapshot.mediatorGroups() // get all the groups in the previous state
            changedGroupInOld = groups.find(
              _.index == modifiedMediatorIndex
            ) // filter for the modified group index
            oldMediatorSet = changedGroupInOld
              .map(group => (group.active.forgetNE ++ group.passive).toSet)
              .getOrElse(Set.empty[MediatorId])
            leavers = oldMediatorSet.diff(newMediatorSet)
            _ = logger.info(
              s"Received topology transaction for removing some mediators from group $modifiedMediatorIndex."
            )
            _ <- safelyRevokeLeavers(leavers, isMediatorActive)
          } yield ()

        // case 8: a OwnerToKeyMapping is removed: targeted key token revocation for OTK mappings
        case TopologyTransaction(
              TopologyChangeOp.Remove, // operation
              _, // serial
              otk: OwnerToKeyMapping, // mapping
            ) =>
          logger.info(
            s"Received topology transaction for removing OwnerToKeyMapping $otk."
          )
          otk.keys.foreach { key =>
            logger.info(
              s"Revoking token for ${otk.member} due to removed signing key: $key.fingerprint"
            )
            store.invalidateTokensByFingerprint(key.fingerprint)
          }
          FutureUnlessShutdown.unit

        // case 9: a OwnerToKeyMapping is replaced: revoke only tokens with that fingerprint
        case TopologyTransaction(
              TopologyChangeOp.Replace, // operation,
              _, // serial
              otk: OwnerToKeyMapping,
            ) =>
          // we want to capture the timestamp at the previous state, but we do not use .immediatePredecessor here
          // because the state changes at time T are captured only at T+1
          val measuredTimestampPreviousState = effectiveTimestamp.value
          val newFingerprints = otk.keys.map(_.fingerprint).toSet
          for {
            snapshot <- cryptoApi.ipsSnapshot(measuredTimestampPreviousState)
            oldKeys <- snapshot.signingKeys(
              otk.member,
              com.digitalasset.canton.crypto.SigningKeyUsage.SequencerAuthenticationOnly,
            )
            oldFingerprints = oldKeys.map(_.fingerprint).toSet
            evictedFingerprints = oldFingerprints.diff(newFingerprints)
            _ = logger.info(
              s"Received topology transaction for replacing OwnerToKeyMapping $otk."
            )
          } yield {
            // perform evictions
            evictedFingerprints.foreach { fingerprint =>
              logger.info(
                s"Revoking token for ${otk.member} due to replaced signing key: $fingerprint"
              )
              store.invalidateTokensByFingerprint(fingerprint)
            }
          }

        // All other transactions: do nothing
        case TopologyTransaction(
              TopologyChangeOp.Replace | TopologyChangeOp.Remove, // operation
              _, // serial
              (
                _: NamespaceDelegation | // mapping
                _: DecentralizedNamespaceDefinition | _: PartyToKeyMapping | _: PartyToParticipant |
                _: VettedPackages | _: PartyHostingLimits | _: SynchronizerParametersState |
                _: SequencingParametersState |
                _: LsuAnnouncement | _: LsuSequencerConnectionSuccessor
              ),
            ) =>
          FutureUnlessShutdown.unit
      })
    }.map(_ => ())
}

trait MemberAuthenticationServiceFactory {
  def createAndSubscribe(
      syncCrypto: SynchronizerCryptoClient,
      store: MemberAuthenticationStore,
      invalidateMemberCallback: Traced[Member] => Unit,
      isTopologyInitialized: FutureUnlessShutdown[Unit],
  )(implicit ec: ExecutionContext, traceContext: TraceContext): MemberAuthenticationService
}

object MemberAuthenticationServiceFactory {

  def apply(
      synchronizerId: PhysicalSynchronizerId,
      clock: Clock,
      nonceExpirationInterval: Duration,
      maxTokenExpirationInterval: Duration,
      useExponentialRandomTokenExpiration: Boolean,
      timeouts: ProcessingTimeout,
      batchingConfig: BatchingConfig,
      loggerFactory: NamedLoggerFactory,
      topologyTransactionProcessor: TopologyTransactionProcessor,
      authConfig: SequencerPublicApiAuthConfig = SequencerPublicApiAuthConfig(),
  ): MemberAuthenticationServiceFactory =
    new MemberAuthenticationServiceFactory {
      override def createAndSubscribe(
          syncCrypto: SynchronizerCryptoClient,
          store: MemberAuthenticationStore,
          invalidateMemberCallback: Traced[Member] => Unit,
          isTopologyInitialized: FutureUnlessShutdown[Unit],
      )(implicit ec: ExecutionContext, traceContext: TraceContext): MemberAuthenticationService = {
        val service = new MemberAuthenticationServiceImpl(
          synchronizerId,
          syncCrypto,
          store,
          clock,
          nonceExpirationInterval = nonceExpirationInterval,
          maxTokenExpirationInterval = maxTokenExpirationInterval,
          useExponentialRandomTokenExpiration = useExponentialRandomTokenExpiration,
          invalidateMemberCallback,
          isTopologyInitialized,
          timeouts,
          batchingConfig,
          loggerFactory,
          authConfig,
        )
        topologyTransactionProcessor.subscribe(service)
        service
      }
    }

}
