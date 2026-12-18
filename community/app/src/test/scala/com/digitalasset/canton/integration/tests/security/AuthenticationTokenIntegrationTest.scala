// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.security

import cats.data.EitherT
import com.daml.test.evidence.scalatest.ScalaTestSupport.Implicits.*
import com.daml.test.evidence.tag.Security.SecurityTest.Property.Authenticity
import com.daml.test.evidence.tag.Security.{Attack, SecurityTest, SecurityTestSuite}
import com.digitalasset.canton.admin.api.client.data.*
import com.digitalasset.canton.admin.api.client.data.OnboardingRestriction.*
import com.digitalasset.canton.config
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveInt}
import com.digitalasset.canton.console.LocalSequencerReference
import com.digitalasset.canton.crypto.provider.symbolic.SymbolicPureCrypto
import com.digitalasset.canton.crypto.{SigningKeyUsage, SynchronizerCrypto}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.integration.bootstrap.NetworkBootstrapper
import com.digitalasset.canton.integration.plugins.{UseBftSequencer, UsePostgres}
import com.digitalasset.canton.integration.{
  CommunityIntegrationTest,
  ConfigTransforms,
  EnvironmentDefinition,
  SequencerTestHelper,
  SharedEnvironment,
}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.logging.LogEntry
import com.digitalasset.canton.networking.Endpoint
import com.digitalasset.canton.networking.grpc.ClientChannelBuilder
import com.digitalasset.canton.sequencer.api.v30.SequencerAuthentication.ChallengeRequest
import com.digitalasset.canton.sequencer.api.v30.SequencerAuthenticationServiceGrpc.SequencerAuthenticationServiceStub
import com.digitalasset.canton.sequencer.api.v30.SequencerServiceGrpc.SequencerServiceStub
import com.digitalasset.canton.sequencing.authentication.{AuthenticationToken, MemberAuthentication}
import com.digitalasset.canton.sequencing.protocol.SequencerErrors.SubmissionRequestRefused
import com.digitalasset.canton.synchronizer.sequencer.SequencerConfig
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.BftBlockOrdererConfig.P2PEndpointConfig
import com.digitalasset.canton.topology.transaction.{ParticipantPermission, TopologyChangeOp}
import com.digitalasset.canton.topology.{
  MediatorId,
  Member,
  ParticipantId,
  PhysicalSynchronizerId,
  SequencerId,
}
import com.digitalasset.canton.version.{ProtocolVersion, ReleaseVersion}
import io.grpc.*
import io.grpc.Status.Code
import monocle.macros.syntax.lens.*
import org.scalatest.Assertion

import java.time.Duration as JDuration
import scala.concurrent.{ExecutionContext, Future}

@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
final class AuthenticationTokenIntegrationTestPostgres
    extends CommunityIntegrationTest
    with SharedEnvironment
    with SecurityTestSuite {

  registerPlugin(new UsePostgres(loggerFactory))
  registerPlugin(new UseBftSequencer(loggerFactory))

  lazy val securityAsset: SecurityTest =
    SecurityTest(property = Authenticity, asset = "synchronizer public api client")

  private var daChannel: ManagedChannel = _
  private var p2pChannel: ManagedChannel = _
  private var publicEndpoint: Endpoint = _
  private var p2pEndpoint: Endpoint = _
  private var sequencerServiceStub: SequencerServiceStub = _
  private val confirmationRequestsMaxRate = NonNegativeInt.tryCreate(10000)

  override lazy val environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition.P3S2M2_Manual
      .addConfigTransforms(
        ConfigTransforms.useStaticTime,
        _.focus(_.parameters.devVersionSupport).replace(true),
        // retries are needed so that pings succeed after rolling the token
        ConfigTransforms.setPingRetries(true),
        ConfigTransforms.updateAllSequencerConfigs_(
          _.focus(_.publicApi.maxTokenExpirationInterval)
            .replace(config.NonNegativeFiniteDuration.ofHours(1))
        ),
      )
      .withSetup { implicit env =>
        import env.*
        participant1.start()
        participant2.start()
        participant3.start()
        val participantUid = participant2.id.uid
        val newConfig = ConfigTransforms.updateSequencerConfig("sequencer2")(
          _.focus(_.publicApi.auth.allowLogin)
            .replace(Set(participantUid))
            .focus(_.publicApi.auth.denyLogin)
            .replace(Set(participantUid))
        )(
          ConfigTransforms.updateSequencerConfig("sequencer1")(
            _.focus(_.publicApi.auth.allowLogin).replace(Set(participantUid))
          )(environment.config)
        )
        environment.pokeOrUpdateConfig(Some(Right(newConfig)))
      }
      .withNetworkBootstrap { implicit env =>
        new NetworkBootstrapper(EnvironmentDefinition.S2M2)
      }
      .withSetup { implicit env =>
        import env.*

        synchronizerOwners1.foreach {
          _.topology.synchronizer_parameters.propose_update(
            synchronizerId = daId,
            _.update(confirmationRequestsMaxRate = confirmationRequestsMaxRate),
          )
        }
        daChannel = SequencerTestHelper.createChannel(
          sequencer1,
          loggerFactory,
          executionContext,
        )
        sequencerServiceStub = new SequencerServiceStub(daChannel)
        publicEndpoint =
          Endpoint(sequencer1.config.publicApi.address, sequencer1.config.publicApi.port)
        if (MemberAuthentication.requiresVerifier(sequencer1.id, testedProtocolVersion)) {
          val serverConfig = sequencer1.config.sequencer match {
            case SequencerConfig.BftSequencer(_, bftConfig) =>
              bftConfig.initialNetwork.value.serverEndpoint
            case other =>
              fail(
                s"Verifier-bound authentication requires a CantonBFT P2P listener, " +
                  s"but got $other sequencer config"
              )
          }
          p2pEndpoint = Endpoint(serverConfig.externalAddress, serverConfig.externalPort)
          p2pChannel = ClientChannelBuilder
            .createChannelBuilderToTrustedServer(
              P2PEndpointConfig(
                serverConfig.externalAddress,
                serverConfig.externalPort,
                serverConfig.externalTlsConfig,
              )
            )(executionContext)
            .build()
        }
      }

  override def afterAll(): Unit = {
    SequencerTestHelper.closeChannel(daChannel, logger, getClass.getSimpleName)
    SequencerTestHelper.closeChannel(p2pChannel, logger, s"${getClass.getSimpleName}-p2p")
    super.afterAll()
  }

  "sequencers" should {
    "reject public-listener authentication as a sequencer at PV38 or later" onlyRunWhen (testedProtocolVersion.v > 37) in {
      implicit env =>
        import env.*
        val result = SequencerTestHelper
          .requestToken(
            daChannel,
            publicEndpoint,
            daId,
            sequencer2.id,
            SynchronizerCrypto(sequencer2.crypto, staticSynchronizerParameters1),
            testedProtocolVersion,
            loggerFactory,
          )
          .value
          .futureValueUS
        // Only sequencer identities require v31, which is not bound on the public listener.
        // Participants and mediators continue authenticating there through v30 at every PV.
        result.left.value.getCode shouldBe Code.UNIMPLEMENTED

        val legacyError = new SequencerAuthenticationServiceStub(daChannel)
          .challenge(
            ChallengeRequest(
              sequencer2.id.toProtoPrimitive,
              Seq(testedProtocolVersion.v),
              ReleaseVersion.current.toProtoPrimitive,
            )
          )
          .failed
          .futureValue
        Status.fromThrowable(legacyError).getCode shouldBe Code.FAILED_PRECONDITION
    }

    "be able to authenticate and talk to each other" in { implicit env =>
      import env.*

      val synchronizerId = daId
      val sender = sequencer2
      val receiver = sequencer1

      val senderCrypto = SynchronizerCrypto(sender.crypto, staticSynchronizerParameters1)

      //  Wait until receiver sees sender's keys
      val tokenForSender = eventually() {
        receiver.topology.owner_to_key_mappings
          .list(
            filterKeyOwnerUid = sender.id.uid.toProtoPrimitive
          ) should not be empty

        requestToken(synchronizerId, sender.id, senderCrypto).futureValueUS.value
      }

      assertRefused(sendSubmissionUsingToken(synchronizerId, sender.id, tokenForSender))
    }
  }

  "A member" when {
    "the authentication token is correct" can {
      "use the synchronizer" taggedAs securityAsset.setHappyCase(
        "use a correct authentication token"
      ) in { implicit env =>
        import env.*

        Seq(participant1, participant2, participant3).foreach {
          _.synchronizers.connect_local(sequencer1, alias = daName)
        }

        assertPingSucceeds(participant1, participant1)
        assertPingSucceeds(participant2, participant1)

      // TODO(i2794) change this test back to run a concurrent bong while moving the sim-clock
      // 1. start the bongs,
      // 2. run one ping (to ensure that the bongs have started)
      // 3. move the sim-clock
      // 4. wait for the bongs to conclude
      }
    }

    "a participant is locally denied" should {
      "deny authentication even when topology and the local allowlist permit it" in {
        implicit env =>
          import env.*
          if (!participant2.synchronizers.is_connected(daId))
            participant2.synchronizers.connect_local(sequencer1, alias = daName)
          val channel =
            SequencerTestHelper.createChannel(sequencer2, loggerFactory, executionContext)
          val endpoint =
            Endpoint(sequencer2.config.publicApi.address, sequencer2.config.publicApi.port)
          try {
            val crypto = SynchronizerCrypto(participant2.crypto, staticSynchronizerParameters1)
            requestToken(daId, participant2, crypto).futureValueUS.value
            eventually() {
              val topology =
                sequencer2.underlying.value.sequencer.syncCrypto.ips.currentSnapshotApproximation.futureValueUS
              topology
                .isParticipantActiveAndCanLoginAt(participant2.id, topology.timestamp)
                .futureValueUS shouldBe true
              topology
                .signingKeys(participant2.id, SigningKeyUsage.SequencerAuthenticationOnly)
                .futureValueUS should not be empty
            }
            val denied = SequencerTestHelper
              .requestToken(
                channel,
                endpoint,
                daId,
                participant2.id,
                crypto,
                testedProtocolVersion,
                loggerFactory,
              )
              .value
              .futureValueUS
            inside(denied) { case Left(status) =>
              status.getCode shouldBe Code.PERMISSION_DENIED
              status.getDescription should include("access is disabled")
            }
          } finally SequencerTestHelper.closeChannel(channel, logger, getClass.getSimpleName)
      }
    }

    "a test token has been generated" can {
      "use the synchronizer" taggedAs securityAsset.setHappyCase(
        "use a correct test authentication token"
      ) in { implicit env =>
        import env.*

        val token = sequencer1.authentication.generate_authentication_token(participant1)
        // Refused effectively means the token was accepted (the submission request itself was refused because it's a dummy one)
        assertRefused(
          sendSubmissionUsingToken(
            daId,
            participant1,
            AuthenticationToken.tryFromProtoPrimitive(token.token),
          )
        )
      }

      "be rejected after logout" taggedAs securityAsset.setAttack(
        Attack(
          actor = "Network participant that can reach the public api",
          threat = "Try to use an invalidated generated token",
          mitigation = "Reject the request as unauthenticated",
        )
      ) in { implicit env =>
        import env.*

        val token = sequencer1.authentication.generate_authentication_token(participant1)
        sequencer1.authentication.logout(token.token)

        assertUnauthenticated(
          sendSubmissionUsingToken(
            daId,
            participant1,
            AuthenticationToken.tryFromProtoPrimitive(token.token),
          )
        )

        // Force the participant to reconnect to the sequencer and renew its token
        // to prevent subsequent tests to log warnings due to the invalidated token
        participant1.synchronizers.disconnect_all()
        participant1.synchronizers.reconnect_all()
      }
    }

    "the authentication token has expired" should {
      "renew the token" taggedAs securityAsset.setHappyCase(
        "renew an expired authentication token"
      ) in { implicit env =>
        import env.*

        val simClock = environment.simClock.value

        // advancing the clock will cause the sequencer subscription authentication token to expire
        simClock.advance(JDuration.ofHours(2))

        // make sure the sequencer is synchronized with the sim clock
        sequencer1.underlying.value.sequencer.timeTracker
          .awaitTick(simClock.now)
          .foreach(_.futureValue)

        assertPingSucceeds(
          participant1,
          participant1,
        ) // Sequence something so participant will learn about sequencer time update

        // fetch the synchronizer time; this replicates a CN test that identified an issue
        // (see https://github.com/DACH-NY/canton-network-internal/issues/2671 for details)
        eventually() {
          val synchronizerTime = participant1.testing.fetch_synchronizer_time(daId)
          synchronizerTime shouldBe >(CantonTimestamp.ofEpochSecond(2 * 3600))
        }

        // try pinging again
        loggerFactory.assertLoggedWarningsAndErrorsSeq(
          // will automatically retry until it works or times out
          assertPingSucceeds(participant1, participant2),
          LogEntry.assertLogSeq( // what we expect to see in the logs while the Ping is retrying
            mustContainWithClue = Seq.empty,
            mayContain = Seq(
              // Since we advanced the sim clock, the connection did not have a chance to renew the authentication token before it expired.
              // Depending on the concurrency, if a resubscription is attempted before a new token has been obtained, it will fail and restart
              // the connection to obtain a new token, which will result in a temporary "no connection available" for submissions.
              _.warningMessage should include(
                "No connection available"
              )
            ),
          ),
        )
      }
    }

    "the authentication token is incorrect" should {
      // checks that a member can obtain a token, can send requests with it and gets back the right error types in the responses
      // checks that invalid tokens do not work
      // also checks that the token no longer works after logout
      def checkAuthentication(memberId: Member, crypto: SynchronizerCrypto, logout: () => Unit)(
          implicit env: FixtureParam
      ): Assertion = {
        import env.*

        val token = requestToken(daId, memberId, crypto).futureValueUS.value

        // First, do a positive test with the correct token (but invalid payload)
        assertRefused(
          sendSubmissionUsingToken(daId, memberId, token)
        )

        // Test missing call credentials
        assertUnauthenticated(
          SequencerTestHelper.sendSubmissionRequest(sequencerServiceStub, memberId)
        )

        // Test incorrect token
        val incorrectToken = AuthenticationToken.generate(new SymbolicPureCrypto)
        assertUnauthenticated(sendSubmissionUsingToken(daId, memberId, incorrectToken))

        // Test reusing token after logout
        loggerFactory.assertLoggedWarningsAndErrorsSeq(
          // When a member logs out, the sequencer revokes the member's tokens and closes its
          // subscription before it replies. The member then rebuilds its sequencer connection,
          // which also closes the channel the logout reply should arrive on. If that happens first,
          // the logout fails with ABORTED_DUE_TO_SHUTDOWN even though it worked, so we retry it.
          eventually(retryOnTestFailuresOnly = false)(logout()),
          LogEntry.assertLogSeq(
            mustContainWithClue = Seq.empty,
            mayContain = Seq {
              // Logouts aborted by the connection restart, see the retry above
              entry =>
                entry.errorMessage should include("ABORTED_DUE_TO_SHUTDOWN")
                entry.errorMessage should include("Request: Logout(")
            },
          ),
        )
        assertUnauthenticated(sendSubmissionUsingToken(daId, memberId, token))
      }

      "reject the request (participant case)" taggedAs securityAsset
        .setAttack(
          Attack(
            actor = "Network participant that can reach the public api",
            threat = "Impersonate a participant",
            mitigation = "Reject requests without a known authentication token",
          )
        ) in { implicit env =>
        import env.*

        checkAuthentication(
          participant1.id,
          SynchronizerCrypto(participant1.crypto, staticSynchronizerParameters1),
          logout = () => participant1.synchronizers.logout(daName),
        )
      }

      "reject the request (mediator case)" taggedAs securityAsset
        .setAttack(
          Attack(
            actor = "Network participant that can reach the public api",
            threat = "Impersonate a mediator",
            mitigation = "Reject requests without a known authentication token",
          )
        ) in { implicit env =>
        import env.*

        checkAuthentication(
          mediator1.id,
          SynchronizerCrypto(mediator1.crypto, staticSynchronizerParameters1),
          logout = () => mediator1.sequencer_connection.logout(),
        )
      }
    }

    "not enabled on the synchronizer" must {
      "not be able to obtain an authentication token" taggedAs securityAsset
        .setAttack(
          Attack(
            actor = "Network participant that can reach the public api",
            threat = "Try to obtain an authentication token",
            mitigation = "Refuse to issue authentication tokens for non-permissioned nodes",
          )
        ) in { implicit env =>
        import env.*

        val nonpermissionedId = ParticipantId.tryFromProtoPrimitive("PAR::roeschti::gericht")

        inside(
          requestToken(
            daId,
            nonpermissionedId,
            SynchronizerCrypto(participant1.crypto, staticSynchronizerParameters1),
          ).value.futureValueUS
        ) { case Left(status) =>
          status.getCode shouldBe Code.PERMISSION_DENIED
        }
      }
    }

    "the authentication token is correct" should {
      "not be able to impersonate a different node" taggedAs securityAsset
        .setAttack(
          Attack(
            actor = "An authenticated public api client",
            threat = "Impersonate a different public api client",
            mitigation =
              "Reject requests if the sender is not the owner of the authentication token",
          )
        ) in { implicit env =>
        import env.*

        val token = requestToken(
          daId,
          participant1,
          SynchronizerCrypto(participant1.crypto, staticSynchronizerParameters1),
        ).value.futureValueUS.value

        // authentication accepted
        assertRefused(
          sendSubmissionUsingToken(daId, participant1, token)
        )
        // authentication rejected when p1 uses own token for p2
        assertUnauthenticated(sendSubmissionUsingToken(daId, participant2, token))
      }
    }

    "a logout has been performed" should {
      "reconnect automatically to the sequencer" in { implicit env =>
        import env.*
        participant1.synchronizers.connect_local(sequencer1, alias = daName)
        assertPingSucceeds(participant1, participant1)

        loggerFactory.assertLoggedWarningsAndErrorsSeq(
          {
            // When a member logs out, the sequencer does two things before it replies:
            // - revokes the member's tokens
            // - closes the member's subscription
            // When the member sees its subscription closed, it rebuilds its sequencer connection,
            // which ALSO CLOSES the channel the logout reply should arrive on. If that happens before
            // the reply is processed, the logout fails with ABORTED_DUE_TO_SHUTDOWN
            // even though it worked, so we retry it.
            eventually(retryOnTestFailuresOnly = false)(participant1.synchronizers.logout(daName))
            eventually(retryOnTestFailuresOnly = false)(mediator1.sequencer_connection.logout())

            assertPingSucceeds(participant1, participant1)
          },
          LogEntry.assertLogSeq(
            mustContainWithClue = Seq.empty,
            mayContain = Seq(
              // The `logout` command will cause the sequencer connection to restart. If a submission happens during that time, it may
              // receive a temporary "no connection available" error.
              // The ping will eventually work because pings have an implicit retry mechanism that works even with sim clock.
              _.warningMessage should include("No connection available"),
              _.warningMessage should include("Failed to establish subscription for"),
              // Logouts aborted by the connection restart, see the retries above
              entry => {
                entry.errorMessage should include("ABORTED_DUE_TO_SHUTDOWN")
                entry.errorMessage should include("Request: Logout(")
              },
            ),
          ),
        )
      }
    }

    "deactivated participant" should {
      "not be able to use the synchronizer with future loginAfter, even with a previously valid token" in {
        implicit env =>
          import env.*

          // Active member gets a valid token
          val crypto = SynchronizerCrypto(participant1.crypto, staticSynchronizerParameters1)
          val validToken = requestToken(daId, participant1, crypto).futureValueUS.value
          val farInTheFuture = env.environment.clock.now.add(java.time.Duration.ofDays(10000))

          // Test that the existing token is accepted by the sequencer
          assertRefused(
            sendSubmissionUsingToken(daId, participant1, validToken)
          )
          sequencer1.topology.synchronisation.await_idle()

          // Deactivate the member by shifting loginAfter to a time far in the future
          synchronizerOwners1.foreach { owner =>
            owner.topology.participant_synchronizer_permissions.propose(
              synchronizerId = daId,
              participantId = participant1.id,
              permission = ParticipantPermission.Observation,
              loginAfter = Some(farInTheFuture),
              change = TopologyChangeOp.Replace,
            )
          }
          sequencer1.topology.synchronisation.await_idle()

          // read the topology store to confirm the new loginAfter
          eventually() {
            val perm = sequencer1.topology.participant_synchronizer_permissions
              .find(daId, participant1.id)
            perm.flatMap(_.item.loginAfter) shouldBe Some(farInTheFuture)
          }

          // Test the existing token
          // the Sequencer should eventually reject it because the member is disabled
          // once the authentication service observes the latest topology transactions
          eventuallyUnauthenticated(daId, participant1, validToken)

          // Test if the participant can get a new token. The request should be denied
          val newAttempt = requestToken(daId, participant1, crypto).value.futureValueUS
          inside(newAttempt) { case Left(status) =>
            status.getCode shouldBe Code.PERMISSION_DENIED
          }

          // Restore participant1
          sequencer1.topology.participant_synchronizer_permissions.propose(
            daId,
            participant1,
            ParticipantPermission.Submission,
            loginAfter = None,
            mustFullyAuthorize = true,
          )
          participant1.synchronizers.reconnect_all()
          participant1.health.ping(participant1)
      }

      "allow a locally allowed participant to authenticate but still reject submissions after loginAfter" in {
        implicit env =>
          import env.*

          if (!participant2.synchronizers.is_connected(daId))
            participant2.synchronizers.connect_local(sequencer1, alias = daName)
          val crypto = SynchronizerCrypto(participant2.crypto, staticSynchronizerParameters1)
          val farInTheFuture = env.environment.clock.now.add(java.time.Duration.ofDays(10000))
          synchronizerOwners1.foreach { owner =>
            owner.topology.participant_synchronizer_permissions.propose(
              synchronizerId = daId,
              participantId = participant2.id,
              permission = ParticipantPermission.Submission,
              loginAfter = Some(farInTheFuture),
              change = TopologyChangeOp.Replace,
            )
          }

          sequencer1.topology.synchronisation.await_idle()
          eventually() {
            sequencer1.topology.participant_synchronizer_permissions
              .find(daId, participant2.id)
              .flatMap(_.item.loginAfter) shouldBe Some(farInTheFuture)
          }

          try {
            val token = requestToken(daId, participant2, crypto).futureValueUS.value
            loggerFactory.assertLogs(
              inside(sendSubmissionUsingToken(daId, participant2, token).failed.futureValue) {
                case error: StatusRuntimeException =>
                  error.getStatus.getCode shouldBe SubmissionRequestRefused.category.grpcCode.value
                  error.getStatus.getDescription should include(
                    "is not active or login is disabled"
                  )
              },
              _.warningMessage should (include(participant2.id.toString) and include(
                "is not active or login is disabled"
              )),
            )
          } finally {
            synchronizerOwners1.foreach { owner =>
              owner.topology.participant_synchronizer_permissions.propose(
                synchronizerId = daId,
                participantId = participant2.id,
                permission = ParticipantPermission.Submission,
                loginAfter = None,
                change = TopologyChangeOp.Replace,
              )
            }
            sequencer1.topology.synchronisation.await_idle()
          }
      }

      "not be able to use the synchronizer when removed, even with a previously valid token" in {
        implicit env =>
          import env.*

          // Avoid participant3 resubscribing while the revoke in this test takes effect - it was flaky.
          participant3.synchronizers.disconnect_all()

          // Activate synchronizer restrictions (allowlist only) and enable p3 on the synchronizer
          // setup: Enable restrictions and grant permission
          sequencer1.topology.synchronizer_parameters.propose_update(
            daId,
            _.update(onboardingRestriction = OnboardingRestriction.RestrictedOpen),
            mustFullyAuthorize = true,
          )

          sequencer1.topology.participant_synchronizer_permissions.propose(
            daId,
            participant3,
            ParticipantPermission.Submission,
            loginAfter = None, // restore loginAfter to None
            mustFullyAuthorize = true,
          )

          // Active member gets a valid token
          val crypto = SynchronizerCrypto(participant3.crypto, staticSynchronizerParameters1)
          val validToken = requestToken(daId, participant3, crypto).futureValueUS.value

          // Test that the existing token is accepted by the sequencer
          assertRefused(
            sendSubmissionUsingToken(daId, participant3, validToken)
          )

          // revoke the participant permission (up to PV 37) or the synchronizer trust certificate (PV 38 or higher) and verify refusal
          // wrap the whole block after revoke to suppress background "unable to find participantSynchronizerPermissions..." warnings
          loggerFactory.assertLoggedWarningsAndErrorsSeq(
            {
              if (testedProtocolVersion > ProtocolVersion.v37) {
                sequencer1.topology.synchronizer_trust_certificates.revoke(
                  synchronizerId = daId,
                  participantId = participant3.id,
                )
                sequencer1.topology.synchronisation.await_idle()
                // check to make sure the state is reached and no permissions exist
                eventually() {
                  sequencer1.topology.synchronizer_trust_certificates
                    .list(store = Some(daId), filterUid = participant3.filterString) shouldBe empty
                }
              } else {
                sequencer1.topology.participant_synchronizer_permissions.revoke(
                  synchronizerId = daId,
                  participantId = participant3.id,
                )
                sequencer1.topology.synchronisation.await_idle()
                // check to make sure the state is reached and no permissions exist
                eventually() {
                  sequencer1.topology.participant_synchronizer_permissions
                    .find(daId, participant3.id) shouldBe empty
                }
              }

              // Test the existing token
              // the Sequencer should eventually reject it because the member is disabled
              // once the authentication service observes the latest topology transactions
              eventually() {
                assertUnauthenticated(
                  sendSubmissionUsingToken(daId, participant3, validToken)
                )
              }

              // Test if the participant can get a new token
              val newAttempt = requestToken(daId, participant3, crypto).value.futureValueUS

              inside(newAttempt) { case Left(status) =>
                status.getCode shouldBe Code.PERMISSION_DENIED
              }

              // restore UnrestrictedOpen permissions in the test environment
              sequencer1.topology.synchronizer_parameters.propose_update(
                daId,
                _.update(onboardingRestriction = UnrestrictedOpen),
                mustFullyAuthorize = true,
              )
              sequencer1.topology.synchronisation.await_idle()

              // reactivate the participant up to PV 37. We cannot revert the revoked synchronizer trust certificate for later PVs.
              if (testedProtocolVersion <= ProtocolVersion.v37) {
                sequencer1.topology.participant_synchronizer_permissions.propose(
                  daId,
                  participant3,
                  ParticipantPermission.Submission,
                  loginAfter = None,
                  mustFullyAuthorize = true,
                )

                sequencer1.topology.synchronisation.await_idle()

                participant3.synchronizers.reconnect_all()
                participant3.topology.synchronisation.await_idle()
                eventually() {
                  participant3.synchronizers.active(daName) shouldBe true
                  val perm = participant3.topology.participant_synchronizer_permissions
                    .find(daId, participant3.id)
                  perm should not be empty
                  perm.value.context.serial.value should be >= 3
                }
                assertPingSucceeds(participant3, participant1)
              }
            },
            LogEntry.assertLogSeq(
              mustContainWithClue = Seq.empty,
              mayContain = Seq(
                _.warningMessage should include(
                  "Unable to find ParticipantSynchronizerPermission"
                ),
                _.warningMessage should include("PERMISSION_DENIED"),
                _.warningMessage should include("SYNC_SERVICE_SYNCHRONIZER_DISABLED_US"),
                _.warningMessage should include("Failed to establish subscription for"),
                _.warningMessage should include("Permanently closing sequencer subscription"),
                _.warningMessage should include(
                  "rejected our subscription attempt with permission denied"
                ),
                senderInactiveRefusal(participant3.id),
              ),
            ),
          )

      }
    }

    // test for the working of case 7 in MemberAuthenticationService.observed
    // Runs before "deactivated sequencer": sequencer2 must still be active, so that it also
    // processes mediator2's removal and closes the subscription mediator2 fails over to.
    "deactivated mediator" should {
      "be disconnected when removed from its mediator group" in { implicit env =>
        import env.*
        val med2Id = mediator2.id // Target Mediator 2 for removal
        val crypto = SynchronizerCrypto(mediator2.crypto, staticSynchronizerParameters1)
        val crypto1 = SynchronizerCrypto(mediator1.crypto, staticSynchronizerParameters1)
        testMemberRemoval(
          daId = daId,
          leaverIdentity = med2Id,
          leaverCrypto = crypto,
          stayingMember = mediator1.id,
          stayingCrypto = crypto1,
          proposer = sequencer1,
          // mediator2 keeps running: when sequencer1 drops its subscription, it fails over to
          // sequencer2, which may still accept the subscription before closing it as revoked,
          // making mediator2 warn "Closing sequencer subscription due to permission denied".
          // Wait until sequencer2 has processed mediator2's removal, so that this happens while the
          // warning is still suppressed.
          // Do not wait for mediator2's "sequencer-subscription-pool" to become Failed: after
          // sequencer2 closes the subscription, the pool may fail over to sequencer1 again. That
          // subscription is reported as Ok while its authentication token requests are refused and
          // retried forever, so the pool never becomes Failed.
          awaitLeaverSettled = () => {
            sequencer2.topology.synchronisation.await_idle()
            eventually() {
              sequencer2.topology.mediators
                .list(filterSynchronizer = daId.logical.filterString)
                .loneElement
                .item
                .active
                .forgetNE should not contain med2Id
            }
          },
        )
      }
    }

    // test for the working of case 6 in MemberAuthenticationService.observed
    "deactivated sequencer" should {
      "be disconnected when removed from the group" in { implicit env =>
        import env.*
        val seq2Id = sequencer2.id // Target Sequencer 2 for removal
        val crypto = SynchronizerCrypto(sequencer2.crypto, staticSynchronizerParameters1)
        val crypto1 = SynchronizerCrypto(sequencer1.crypto, staticSynchronizerParameters1)
        testMemberRemoval(
          daId = daId,
          leaverIdentity = seq2Id,
          leaverCrypto = crypto,
          stayingMember = sequencer1.id,
          stayingCrypto = crypto1,
          proposer = sequencer1,
        )
      }
    }

    // test for the working of case 5 in MemberAuthenticationService.observed
    "deactivated mediator group" should {
      "purge tokens when a group is removed" in { implicit env =>
        import env.*
        val judge = sequencer1
        val med1Id = mediator1.id
        val med2Id = mediator2.id
        val crypto1 = SynchronizerCrypto(mediator1.crypto, staticSynchronizerParameters1)
        val crypto2 = SynchronizerCrypto(mediator2.crypto, staticSynchronizerParameters1)

        // assert there is exactly one mediator group and capture it
        val initialGroup = judge.topology.mediators
          .list(
            filterSynchronizer = daId.logical.filterString
          )
          .loneElement

        // if mediator2 is in that group, evict it
        if (initialGroup.item.active.contains(med2Id)) {
          val remainingActive = initialGroup.item.active.filter(_ != med2Id)

          judge.topology.mediators.propose(
            synchronizerId = daId.logical,
            group = initialGroup.item.group,
            threshold = initialGroup.item.threshold,
            active = remainingActive,
            mustFullyAuthorize = true,
          )
          judge.topology.synchronisation.await_idle()
        }
        // Setup complete: at this point it is guaranteed that mediator2 is not active in any group

        // Add Mediator 2 (no group assigned) to a new group (Group 1)
        judge.topology.mediators.propose(
          synchronizerId = daId.logical,
          group = NonNegativeInt.tryCreate(1),
          threshold = PositiveInt.one,
          active = Seq(med2Id),
          mustFullyAuthorize = true,
        )
        judge.topology.synchronisation.await_idle()

        // obtain tokens for both mediators
        val token1 = requestToken(daId, med1Id, crypto1).futureValueUS.value
        val token2 = requestToken(daId, med2Id, crypto2).futureValueUS.value

        // Stop mediator2, so that it does not emit warnings once its group is removed
        mediator2.stop()

        //  Remove Group 1 entirely to trigger case 5 on observed
        judge.topology.mediators.remove_group(
          synchronizerId = daId.logical,
          group = com.digitalasset.canton.config.RequireTypes.NonNegativeInt.tryCreate(1),
          store = Some(daId),
        )

        judge.topology.synchronisation.await_idle()

        // Verify Mediator 2 is purged (Case 5 logic)
        eventuallyUnauthenticated(daId, med2Id, token2)

        // Verify that Mediator 1 is still able to submit
        assertRefused(sendSubmissionUsingToken(daId, med1Id, token1))
      }
    }
    "revoked signing key" should {
      "surgically invalidate the authentication token across the network when an OwnerToKeyMapping is replaced" in {
        implicit env =>
          import env.*

          // Request a valid token for the participant
          val crypto = SynchronizerCrypto(participant1.crypto, staticSynchronizerParameters1)
          val validToken = requestToken(daId, participant1, crypto).futureValueUS.value

          // Verify the token is accepted by the sequencer
          assertRefused(
            sendSubmissionUsingToken(daId, participant1, validToken)
          )

          // Find the participant's active OwnerToKeyMapping
          val currentMapping = sequencer1.topology.owner_to_key_mappings
            .list(filterKeyOwnerUid = participant1.id.uid.toProtoPrimitive)
            .headOption
            .value

          val oldKey = currentMapping.item.keys
            .find(_.purpose == com.digitalasset.canton.crypto.KeyPurpose.Signing)
            .value

          // Rotate the key mapping
          loggerFactory.assertLoggedWarningsAndErrorsSeq(
            {
              // Generate a new signing key for the participant
              val newKey = participant1.keys.secret.generate_signing_key(
                usage = Set(SigningKeyUsage.Protocol)
              )

              // rotate_key handles the serial increments and multi-stage Replace transactions under the hood
              participant1.topology.owner_to_key_mappings.rotate_key(
                member = currentMapping.item.member,
                currentKey = oldKey,
                newKey = newKey,
                synchronizerId = daId,
              )

              // Wait for the topology transaction to propagate
              sequencer1.topology.synchronisation.await_idle()
              participant1.topology.synchronisation.await_idle()

              // verify that the existing token (bound to the evicted old key) is now rejected
              eventually() {
                assertUnauthenticated(
                  sendSubmissionUsingToken(daId, participant1, validToken)
                )
              }
              participant2.synchronizers.disconnect_all()
            },
            LogEntry.assertLogSeq(
              mustContainWithClue = Seq.empty,
              mayContain = Seq(
                _.warningMessage should include("No connection available"),
                _.warningMessage should include("Token refresh encountered error"),
                _.errorMessage should include(
                  "Authentication token refresh error: Bad challenge request"
                ),
                _.warningMessage should include("Failed to establish subscription for"),
              ),
            ),
          )
      }
    }
  }

  private def requestToken(
      synchronizerId: PhysicalSynchronizerId,
      memberId: Member,
      crypto: SynchronizerCrypto,
  )(implicit ec: ExecutionContext): EitherT[FutureUnlessShutdown, Status, AuthenticationToken] = {
    // Only sequencer identities at PV38+ require the P2P listener.
    //  Participants and mediators always use the public channel and endpoint.
    val useP2P = MemberAuthentication.requiresVerifier(memberId, testedProtocolVersion)
    SequencerTestHelper
      .requestToken(
        if (useP2P) p2pChannel else daChannel,
        if (useP2P) p2pEndpoint else publicEndpoint,
        synchronizerId,
        memberId,
        crypto,
        testedProtocolVersion,
        loggerFactory,
      )
  }

  private def sendSubmissionUsingToken(
      synchronizerId: PhysicalSynchronizerId,
      memberId: Member,
      token: AuthenticationToken,
  )(implicit ec: ExecutionContext): Future[Unit] =
    SequencerTestHelper
      .sendSubmissionRequest(
        sequencerServiceStub.withCallCredentials(
          SequencerTestHelper.mkCallCredentials(synchronizerId, memberId, token)
        ),
        memberId,
      )

  private def assertUnauthenticated(outcome: Future[?]): Assertion =
    inside(outcome.failed.futureValue) { case sre: StatusRuntimeException =>
      sre.getStatus.getCode shouldBe Code.UNAUTHENTICATED
    }

  private def assertRefused(outcome: Future[?]): Assertion =
    inside(outcome.failed.futureValue) { case sre: StatusRuntimeException =>
      sre.getStatus.getCode shouldBe SubmissionRequestRefused.category.grpcCode.value
    }

  // The sequencer's topology may already see a deactivated member as inactive before
  // MemberAuthenticationService (which observes topology transactions last) has invalidated its
  // token. In that window, a submission with the old token passes authentication and is refused
  // with this warning instead of being rejected as unauthenticated.
  private def senderInactiveRefusal(member: Member): LogEntry => Assertion =
    _.warningMessage should (include(member.toString) and include(
      "is not active or login is disabled"
    ))

  // Waits until the old token of a deactivated member is rejected as unauthenticated, allowing the
  // refusals of the retried probes (see `senderInactiveRefusal`). Log suppressions cannot be nested:
  // inside an `assertLoggedWarningsAndErrorsSeq` block, use `eventually` and
  // `senderInactiveRefusal` directly instead.
  private def eventuallyUnauthenticated(
      synchronizerId: PhysicalSynchronizerId,
      member: Member,
      token: AuthenticationToken,
  )(implicit ec: ExecutionContext): Assertion =
    loggerFactory.assertLoggedWarningsAndErrorsSeq(
      eventually() {
        assertUnauthenticated(sendSubmissionUsingToken(synchronizerId, member, token))
      },
      LogEntry.assertLogSeq(
        mustContainWithClue = Seq.empty,
        mayContain = Seq(senderInactiveRefusal(member)),
      ),
    )

  // helper for removal of individual sequencers and mediators from their groups
  // do not use for participants
  // parameters include one of the members remaining in the group and their crypto object
  // awaitLeaverSettled runs at the end of the log-suppression block: use it to wait for background
  // activity of the leaver node that may log the expected warnings
  def testMemberRemoval[T <: Member](
      daId: PhysicalSynchronizerId,
      leaverIdentity: T,
      leaverCrypto: SynchronizerCrypto,
      stayingMember: T,
      stayingCrypto: SynchronizerCrypto,
      proposer: LocalSequencerReference,
      awaitLeaverSettled: () => Unit = () => (),
  )(implicit ec: ExecutionContext): Unit = {
    val token = requestToken(daId, leaverIdentity, leaverCrypto).futureValueUS.value

    val stayingToken = requestToken(daId, stayingMember, stayingCrypto).futureValueUS.value

    // Verify that the token works initially
    assertRefused(sendSubmissionUsingToken(daId, leaverIdentity, token))

    loggerFactory.assertLoggedWarningsAndErrorsSeq(
      {
        leaverIdentity match {
          case _: MediatorId =>
            val activeMediator = stayingMember.asInstanceOf[MediatorId]
            //  Trigger Case 7 in observed by updating the group with a Replace transaction for mediators
            proposer.topology.mediators.propose(
              synchronizerId = daId.logical,
              threshold = PositiveInt.one,
              active = Seq(activeMediator), // mediator2 is the "leaver"
              group = NonNegativeInt.zero,
              signedBy = None,
              store = Some(daId),
              mustFullyAuthorize = true,
            )
          case _: SequencerId =>
            //  Trigger Case 6 in observed by updating the group with a Replace transaction
            val activeSequencer = stayingMember.asInstanceOf[SequencerId]
            proposer.topology.sequencers.propose(
              synchronizerId = daId.logical,
              threshold = PositiveInt.one,
              active = Seq(activeSequencer), // sequencer2 is the "leaver"
              signedBy = None,
              store = Some(daId),
              mustFullyAuthorize = true,
            )

          case _: ParticipantId =>
            // resolve "match may not be exhaustive" error
            fail(s"testMemberRemoval does not support ParticipantId.")
        }

        // Wait for the topology update to be processed
        proposer.topology.synchronisation.await_idle()

        eventually() {
          // Verify that the leaver's token is now purged by sending the existing token
          assertUnauthenticated(sendSubmissionUsingToken(daId, leaverIdentity, token))

          // Verify that the remaining member is still able to submit
          assertRefused(sendSubmissionUsingToken(daId, stayingMember, stayingToken))
        }

        // Verify leaver cannot obtain a new token
        val reAuthAttempt = requestToken(daId, leaverIdentity, leaverCrypto).value.futureValueUS
        inside(reAuthAttempt) { case Left(status) =>
          status.getCode shouldBe io.grpc.Status.Code.PERMISSION_DENIED
        }
        proposer.topology.synchronisation.await_idle()
        awaitLeaverSettled()
      },
      LogEntry.assertLogSeq(
        mustContainWithClue = Seq.empty,
        mayContain = Seq(
          _.errorMessage should include("Failed to establish subscription for"),
          _.warningMessage should include("PERMISSION_DENIED"),
          // The leaver may re-subscribe while its removal is being processed and get permission denied
          _.warningMessage should include(
            "Closing sequencer subscription due to permission denied"
          ),
          senderInactiveRefusal(leaverIdentity),
        ),
      ),
    )
  }
}
