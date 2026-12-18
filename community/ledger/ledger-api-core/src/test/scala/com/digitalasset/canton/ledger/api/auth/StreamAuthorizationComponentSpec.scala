// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.ledger.api.auth

import com.daml.grpc.adapter.client.pekko.ClientAdapter
import com.daml.ledger.api.v2.transaction_filter.TransactionShape.TRANSACTION_SHAPE_ACS_DELTA
import com.daml.ledger.api.v2.transaction_filter.{
  EventFormat,
  Filters,
  TransactionFormat,
  UpdateFormat,
}
import com.daml.ledger.api.v2.update_service.*
import com.daml.ledger.api.v2.update_service.UpdateServiceGrpc.UpdateServiceStub
import com.daml.ledger.resources.{ResourceContext, ResourceOwner}
import com.daml.testing.utils.PekkoBeforeAndAfterAll
import com.digitalasset.canton.auth.*
import com.digitalasset.canton.concurrent.Threading
import com.digitalasset.canton.config.ServerConfig
import com.digitalasset.canton.data.Offset
import com.digitalasset.canton.ledger.api.auth.services.UpdateServiceAuthorization
import com.digitalasset.canton.ledger.api.validation.LedgerApiSizeLimitsConfig
import com.digitalasset.canton.ledger.api.{
  FilterType,
  TemplatePartyFilter,
  messages,
  UpdateFormat as ApiUpdateFormat,
}
import com.digitalasset.canton.ledger.localstore.{
  InMemoryIdentityProviderConfigStore,
  InMemoryUserManagementStore,
}
import com.digitalasset.canton.ledger.participant.state.index.IndexUpdateService
import com.digitalasset.canton.logging.LoggingContextWithTrace
import com.digitalasset.canton.logging.SuppressionRule.{FullSuppression, LoggerNameContains}
import com.digitalasset.canton.metrics.LedgerApiServerMetrics
import com.digitalasset.canton.platform.apiserver.services.ApiUpdateService
import com.digitalasset.canton.platform.apiserver.{ApiServiceOwner, GrpcServerOwner}
import com.digitalasset.canton.platform.config.UpdateServiceConfig
import com.digitalasset.canton.platform.store.backend.LedgerEnd
import com.digitalasset.canton.platform.store.backend.common.UpdatePointwiseQueries.LookupKey
import com.digitalasset.canton.user.UserRight.CanReadAs
import com.digitalasset.canton.user.store.UserManagementStore
import com.digitalasset.canton.user.{IdentityProviderId, User}
import com.digitalasset.canton.{BaseTest, HasExecutionContext, UniquePortGenerator}
import com.digitalasset.daml.lf.data.Ref
import io.grpc.*
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder
import org.apache.pekko.stream.scaladsl.Source
import org.apache.pekko.{Done, NotUsed}
import org.scalatest.Assertion
import org.scalatest.concurrent.PatienceConfiguration
import org.scalatest.flatspec.AsyncFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.duration.FiniteDuration
import scala.concurrent.{Future, Promise}
import scala.util.Try

class StreamAuthorizationComponentSpec
    extends AsyncFlatSpec
    with BaseTest
    with Matchers
    with PekkoBeforeAndAfterAll
    with HasExecutionContext {

  private val OngoingAuthorizationObserverLoggerName = "UserBasedOngoingAuthorization"

  behavior of s"Stream authorization"

  it should "be successful in the happy path, and client cancellation tears down server side gRPC and pekko-streams too" in test {
    fixture =>
      // this stream takes 10 elements (takes 2 seconds to produce), then it is closed (user side cancellation).
      // after one second a scheduled user right check will commence, this check expected to be successful
      fixture.clientStream
        .take(10)
        .map(_ => logger.debug("received"))
        .run()
        .map(_ => fixture.waitForServerPekkoStream shouldBe None)
  }

  it should "not emit STALE_STREAM_AUTHORIZATION after it was cancelled downstream" in test {
    fixture =>
      // this stream takes 10 elements (takes 2 seconds to produce), then it is closed (user side cancellation).
      // after one second a scheduled user right check will commence, this check expected to be successful
      fixture.clientStream
        .take(10)
        .zipWithIndex
        .map { case (_, index) =>
          if (index == 9) {
            // towards the end we change the user rights, which makes the next scheduled user right check fail
            fixture.changeUserRights
          }
          logger.debug("received")
        }
        .run()
        .map { _ =>
          // now the stream is cancelled from downstream because of the take(10) above
          fixture.waitForServerPekkoStream shouldBe None
          val suppressionRules = FullSuppression &&
            LoggerNameContains(OngoingAuthorizationObserverLoggerName)
          loggerFactory.suppress(suppressionRules) {
            // waiting 2 seconds for the user right checker schedule task to execute
            Threading.sleep(2000)
            loggerFactory.fetchRecordedLogEntries shouldBe Nil
          }
        }
  }

  it should "cancel streams if user rights changed" in test { fixture =>
    val suppressionRules = FullSuppression &&
      LoggerNameContains(OngoingAuthorizationObserverLoggerName)
    loggerFactory.suppress(suppressionRules) {
      val result = fixture.clientStream
        .take(10)
        .zipWithIndex
        .map { case (_, index) =>
          if (index == 1) {
            // after 2 received entries (400 millis) the user right change,
            // which triggers a STALE_STREAM_AUTHORIZATION
            fixture.changeUserRights
          }
          logger.debug(s"received #$index")
        }
        .run()
        .failed
        .map { t =>
          // the client stream should be cancelled with error
          t.getMessage should include("STALE_STREAM_AUTHORIZATION")
          // the server stream should be completed
          fixture.waitForServerPekkoStream shouldBe None
        }
      // Please note: asserting on the log message is important because in the previous test
      // "not emit STALE_STREAM_AUTHORIZATION after it was cancelled downstream" we are doing
      // a negative lookup, and we need to make sure that the negative lookup looks for the
      // right log messages.
      eventually() {
        loggerFactory.fetchRecordedLogEntries should have size (1)
        loggerFactory.fetchRecordedLogEntries(0).infoMessage should include(
          "STALE_STREAM_AUTHORIZATION"
        )
      }
      result
    }
  }

  it should "cancel streams if authorization expired" in test { fixture =>
    fixture.clientStream
      .take(10)
      .zipWithIndex
      .map { case (_, index) =>
        if (index == 1) {
          // after 2 received entries (400 millis) the user right change,
          // which triggers a STALE_STREAM_AUTHORIZATION
          fixture.expireUserClaims
        }
        logger.debug(s"received #$index")
      }
      .run()
      .failed
      .map { t =>
        // the client stream should be cancelled with error
        t.getMessage should include("ACCESS_TOKEN_EXPIRED")
        // the server stream should be completed
        fixture.waitForServerPekkoStream shouldBe None
      }
  }

  it should "not cancel streams of a scope-restricted token when user rights are unchanged" in test(
    fixture =>
      fixture.clientStream
        .take(15) // 15 elements take ~3 seconds, the user rights check runs every second
        .map(_ => logger.debug("received"))
        .run()
        .map(_ => fixture.waitForServerPekkoStream shouldBe None),
    restriction = List(ClaimApiArea(ClaimApiArea.ledgerRead.area)),
  )

  case class Fixture(
      clientStream: Source[GetUpdatesResponse, NotUsed],
      serverStreamFinished: Future[Done],
      userManagementStore: UserManagementStore,
      nowRef: AtomicReference[Instant],
  ) {
    def waitForServerPekkoStream: Option[Throwable] = {
      logger.debug("Started waiting for the server stream to finish.")
      Try(
        serverStreamFinished
          .futureValue(timeout = PatienceConfiguration.Timeout(FiniteDuration(5, "seconds")))
      ).toEither.swap.toOption
    }

    def changeUserRights =
      userManagementStore
        .revokeRights(
          id = Ref.UserId.assertFromString(userId),
          rights = Set(CanReadAs(partyId1)),
          identityProviderId = IdentityProviderId.Default,
        )(LoggingContextWithTrace.ForTesting)
        .futureValue
        .isRight shouldBe true

    def expireUserClaims =
      nowRef.getAndUpdate(x => x.plusSeconds(20))
  }

  private val userId = "user-id"
  val partyId1 = Ref.Party.assertFromString("party1")

  private def test(
      body: Fixture => Future[Any],
      restriction: Seq[Claim] = Seq.empty, // scope restrictions on the hypothetical JWT
  ): Future[Assertion] = {
    val participantId = "participant-id"
    val nowRef = new AtomicReference(Instant.now())
    val partyId2 = Ref.Party.assertFromString("party2")
    val resolvedClaims = Claim
      .restrict(
        UserBasedClaimResolver.convertUserRightsToClaims(
          userRights = Set(CanReadAs(partyId1), CanReadAs(partyId2)),
          identityProviderId = IdentityProviderId.Default,
        ),
        restriction,
      )
      .valueOrFail("must resolve claims")
    val claimSetFixture = ClaimSet.Claims(
      claims = resolvedClaims,
      participantId = Some(participantId),
      userId = Some(userId),
      expiration = Some(nowRef.get().plusSeconds(10)),
      identityProviderId = None,
      resolvedFromUser = true,
      appliedRestriction = restriction,
    )
    val authorizationClaimSetFixtureInterceptor = new ServerInterceptor {
      override def interceptCall[ReqT, RespT](
          call: ServerCall[ReqT, RespT],
          headers: Metadata,
          next: ServerCallHandler[ReqT, RespT],
      ): ServerCall.Listener[ReqT] = {
        val nextCtx =
          Context.current.withValue(AuthInterceptor.contextKeyClaimSet, claimSetFixture)
        Contexts.interceptCall(nextCtx, call, headers, next)
      }
    }
    val userManagementStore = new InMemoryUserManagementStore(loggerFactory = loggerFactory)
    userManagementStore
      .createUser(
        user = User(
          id = Ref.UserId.assertFromString(userId),
          primaryParty = None,
          identityProviderId = IdentityProviderId.Default,
        ),
        rights = Set(
          CanReadAs(partyId1),
          CanReadAs(partyId2),
        ),
      )(LoggingContextWithTrace.ForTesting)
      .futureValue
      .isRight shouldBe true
    val identityProviderConfigStore = new InMemoryIdentityProviderConfigStore(loggerFactory)
    val authorizer = new Authorizer(
      now = () => nowRef.get(),
      participantId = participantId,
      ongoingAuthorizationFactory = UserBasedOngoingAuthorization.Factory(
        now = () => nowRef.get(),
        userManagementStore = userManagementStore,
        identityProviderConfigStore = identityProviderConfigStore,
        userRightsCheckIntervalInSeconds = 1,
        pekkoScheduler = system.scheduler,
        jwtTimestampLeeway = None,
        tokenExpiryGracePeriodForStreams = None,
        loggerFactory = loggerFactory,
      )(parallelExecutionContext, traceContext),
      jwtTimestampLeeway = None,
      loggerFactory = loggerFactory,
    )
    val transactionStreamTerminationPromise = Promise[Done]()
    def notSupported = throw new UnsupportedOperationException()
    val indexUpdateServiceFixture = new IndexUpdateService {
      override def currentLedgerEnd(): Option[LedgerEnd] = None

      override def updates(
          begin: Option[Offset],
          endAt: Option[Offset],
          updateFormat: ApiUpdateFormat[FilterType],
          descendingOrder: Boolean,
          skipPruningChecks: Boolean,
      )(implicit
          loggingContext: LoggingContextWithTrace
      ): Source[IndexUpdateService.UpdatesResponse, NotUsed] =
        Source
          .fromIterator(() =>
            Iterator.continually(
              IndexUpdateService.UpdatesResponse
                .ProtoUpdates(Some(GetUpdatesResponse.defaultInstance), None)
            )
          )
          .map { elem =>
            Threading.sleep(200)
            logger.debug("sent")
            elem
          }
          .watchTermination() { case (mat, doneF) =>
            doneF.onComplete(transactionStreamTerminationPromise.complete)
            mat
          }

      override def getUpdateBy(
          lookupKey: LookupKey,
          updateFormat: ApiUpdateFormat[TemplatePartyFilter],
      )(implicit loggingContext: LoggingContextWithTrace): Future[Option[GetUpdateResponse]] =
        notSupported

      override def updatesPage(
          getUpdatesPageRequest: messages.update.GetUpdatesPageRequest
      )(implicit loggingContext: LoggingContextWithTrace): Future[GetUpdatesPageResponse] =
        notSupported
    }
    implicit val sizeLimitsConfig: LedgerApiSizeLimitsConfig = LedgerApiSizeLimitsConfig()
    val apiTransactionServiceFixture = new ApiUpdateService(
      updateService = indexUpdateServiceFixture,
      metrics = LedgerApiServerMetrics.ForTesting,
      loggerFactory = loggerFactory,
      participantId = Ref.ParticipantId.assertFromString("participant"),
      updateServiceConfig = UpdateServiceConfig(),
    )
    val grpcServerPort = UniquePortGenerator.next
    val authorizedTransactionServiceOwner =
      ResourceOwner.forCloseable(() =>
        new UpdateServiceAuthorization(apiTransactionServiceFixture, authorizer)
      )

    def grpcServerOwnerFor(bindableService: BindableService) = GrpcServerOwner(
      address = None,
      desiredPort = grpcServerPort,
      maxInboundMessageSize = ApiServiceOwner.DefaultMaxInboundMessageSize,
      maxInboundMetadataSize = ServerConfig.defaultMaxInboundMetadataSize.unwrap,
      maxConcurrentCallsPerConnection = ServerConfig.defaultMaxConcurrentCallsPerConnection.unwrap,
      sslContext = None,
      interceptors = List(authorizationClaimSetFixtureInterceptor),
      metrics = LedgerApiServerMetrics.ForTesting,
      servicesExecutor = parallelExecutionContext,
      services = List(bindableService),
      loggerFactory = loggerFactory,
      keepAlive = None,
    )

    val channelOwner = ResourceOwner.forChannel(
      NettyChannelBuilder
        .forAddress("localhost", grpcServerPort.unwrap)
        .usePlaintext(),
      FiniteDuration(10, "seconds"),
    )

    def getTransactions(
        channel: Channel,
        request: GetUpdatesRequest,
    ): Source[GetUpdatesResponse, NotUsed] =
      ClientAdapter.serverStreaming(
        request,
        new UpdateServiceStub(channel).getUpdates,
      )

    val transactionStreamOwner = for {
      transactionService <- authorizedTransactionServiceOwner
      _ <- grpcServerOwnerFor(transactionService)
      grpcChannel <- channelOwner
    } yield {
      getTransactions(
        grpcChannel,
        GetUpdatesRequest(
          beginExclusive = 0,
          endInclusive = None,
          updateFormat = Some(
            UpdateFormat(
              includeTransactions = Some(
                TransactionFormat(
                  eventFormat = Some(
                    EventFormat(
                      filtersByParty = Map(
                        partyId1 -> Filters(Nil),
                        partyId2 -> Filters(Nil),
                      ),
                      filtersForAnyParty = None,
                      verbose = false,
                      filtersByContractId = None,
                    )
                  ),
                  transactionShape = TRANSACTION_SHAPE_ACS_DELTA,
                )
              ),
              includeReassignments = None,
              includeTopologyEvents = None,
              includeTransactionsAndReassignments = None,
            )
          ),
          descendingOrder = false,
        ),
      )
    }
    implicit val resourceContext = ResourceContext(parallelExecutionContext)
    transactionStreamOwner
      .use { clientStream =>
        logger.info("Server and connected client created.")
        body(
          Fixture(
            clientStream,
            transactionStreamTerminationPromise.future,
            userManagementStore,
            nowRef,
          )
        )
          .transform { result =>
            logger.info("Test finished, starting teardown.")
            Try(result)
          }
      }
      .map { result =>
        logger.info("Teardown finished.")
        result.success.value // populate error
        succeed
      }
  }
}
