// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.ledgerapi.auth

import com.daml.jwt.{
  AuthServiceJWTPayload,
  Jwt,
  PartyJWTPayload,
  StandardJWTPayload,
  StandardJWTTokenFormat,
}
import com.daml.ledger.api.v2.admin.user_management_service
import com.daml.ledger.api.v2.{state_service, transaction_filter}
import com.daml.test.evidence.scalatest.ScalaTestSupport.Implicits.*
import com.digitalasset.base.error.ErrorsAssertions
import com.digitalasset.canton.auth.{AccessLevel, CantonAdminToken}
import com.digitalasset.canton.config.CantonRequireTypes.NonEmptyString
import com.digitalasset.canton.config.Confidential.Implicits.*
import com.digitalasset.canton.config.{AuthServiceConfig, CantonConfig}
import com.digitalasset.canton.crypto.provider.symbolic.SymbolicPureCrypto
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.http.WebsocketConfig
import com.digitalasset.canton.http.json.Circe
import com.digitalasset.canton.http.json.v2.JsContractEntry.JsActiveContract
import com.digitalasset.canton.http.json.v2.JsSchema.JsCantonError
import com.digitalasset.canton.http.json.v2.JsStateServiceCodecs.*
import com.digitalasset.canton.http.json.v2.{
  Endpoints,
  JsCommand,
  JsCommands,
  JsGetActiveContractsResponse,
  JsStateService,
}
import com.digitalasset.canton.integration.plugins.{UseBftSequencer, UseH2}
import com.digitalasset.canton.integration.tests.jsonapi.AbstractHttpServiceIntegrationTestFuns.HttpServiceTestFixtureData
import com.digitalasset.canton.integration.tests.jsonapi.HttpTestFuns.validSubprotocol
import com.digitalasset.canton.integration.tests.jsonapi.{
  HttpServiceTestFixture,
  HttpServiceUserFixture,
  HttpTestFuns,
}
import com.digitalasset.canton.integration.tests.ledgerapi.SuppressionRules.{
  AuthInterceptorSuppressionRule,
  AuthServiceJWTSuppressionRule,
}
import com.digitalasset.canton.integration.tests.ledgerapi.fixture.CantonFixture
import com.digitalasset.canton.integration.tests.ledgerapi.services.TestCommands
import com.digitalasset.canton.integration.{
  ConfigTransforms,
  EnvironmentSetupPlugin,
  TestConsoleEnvironment,
}
import com.digitalasset.canton.ledger.error.JsonApiErrors
import com.digitalasset.canton.logging.{LogEntry, NamedLoggerFactory, SuppressionRule}
import com.digitalasset.canton.util.MonadUtil
import io.circe.parser.decode
import io.circe.syntax.EncoderOps
import monocle.macros.syntax.lens.*
import org.apache.pekko.http.scaladsl.model.headers.{Cookie, HttpOrigin, Origin}
import org.apache.pekko.http.scaladsl.model.ws.{
  Message,
  TextMessage,
  WebSocketRequest,
  WebSocketUpgradeResponse,
}
import org.apache.pekko.http.scaladsl.model.{HttpMethods, StatusCode, StatusCodes, Uri}
import org.apache.pekko.stream.scaladsl.{Flow, Keep, Sink, Source}
import org.slf4j.event.Level

import java.io.File
import java.time.{Duration, Instant}
import java.util.UUID
import scala.concurrent.Future

// the suite exercises the deprecated scope-only tokens next to the audience-based ones
// TODO (i#33090): remove the scope-only tokens together with the scope-only token format
class JsonApiAuthIT
    extends CantonFixture
    with SecurityTags
    with TestCommands
    with HttpTestFuns
    with HttpServiceUserFixture.UserToken
    with ErrorsAssertions
    with ScopeOnlyJwtEnabledSuite {

  registerPlugin(AudienceAndScopeOverrideConfig(loggerFactory))
  registerPlugin(new UseH2(loggerFactory))
  registerPlugin(new UseBftSequencer(loggerFactory))

  override protected def packageFiles: List[File] =
    List(super.darFile)

  private val allowedOrigin = "https://app.example.com"
  private val allowedOriginHeader = Origin(HttpOrigin(allowedOrigin))

  /** Captures the warnings logged by the JSON API when a cookie-authenticated websocket handshake
    * is rejected because of its `Origin`.
    */
  private val CookieAuthOriginSuppressionRule: SuppressionRule =
    SuppressionRule.forLogger[JsStateService] && SuppressionRule.Level(Level.WARN)

  // enable JWT cookie authentication for websockets from one origin
  override def wsConfig: Option[WebsocketConfig] =
    Some(WebsocketConfig(cookieAuthAllowedOrigins = Seq(allowedOrigin)))

  import com.digitalasset.canton.http.json.v2.JsCommandServiceCodecs.*
  import com.digitalasset.canton.http.json.v2.JsUserManagementCodecs.*

  def serviceCallName: String =
    "JSON API"

  private def expect(code: StatusCode)(call: => Future[StatusCode]) =
    for {
      result <- call
    } yield result should be(code)

  private def serviceCall(
      fixture: HttpServiceTestFixtureData,
      context: ServiceCallContext,
  ): Future[StatusCode] = serviceCallWithResult(
    fixture = fixture,
    context = context,
  ).map { case (code, _) =>
    code
  }

  private def serviceCallWithResult(
      fixture: HttpServiceTestFixtureData,
      context: ServiceCallContext,
  ): Future[(StatusCode, String)] = {

    val headers = HttpServiceTestFixture.authorizationHeader(Jwt(context.token.getOrElse("")))
    fixture.getRequestString(Uri.Path("/v2/parties"), headers)

  }

  private def submitAndWait(
      fixture: HttpServiceTestFixtureData,
      token: Option[String],
      userId: String,
      party: String,
  ): Future[StatusCode] = {
    val headers = HttpServiceTestFixture.authorizationHeader(Jwt(token.getOrElse("")))
    val command1 = JsCommand.CreateCommand(
      templateId = templateIds.dummy,
      createArguments = io.circe.parser.parse(s"""{"operator":"$party"}""").value,
    )
    val jsReq = JsCommands(
      commands = Seq(command1),
      workflowId = None,
      commandId = s"$serviceCallName-${UUID.randomUUID}",
      actAs = Seq(party),
      userId = Some(userId),
      minLedgerTimeAbs = None,
      minLedgerTimeRel = None,
      readAs = Seq(),
      submissionId = None,
      disclosedContracts = Seq.empty,
      synchronizerId = None,
      packageIdSelectionPreference = Seq.empty,
      deduplicationPeriod = Some(com.daml.ledger.api.v2.commands.Commands.DeduplicationPeriod.Empty),
    )
    for {
      result <- postJsonRequest(
        uri = fixture.uri.withPath(Uri.Path("/v2/commands/submit-and-wait")),
        json = Circe.parse(jsReq.asJson.noSpaces).fold(err => fail(s"$err"), identity),
        headers = headers,
      )
    } yield (result._1)
  }

  /** Sends `request` over the websocket and returns the first text message received from the
    * server. Authentication failures on websockets are not reported at handshake time (the
    * handshake only extracts the claims) but as a [[JsCantonError]] message once the first request
    * is processed, hence the check has to go through the socket.
    */
  private def firstWebsocketMessage(
      flow: Flow[Message, Message, Future[WebSocketUpgradeResponse]],
      request: state_service.GetActiveContractsRequest,
  ): Future[String] =
    Source
      .single[Message](TextMessage(request.asJson.noSpaces))
      .concatMat(Source.maybe[Message])(Keep.left)
      .via(flow)
      .collect { case m: TextMessage => m.getStrictText }
      .take(1)
      .toMat(Sink.head)(Keep.right)
      .run()

  private def activeContractsRequest(
      party: String
  )(implicit env: TestConsoleEnvironment): state_service.GetActiveContractsRequest =
    state_service.GetActiveContractsRequest(
      activeAtOffset = env.participant1.ledger_api.state.end(),
      includeIncompleteReassignments = false,
      eventFormat = Some(
        transaction_filter.EventFormat(
          filtersByParty = Map(
            party -> transaction_filter.Filters(
              cumulative = Seq(
                transaction_filter.CumulativeFilter(
                  identifierFilter = transaction_filter.CumulativeFilter.IdentifierFilter
                    .WildcardFilter(
                      transaction_filter.WildcardFilter(includeCreatedEventBlob = false)
                    )
                )
              )
            )
          ),
          filtersForAnyParty = None,
          verbose = false,
          filtersByContractId = None,
        )
      ),
      streamContinuationToken = None,
    )

  /** Performs only the websocket handshake and returns its HTTP status: `101 Switching Protocols`
    * when the handshake was accepted, otherwise the error status (e.g. `403`). Note that a missing
    * or invalid token does not fail the handshake (see [[firstWebsocketMessage]]), but a rejected
    * cookie-authentication origin does.
    */
  private def websocketHandshakeStatus(
      flow: Flow[Message, Message, Future[WebSocketUpgradeResponse]]
  ): Future[StatusCode] = {
    val (closeSocket, upgrade) = Source
      .maybe[Message]
      .viaMat(flow)(Keep.both)
      .toMat(Sink.ignore)(Keep.left)
      .run()
    upgrade.map { upgradeResponse =>
      closeSocket.trySuccess(None).discard
      upgradeResponse.response.status
    }
  }

  private def jwtCookie(token: String): Cookie = Cookie(Endpoints.jwtCookieName, token)

  private val websocketPath = Uri.Path("/v2/state/active-contracts")

  def partyCall(
      fixture: HttpServiceTestFixtureData,
      context: ServiceCallContext,
  )(implicit env: TestConsoleEnvironment): Future[StatusCode] =
    submitAndWait(
      fixture = fixture,
      token = context.token,
      userId = context.userId,
      party = getPartyId(randomParty),
    )

  private def toScopeContext(
      payload: StandardJWTPayload
  ): ServiceCallContext = ServiceCallContext(
    token = Some(
      toHeader(
        payload = payload,
        enforceFormat = Some(StandardJWTTokenFormat.Scope),
        secret = scopeJwtSecret.unwrap,
      )
    )
  )

  private def toAudienceContext(
      payload: StandardJWTPayload
  ): ServiceCallContext = ServiceCallContext(
    token = Some(
      toHeader(
        payload = payload,
        enforceFormat = Some(StandardJWTTokenFormat.Audience),
        secret = jwtSecret.unwrap,
      )
    )
  )

  private def toPrivilegedScpContext(
      payload: StandardJWTPayload
  ): ServiceCallContext = ServiceCallContext(
    token = Some(
      toHeader(
        payload = payload,
        enforceFormat = Some(StandardJWTTokenFormat.Scope),
        secret = privilegedScpJwtSecret.unwrap,
      )
    )
  )

  private def toPrivilegedAudContext(
      payload: StandardJWTPayload
  ): ServiceCallContext = ServiceCallContext(
    token = Some(
      toHeader(
        payload = payload,
        enforceFormat = Some(StandardJWTTokenFormat.Audience),
        secret = privilegedAudJwtSecret.unwrap,
      )
    )
  )

  private val fallbackToken = CantonAdminToken.create(new SymbolicPureCrypto())

  private val privilegedScpJwtSecret = NonEmptyString.tryCreate(UUID.randomUUID().toString)
  private val privilegedAudJwtSecret = NonEmptyString.tryCreate(UUID.randomUUID().toString)
  private val scopeJwtSecret = NonEmptyString.tryCreate(UUID.randomUUID().toString)

  override val defaultScope: String = ExpectedScope
  private val privilegedScope: String = "Privileged-Scope"
  private val privilegedAudience: String = "Privileged-Audience"
  // This user does not exist in the user management
  val privilegedEphemeralUser = "PrivilegedUser"

  case class Tokens(
      user: StandardJWTPayload,
      admin: StandardJWTPayload,
      additionalDiscriminator: StandardJWTPayload,
      noDiscriminator: StandardJWTPayload,
      wrongDiscriminator: StandardJWTPayload,
      mixedDiscriminators: StandardJWTPayload,
      expired: StandardJWTPayload,
      unknownUser: StandardJWTPayload,
  )

  val scopeBaseToken: StandardJWTPayload = StandardJWTPayload(
    issuer = None,
    participantId = None,
    userId = participantAdmin,
    exp = Some(Instant.now().plusNanos(Duration.ofMinutes(5).toNanos)),
    format = StandardJWTTokenFormat.Scope,
    audiences = List.empty,
    scope = Some(defaultScope),
  )
  val scope: Tokens = Tokens(
    user = scopeBaseToken.copy(userId = randomPartyActUser),
    admin = scopeBaseToken,
    additionalDiscriminator = scopeBaseToken.copy(scope = Some(s"$defaultScope additionalScope")),
    noDiscriminator = scopeBaseToken.copy(scope = None),
    wrongDiscriminator = scopeBaseToken.copy(scope = Some("scope1 scope2")),
    mixedDiscriminators = scopeBaseToken
      .copy(audiences = List(ExpectedAudience), scope = Some(s"$privilegedScope $ExpectedScope")),
    expired = scopeBaseToken.copy(exp = Some(Instant.now().plusNanos(Duration.ofDays(-1).toNanos))),
    unknownUser = scopeBaseToken.copy(userId = "unknown_user"),
  )

  val audienceBaseToken: StandardJWTPayload = StandardJWTPayload(
    issuer = None,
    participantId = None,
    userId = participantAdmin,
    exp = Some(Instant.now().plusNanos(Duration.ofMinutes(5).toNanos)),
    format = StandardJWTTokenFormat.Audience,
    audiences = List(ExpectedAudience),
    scope = None,
  )
  val audience: Tokens = Tokens(
    user = audienceBaseToken.copy(userId = randomPartyActUser),
    admin = audienceBaseToken,
    additionalDiscriminator =
      audienceBaseToken.copy(audiences = List(ExpectedAudience, "additionalAud")),
    noDiscriminator = audienceBaseToken.copy(audiences = Nil),
    wrongDiscriminator = audienceBaseToken.copy(audiences = List("aud1", "aud2")),
    mixedDiscriminators = audienceBaseToken
      .copy(audiences = List(ExpectedAudience), scope = Some(s"$privilegedScope $ExpectedScope")),
    expired =
      audienceBaseToken.copy(exp = Some(Instant.now().plusNanos(Duration.ofDays(-1).toNanos))),
    unknownUser = audienceBaseToken.copy(userId = "unknown_user"),
  )

  val privilegedScpBaseToken: StandardJWTPayload = StandardJWTPayload(
    issuer = None,
    participantId = None,
    userId = privilegedEphemeralUser,
    exp = Some(Instant.now().plusNanos(Duration.ofMinutes(5).toNanos)),
    format = StandardJWTTokenFormat.Scope,
    audiences = List.empty,
    scope = Some(privilegedScope),
  )
  val privilegedScp: Tokens = Tokens(
    user = privilegedScpBaseToken,
    admin =
      privilegedScpBaseToken, // there is no distinction between party and admin users for privilegedScp tokens
    additionalDiscriminator =
      privilegedScpBaseToken.copy(scope = Some(s"$privilegedScope additionalScope")),
    noDiscriminator = privilegedScpBaseToken.copy(scope = None),
    wrongDiscriminator = privilegedScpBaseToken.copy(scope = Some("scope1 scope2")),
    mixedDiscriminators = privilegedScpBaseToken
      .copy(audiences = List(ExpectedAudience), scope = Some(s"$ExpectedScope $privilegedScope")),
    expired =
      privilegedScpBaseToken.copy(exp = Some(Instant.now().plusNanos(Duration.ofDays(-1).toNanos))),
    unknownUser = privilegedScpBaseToken.copy(userId = "unknown_user"),
  )

  val privilegedAudBaseToken: StandardJWTPayload = StandardJWTPayload(
    issuer = None,
    participantId = None,
    userId = privilegedEphemeralUser,
    exp = Some(Instant.now().plusNanos(Duration.ofMinutes(5).toNanos)),
    format = StandardJWTTokenFormat.Audience,
    audiences = List(privilegedAudience),
    scope = None,
  )
  val privilegedAud: Tokens = Tokens(
    user = privilegedAudBaseToken,
    admin =
      privilegedAudBaseToken, // there is no distinction between party and admin users for privilegedAud tokens
    additionalDiscriminator =
      privilegedAudBaseToken.copy(audiences = List(privilegedAudience, "audience1")),
    noDiscriminator = privilegedAudBaseToken.copy(audiences = List.empty),
    wrongDiscriminator = privilegedAudBaseToken.copy(audiences = List("audience1", "audience2")),
    mixedDiscriminators = privilegedAudBaseToken
      .copy(audiences = List(ExpectedAudience, privilegedAudience), scope = Some(ExpectedScope)),
    expired =
      privilegedAudBaseToken.copy(exp = Some(Instant.now().plusNanos(Duration.ofDays(-1).toNanos))),
    unknownUser = privilegedAudBaseToken.copy(userId = "unknown_user"),
  )

  serviceCallName should {
    "allow unauthenticated access to /v2/version" in httpTestFixture { fixture =>
      fixture.getRequestString(Uri.Path("/v2/version"), Nil).map { case (status, _) =>
        status should be(StatusCodes.OK)
      }
    }

    "allow access to an endpoint requiring admin rights with fall-back authorization" taggedAs securityAsset
      .setHappyCase(
        "Ledger API client can make a call with a canton admin token"
      ) in httpTestFixture { fixture =>
      expect(StatusCodes.OK) {
        serviceCall(fixture, ServiceCallContext(token = Some(fallbackToken.secret)))
      }
    }

    "allow access to an endpoint requiring admin rights with admin token" taggedAs securityAsset
      .setHappyCase(
        "Ledger API client can make a call requiring admin rights with an admin token"
      ) in httpTestFixture { fixture =>
      loggerFactory.suppress(AuthServiceJWTSuppressionRule) {
        for {
          _ <- expect(StatusCodes.OK)(
            serviceCall(fixture, toScopeContext(scope.admin))
          )
          _ <- expect(StatusCodes.OK)(
            serviceCall(fixture, toAudienceContext(audience.admin))
          )
          _ <- expect(StatusCodes.OK)(
            serviceCall(fixture, toPrivilegedScpContext(privilegedScp.admin))
          )
          _ <- expect(StatusCodes.OK)(
            serviceCall(fixture, toPrivilegedAudContext(privilegedAud.admin))
          )
        } yield ()
      }
    }

    "deny access to an endpoint requiring party rights with admin token" taggedAs securityAsset
      .setAttack(
        attackPermissionDenied(threat =
          "Ledger API client cannot make a call requiring party rights with an admin token"
        )
      ) in httpTestFixture { fixture =>
      implicit val env = provideEnvironment
      loggerFactory.suppress(AuthServiceJWTSuppressionRule) {
        for {
          _ <- expect(StatusCodes.Forbidden)(
            partyCall(fixture, toScopeContext(scope.admin))
          )
          _ <- expect(StatusCodes.Forbidden)(
            partyCall(fixture, toAudienceContext(audience.admin))
          )
          _ <- expect(StatusCodes.Forbidden)(
            partyCall(fixture, toPrivilegedScpContext(privilegedScp.admin))
          )
          _ <- expect(StatusCodes.Forbidden)(
            partyCall(fixture, toPrivilegedAudContext(privilegedAud.admin))
          )
        } yield ()
      }
    }

    "deny access to an endpoint requiring admin rights with user token" taggedAs securityAsset
      .setAttack(
        attackPermissionDenied(threat =
          "Ledger API client cannot make a call requiring admin rights with a user token"
        )
      ) in httpTestFixture { fixture =>
      loggerFactory.suppress(AuthServiceJWTSuppressionRule) {
        for {
          _ <- expect(StatusCodes.Forbidden)(
            serviceCall(fixture, toScopeContext(scope.user))
          )
          _ <- expect(StatusCodes.Forbidden)(
            serviceCall(fixture, toAudienceContext(audience.user))
          )
        } yield ()
      }
    // There is no concept of user token for privilegedScp and privilegedAud jwt
    }

    "allow access to an endpoint requiring party rights with user token" taggedAs securityAsset
      .setHappyCase(
        "Ledger API client can make a call requiring party rights with a user token"
      ) in httpTestFixture { fixture =>
      implicit val env = provideEnvironment
      loggerFactory.suppress(AuthServiceJWTSuppressionRule) {
        for {
          _ <- expect(StatusCodes.OK)(
            partyCall(fixture, toScopeContext(scope.user))
          )
          _ <- expect(StatusCodes.OK)(
            partyCall(fixture, toAudienceContext(audience.user))
          )
        } yield ()
        // There is no concept of user token for privilegedScp and privilegedAud jwt
      }
    }

    "allow access to an endpoint with a token with additional audiences/scopes" taggedAs securityAsset
      .setHappyCase(
        "Ledger API client can make a call with a token containing additional audiences/scopes"
      ) in httpTestFixture { fixture =>
//      import env
      loggerFactory.suppress(AuthServiceJWTSuppressionRule) {
        for {
          _ <- expect(StatusCodes.OK)(
            serviceCall(fixture, toScopeContext(scope.additionalDiscriminator))
          )
          _ <- expect(StatusCodes.OK)(
            serviceCall(fixture, toAudienceContext(audience.additionalDiscriminator))
          )
          _ <- expect(StatusCodes.OK)(
            serviceCall(fixture, toPrivilegedScpContext(privilegedScp.additionalDiscriminator))
          )
          _ <- expect(StatusCodes.OK)(
            serviceCall(fixture, toPrivilegedAudContext(privilegedAud.additionalDiscriminator))
          )
        } yield ()
      }
    }

    "allow websocket access with a valid token in the JWT cookie" taggedAs securityAsset
      .setHappyCase(
        "Browser client can authenticate a websocket connection with the JWT cookie"
      ) in httpTestFixture { fixture =>
      implicit val env = provideEnvironment
      val userContext = toScopeContext(scope.user)
      val token = userContext.token.getOrElse(fail("expected a token"))
      for {
        // create a contract so that the active contracts stream is not empty
        _ <- expect(StatusCodes.OK)(partyCall(fixture, userContext))
        message <- firstWebsocketMessage(
          websocketWithCookieAuth(
            fixture.uri.withPath(websocketPath),
            Jwt(token),
            origin = Some(allowedOriginHeader),
          ),
          activeContractsRequest(getPartyId(randomParty)),
        )
      } yield inside(decode[JsGetActiveContractsResponse](message).value.contractEntry) {
        case _: JsActiveContract => succeed
      }
    }

    "deny websocket access without a token or with an invalid token in the JWT cookie" taggedAs securityAsset
      .setAttack(
        attackUnauthenticated(threat =
          "Ledger API client cannot open a websocket stream without a valid token in the header, subprotocol or cookie"
        )
      ) in httpTestFixture { fixture =>
      loggerFactory.suppress(AuthServiceJWTSuppressionRule) {
        val wsUri = fixture.uri.withPath(websocketPath)
        val expiredToken =
          toScopeContext(scope.expired).token.getOrElse(fail("expected a token"))
        for {
          _ <- expect(StatusCodes.Unauthorized)(
            websocketHandshakeStatus(
              websocketFlow(WebSocketRequest(wsUri, subprotocol = Some(HttpTestFuns.wsProtocol)))
            )
          )
          _ <- expect(StatusCodes.Unauthorized)(
            websocketHandshakeStatus(
              websocketWithCookieAuth(wsUri, Jwt(expiredToken), origin = Some(allowedOriginHeader))
            )
          )
        } yield ()
      }
    }

    "deny websocket cookie authentication from a non-allowed origin" taggedAs securityAsset
      .setAttack(
        attackUnauthenticated(threat =
          "A web site not in the allowed origins cannot hijack a websocket with the JWT cookie of the browser"
        )
      ) in httpTestFixture { fixture =>
      val wsUri = fixture.uri.withPath(websocketPath)
      val token = toScopeContext(scope.user).token.getOrElse(fail("expected a token"))
      val evilOrigin = Origin(HttpOrigin("https://evil.example.com"))
      def handshakeWithOrigin(origin: Option[Origin]) =
        websocketHandshakeStatus(websocketWithCookieAuth(wsUri, Jwt(token), origin))
      def rejectedWith(reason: String)(entry: LogEntry) =
        entry.shouldBeCantonError(
          JsonApiErrors.CookieAuthOriginNotAllowed,
          _ should include(reason),
        )
      // Every rejected handshake is logged as a warning on the participant; assert them so that
      // they do not leak into the test output.
      loggerFactory.assertLogs(CookieAuthOriginSuppressionRule)(
        for {
          _ <- expect(StatusCodes.Forbidden)(handshakeWithOrigin(Some(evilOrigin)))
          // `Origin(Nil)` renders as the opaque `Origin: null`
          _ <- expect(StatusCodes.Forbidden)(handshakeWithOrigin(Some(Origin(Nil))))
          _ <- expect(StatusCodes.Forbidden)(handshakeWithOrigin(None))
          // the check applies to the cookie only: the same origin may still use the subprotocol
          _ <- expect(StatusCodes.SwitchingProtocols)(
            websocketHandshakeStatus(
              websocketFlow(
                WebSocketRequest(
                  wsUri,
                  extraHeaders = List(evilOrigin),
                  subprotocol = validSubprotocol(Jwt(token)),
                )
              )
            )
          )
        } yield (),
        rejectedWith("Origin 'https://evil.example.com' is not an allowed origin"),
        rejectedWith("the opaque 'null' Origin is not allowed"),
        rejectedWith("the Origin header is missing"),
      )
    }

    "ignore the JWT cookie on non-websocket endpoints" taggedAs securityAsset
      .setAttack(
        attackUnauthenticated(threat =
          "Ledger API client cannot authenticate a plain HTTP call with the JWT cookie"
        )
      ) in httpTestFixture { fixture =>
      loggerFactory.suppress(AuthServiceJWTSuppressionRule) {
        val token = toScopeContext(scope.admin).token.getOrElse(fail("expected a token"))
        for {
          // the same token is accepted in the Authorization header
          _ <- expect(StatusCodes.OK)(serviceCall(fixture, toScopeContext(scope.admin)))
          _ <- expect(StatusCodes.Unauthorized)(
            fixture.getRequestString(Uri.Path("/v2/parties"), List(jwtCookie(token))).map(_._1)
          )
        } yield ()
      }
    }

    "deny access to an endpoint with a token without audience/scope" taggedAs securityAsset
      .setAttack(
        attackUnauthenticated(threat =
          "Ledger API client cannot make a call with a token with no intended audience/scope"
        )
      ) in httpTestFixture { fixture =>
      loggerFactory.suppress(AuthServiceJWTSuppressionRule) {
        for {
          _ <- expect(StatusCodes.Unauthorized)(
            serviceCall(fixture, toScopeContext(scope.noDiscriminator))
          )
          _ <- expect(StatusCodes.Unauthorized)(
            serviceCall(fixture, toAudienceContext(audience.noDiscriminator))
          )
          _ <- expect(StatusCodes.Unauthorized)(
            serviceCall(fixture, toPrivilegedScpContext(privilegedScp.noDiscriminator))
          )
          _ <- expect(StatusCodes.Unauthorized)(
            serviceCall(fixture, toPrivilegedAudContext(privilegedAud.noDiscriminator))
          )
        } yield ()
      }
    }

    "deny access to an endpoint with a token with wrong intended audience/scope" taggedAs securityAsset
      .setAttack(
        attackUnauthenticated(threat =
          "Ledger API client cannot make a call with a token with wrong intended audience/scope"
        )
      ) in httpTestFixture { fixture =>
      loggerFactory.suppress(AuthServiceJWTSuppressionRule) {
        for {
          _ <- expect(StatusCodes.Unauthorized)(
            serviceCall(fixture, toScopeContext(scope.wrongDiscriminator))
          )
          _ <- expect(StatusCodes.Unauthorized)(
            serviceCall(fixture, toAudienceContext(audience.wrongDiscriminator))
          )
          _ <- expect(StatusCodes.Unauthorized)(
            serviceCall(fixture, toPrivilegedScpContext(privilegedScp.wrongDiscriminator))
          )
          _ <- expect(StatusCodes.Unauthorized)(
            serviceCall(fixture, toPrivilegedAudContext(privilegedAud.wrongDiscriminator))
          )
        } yield ()
      }
    }

    "allow access to an endpoint with a token that mixes expected audiences/scopes" taggedAs securityAsset
      .setHappyCase(
        "Ledger API client can make a call with a token with multiple expected audiences/scopes"
      ) in httpTestFixture { fixture =>
      loggerFactory.suppress(AuthServiceJWTSuppressionRule) {
        for {
          _ <- expect(StatusCodes.OK)(
            serviceCall(fixture, toScopeContext(scope.mixedDiscriminators))
          )
          _ <- expect(StatusCodes.OK)(
            serviceCall(fixture, toAudienceContext(audience.mixedDiscriminators))
          )
          _ <- expect(StatusCodes.OK)(
            serviceCall(fixture, toPrivilegedScpContext(privilegedScp.mixedDiscriminators))
          )
          _ <- expect(StatusCodes.OK)(
            serviceCall(fixture, toPrivilegedAudContext(privilegedAud.mixedDiscriminators))
          )
        } yield ()
      }
    }

    "deny access to an endpoint with an expired token" taggedAs adminSecurityAsset.setAttack(
      attackUnauthenticated(threat = "Present an expired token")
    ) in httpTestFixture { fixture =>
      loggerFactory.suppress(AuthServiceJWTSuppressionRule) {

        for {
          _ <- expect(StatusCodes.Unauthorized)(serviceCall(fixture, toScopeContext(scope.expired)))
          _ <- expect(StatusCodes.Unauthorized)(
            serviceCall(fixture, toAudienceContext(audience.expired))
          )
          _ <- expect(StatusCodes.Unauthorized)(
            serviceCall(fixture, toPrivilegedScpContext(privilegedScp.expired))
          )
          _ <- expect(StatusCodes.Unauthorized)(
            serviceCall(fixture, toPrivilegedAudContext(privilegedAud.expired))
          )
        } yield ()
      }
    }

    "deny access to an endpoint with an token for an unknown user" taggedAs adminSecurityAsset
      .setAttack(
        attackUnauthenticated(threat = "Present a token for unknown user")
      ) in httpTestFixture { fixture =>
      loggerFactory.suppress(AuthServiceJWTSuppressionRule || AuthInterceptorSuppressionRule) {
        for {
          _ <- expect(StatusCodes.Unauthorized)(
            serviceCallWithResult(fixture, toScopeContext(scope.unknownUser)).map {
              case (code, result) =>
                io.circe.parser
                  .decode[JsCantonError](result)
                  .value
                  .context(JsCantonError.ledgerApiErrorContext) should be(
                  JsCantonError.tokenProblemError._2
                )
                code
            }
          )
          _ <- expect(StatusCodes.Unauthorized)(
            serviceCall(fixture, toAudienceContext(audience.unknownUser))
          )
        } yield ()
        // There is no concept of user token for privilegedScp and privilegedAud jwt
      }
    }

    "deny unauthenticated access" taggedAs securityAsset.setAttack(
      attackUnauthenticated(threat = "Do not present token")
    ) in httpTestFixture { fixture =>
      expect(StatusCodes.BadRequest)(
        serviceCall(fixture, noToken)
      )
    }

    "allow access to the health endpoints without a token" taggedAs securityAsset
      .setHappyCase(
        "Health probes can check the JSON API without a token"
      ) in httpTestFixture { fixture =>
      for {
        livez <- fixture.getRequestString(Uri.Path("/livez"), headers = Nil)
        readyz <- fixture.getRequestString(Uri.Path("/readyz"), headers = Nil)
      } yield {
        livez._1 shouldBe StatusCodes.OK
        readyz._1 shouldBe StatusCodes.OK
        readyz._2 should include("readyz check passed")
      }
    }

    "reject invalid tokens before serving the request" taggedAs securityAsset
      .setAttack(
        attackUnauthenticated(threat =
          "Ledger API client cannot make the JSON API process a request with an invalid token"
        )
      ) in httpTestFixture { fixture =>
      // Some calls that we know will fail validation in the JsonApi layer, before calling gRPC.
      // By checking that we get a 401 for these (rather than e.g. a 400) we confirm that they
      // were immediately rejected.
      val calls: Seq[(String, String => Future[StatusCode])] = Seq(
        "update a user" -> { token =>
          fixture
            .jsonRequest(
              HttpMethods.PATCH,
              Uri.Path("/v2/users/user-in-path"),
              Some(
                // The user in the body does not match the user in the path
                user_management_service
                  .UpdateUserRequest(
                    user = Some(
                      user_management_service.User(
                        id = "user-in-body",
                        primaryParty = "",
                        isDeactivated = false,
                        metadata = None,
                        identityProviderId = "",
                        primaryPartyAuthentication = false,
                      )
                    ),
                    updateMask = None,
                  )
                  .asJson
              ),
              HttpServiceTestFixture.authorizationHeader(Jwt(token)),
            )
            .map(_._1)
        },
        "submit and wait for commands" -> { token =>
          postJsonRequest(
            uri = fixture.uri.withPath(Uri.Path("/v2/commands/submit-and-wait")),
            json = Circe
              .parse(
                // The create arguments do not match the template, and transcode should reject it
                JsCommands(
                  commands = Seq(
                    JsCommand.CreateCommand(
                      templateId = templateIds.dummy,
                      createArguments =
                        io.circe.parser.parse("""{"unexpectedField":"value"}""").value,
                    )
                  ),
                  commandId = s"$serviceCallName-${UUID.randomUUID}",
                  actAs = Seq("party"),
                  userId = None,
                ).asJson.noSpaces
              )
              .fold(err => fail(s"$err"), identity),
            headers = HttpServiceTestFixture.authorizationHeader(Jwt(token)),
          ).map(_._1)
        },
        "opening a websocket" -> { token =>
          // Here we check that we get 401 instead of a websocket upgrade (101)
          val wsUri = fixture.uri.withPath(websocketPath)
          websocketHandshakeStatus(
            websocketFlow(WebSocketRequest(wsUri, subprotocol = validSubprotocol(Jwt(token))))
          )
        },
      )

      // Construct a number of invalid tokens, they should all result in 401s
      val unknownSecret = UUID.randomUUID().toString
      def withUnknownSecret(payload: AuthServiceJWTPayload, format: StandardJWTTokenFormat) =
        toHeader(payload = payload, secret = unknownSecret, enforceFormat = Some(format))
      val invalidTokens = Seq(
        "scope token with invalid signature" ->
          withUnknownSecret(scope.admin, StandardJWTTokenFormat.Scope),
        "audience token with invalid signature" ->
          withUnknownSecret(audience.admin, StandardJWTTokenFormat.Audience),
        "privileged scope token with invalid signature" ->
          withUnknownSecret(privilegedScp.admin, StandardJWTTokenFormat.Scope),
        "privileged audience token with invalid signature" ->
          withUnknownSecret(privilegedAud.admin, StandardJWTTokenFormat.Audience),
        "party token with invalid signature" -> toHeader(
          payload = PartyJWTPayload(
            synchronizerId = "synchronizer::id",
            partyId = "party::id",
            userId = participantAdmin,
            participantId = "participant::id",
            exp = Some(Instant.now().plusNanos(Duration.ofMinutes(5).toNanos)),
            scope = Some(defaultScope),
          ),
          secret = unknownSecret,
        ),
        "token from an unknown issuer" -> withUnknownSecret(
          audience.admin.copy(issuer = Some("https://unknown-issuer.example.com")),
          StandardJWTTokenFormat.Audience,
        ),
        "token from an unknown user" -> toHeader(
          scope.unknownUser,
          secret = scopeJwtSecret.unwrap,
          enforceFormat = Some(StandardJWTTokenFormat.Scope),
        ),
        "expired token" -> toHeader(
          scope.expired,
          enforceFormat = Some(StandardJWTTokenFormat.Scope),
        ),
        "invalid canton admin token" -> UUID.randomUUID().toString,
        "malformed token" -> "not-a-jwt",
        "malformed three-part token" -> "aaaa.bbbb.cccc",
      )

      val combinations = for {
        (callDescription, call) <- calls
        (tokenDescription, token) <- invalidTokens
      } yield (s"$callDescription with $tokenDescription", call, token)
      loggerFactory.suppress(AuthServiceJWTSuppressionRule || AuthInterceptorSuppressionRule) {
        MonadUtil
          .sequentialTraverse(combinations) { case (description, call, token) =>
            call(token).map((description, _))
          }
          .map { results =>
            forEvery(results) { case (description, code) =>
              withClue(description) {
                code shouldBe StatusCodes.Unauthorized
              }
            }
          }
      }
    }
  }

  //  plugin to override the configuration and use authorization with audience and with scope
  case class AudienceAndScopeOverrideConfig(
      protected val loggerFactory: NamedLoggerFactory
  ) extends EnvironmentSetupPlugin {
    override def beforeEnvironmentCreated(config: CantonConfig): CantonConfig =
      ConfigTransforms.updateParticipantConfig("participant1") {
        _.focus(_.ledgerApi.authServices)
          .replace(
            Seq(
              AuthServiceConfig
                .UnsafeJwtHmac256(
                  secret = jwtSecret,
                  targetAudience = Some(ExpectedAudience),
                  targetScope = None,
                ),
              AuthServiceConfig
                .UnsafeJwtHmac256(
                  secret = scopeJwtSecret,
                  targetAudience = None,
                  targetScope = Some(ExpectedScope),
                ),
              AuthServiceConfig
                .UnsafeJwtHmac256(
                  secret = privilegedScpJwtSecret,
                  targetAudience = None,
                  targetScope = Some(privilegedScope),
                  privileged = true,
                  accessLevel = AccessLevel.Admin,
                ),
              AuthServiceConfig
                .UnsafeJwtHmac256(
                  secret = privilegedAudJwtSecret,
                  targetAudience = Some(privilegedAudience),
                  targetScope = None,
                  privileged = true,
                  accessLevel = AccessLevel.Admin,
                ),
            )
          )
          .focus(_.ledgerApi.adminTokenConfig.fixedAdminToken)
          .replace(Some(fallbackToken.secret))
          .focus(_.ledgerApi.adminTokenConfig.adminClaim)
          .replace(true)
      }(config)
  }
}
