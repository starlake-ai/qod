package ai.starlake.quack.ondemand.api

import java.util.Locale
import scala.util.control.NonFatal
import scala.util.{Failure, Success, Try}
import ai.starlake.quack.edge.auth.{
  AuthFailure,
  AuthScope,
  AuthenticatedProfile,
  AuthenticationService,
  DatabaseAuthenticator,
  DriverHandoff,
  IdentityNaming,
  OidcScope,
  OidcSsoError,
  OidcSsoService,
  SqlTokenOidcService
}
import ai.starlake.quack.mcp.oauth.{AuthorizeError, McpOAuthCookie, McpOAuthPages, McpOAuthSignIn}
import ai.starlake.quack.ondemand.auth.{
  AccountStanding,
  GrantsLookup,
  LoginRealm,
  ManagementAuthMode,
  ManagementAuthModeResolver,
  ManagementIdentitySource,
  PatMaximum,
  PatNotice,
  PatNotices,
  SessionScope
}
import ai.starlake.quack.ondemand.state.{UserGrant, UserStore}
import ai.starlake.quack.ondemand.telemetry.{AuditActions, AuditRateLimiter, AuditRecorder}
import ai.starlake.quack.spi.{ManagerEvent, ManagerEventSink}
import cats.effect.IO
import com.typesafe.scalalogging.LazyLogging
import sttp.model.StatusCode
import sttp.model.headers.{Cookie, CookieValueWithMeta}

/** What the chosen login entry point requires of the authenticated principal.
  *
  *   - `System`: the caller did not specify a tenant. Any admin (superuser or tenant-admin) is
  *     accepted, and so is a platform staff principal (a tenant-less `staff` row holding no admin
  *     grant, issue #274); the resulting session reflects exactly the grants the principal holds.
  *   - `SystemStrict`: a superuser or a platform staff principal only. Used by the OIDC bare `/ui/`
  *     (system IdP) login. A non-superuser tenant-admin must sign in through their tenant scope
  *     instead, whether or not it also holds a staff row.
  *   - `Tenant(id)`: the caller presented a tenant. Whatever proved the identity, the grants of
  *     such a login are that tenant's `qodstate_user` rows alone (`LoginRealm.Tenant`): the row the
  *     database authenticator verified, or the realm's row lookup when an identity provider proved
  *     the identity (the tenant's SSO callback, the manager-wide password grant). It never binds a
  *     superuser row, so the principal must hold a row on that specific tenant: its admin, or any
  *     other user of it (profile-only session).
  */
enum RequiredScope:
  case System
  case SystemStrict
  case Tenant(id: String)

/** REST endpoints driving the UI's login lifecycle.
  *
  * Authentication (who you are) goes through `AuthenticationService.authenticateBasic`.
  * Authorization (what you may do) is never an identity provider's claim: it is read from
  * `qodstate_user` rows, one of two ways. The login's mode, which `ManagementAuthModeResolver`
  * resolves per scope (the system scope, with no tenant, follows `identitySource`; a tenant follows
  * its own `authProvider`), and who proved the identity pick it:
  *   - `Db`, with a profile the database authenticator produced: the profile IS the grant, the one
  *     `(tenant, username)` row whose password it verified. Single-tenant or superuser.
  *   - every other profile, which only proves who the user is: an SSO callback, a password login
  *     answered by the manager-wide Keycloak or Azure password grant, and under
  *     `identitySource=oidc` every system login (the database authenticator's too). The IdP's
  *     `role` and any tenant claim are discarded; `grantsForIdentity` is consulted with the
  *     profile's username (the JWT's `preferred_username`, else its `email` claim, else its
  *     subject; a name that came from the email claim binds a row only when the IdP marks the
  *     address verified; the `email` also as fallback for an SSO token whose IdP marks it verified,
  *     never for a password login), in the realm the login was verified in: a tenant login reads
  *     only that tenant's rows, the system login the rows of every realm
  *     ([[ai.starlake.quack.ondemand.auth.LoginRealm LoginRealm]]).
  *
  * Either way the grants collapse to a
  * [[ai.starlake.quack.ondemand.auth.SessionScope SessionScope]] carrying `superuser` and
  * `manageableTenants`. Empty grants => `403 not_provisioned`; on the row-lookup path that includes
  * an identity with no row in the requested tenant, whatever rows it holds elsewhere (a tenant
  * login reads that tenant's rows only). A principal with no admin grant is refused `403
  * admin_required` on the system login. Logging into a tenant it holds a row on, by password or
  * through the tenant's SSO, it gets a non-admin, profile-only session instead
  * (`LoginResponse.admin = false`), named by the row that matched; a database-authenticated one
  * holding no row on that tenant is refused `403 admin_required`.
  *
  * A password login naming a tenant whose sign-in mode is OIDC answers `400 sso_required` before
  * any password check: such a tenant signs in through its identity provider only.
  *
  * Transport: on successful login the handler sets a `qod_session` cookie carrying the same JWT
  * returned in `LoginResponse.token`. The browser auto-attaches the cookie on subsequent `/api/...`
  * calls; CLI callers stay on the X-API-Key header path. Logout always clears the cookie and
  * (process-locally) marks the jti revoked until its natural exp.
  */
final class AuthHandlers(
    authService: AuthenticationService,
    tokens: SessionTokenStore,
    identitySource: ManagementIdentitySource,
    grantsForIdentity: GrantsLookup,
    /** Whether a tenant is disabled: a login whose every tenant is disabled is refused `403
      * tenant_disabled`. No default, so no wiring can let a disabled tenant's users sign in.
      */
    tenantDisabled: String => Boolean,
    cookieSecureOverride: Option[Boolean] = None,
    cookiePath: String = "/api",
    authModeResolver: ManagementAuthModeResolver =
      new ManagementAuthModeResolver(_ => None, ManagementAuthMode.Db),
    /** Resolves a login form's tenant, its id in any letter case, to the id stored in
      * `qodstate_user.tenant`, which is what the authenticator's tenant-scoped query matches on.
      * Returns `None` for an unknown value so the caller can pass it through verbatim and let auth
      * fail cleanly. Defaults to a no-op (the exact id) for callers that don't wire a registry
      * (e.g. unit tests).
      */
    resolveTenant: String => Option[String] = _ => None,
    /** OIDC SSO service behind `oidcStart` / `oidcCallback` / `oidcLogout`. Main always wires one
      * (`ManagementAuthWiring`), under either `identitySource`: a tenant's SSO follows its own
      * `authProvider`; the System scope answers `oidc_not_configured` unless `identitySource=oidc`
      * and the manager-wide client is set. `None` (tests, callers that wire no SSO) answers
      * `404 auth_mode_disabled`.
      */
    oidc: Option[OidcSsoService] = None,
    /** Optional data-plane SQL-token service backing the `/api/auth/sql-token` routes. `None` when
      * no edge OIDC provider is configured; the handlers gate on `.enabled`.
      */
    sqlToken: Option[SqlTokenOidcService] = None,
    /** Audit recorder for auth events (login, logout, revoke). Defaults to noop so callers that
      * don't wire telemetry (tests, legacy code) are unaffected.
      */
    audit: AuditRecorder = AuditRecorder.noop,
    /** SPI module event sink. Defaults to noop so callers that don't wire module telemetry (tests,
      * legacy code) are unaffected.
      */
    events: ManagerEventSink = ManagerEventSink.noop,
    /** Backing store for the pre-session change-password endpoint. `None` (tests, callers that
      * don't wire Postgres) makes the endpoint answer 503 auth_disabled.
      */
    changePasswordStore: Option[ai.starlake.quack.ondemand.state.UserStore] = None,
    /** Single-use ticket store backing the Starlake SSO handoff (`ssoTicket` / `ssoRedeem`).
      * Defaults to a fresh in-process store so callers that don't explicitly wire one (tests,
      * legacy code) still get working -- if unreachable -- endpoints.
      */
    ssoTickets: SsoTicketStore = new SsoTicketStore(),
    /** Best-effort Starlake logout callback. Defaults to a no-op so callers that don't wire the
      * integration (tests, legacy code, `slIntegrationOn == false`) fire nothing; Main selects
      * [[HttpStarlakeNotifier]] only when the Starlake SSO integration is on.
      */
    starlakeNotifier: StarlakeNotifier = NoopStarlakeNotifier,
    /** The synthetic session of a personal access token (`PatAuthenticator.sessionOf`), which
      * [[whoami]] answers for when no session JWT matches. Required, so the manager's wiring cannot
      * silently drop it; a caller that wires no PAT store passes `_ => None` and answers whoami for
      * session JWTs only.
      */
    patSessionOf: String => Option[SessionTokenStore.Session],
    /** One audit row per key per interval for a refusal any caller can make without a credential: a
      * denied SSO redeem ([[ssoRedeem]]) and a password login into a tenant that signs in through
      * its identity provider ([[login]]). Each is keyed on something the manager knows (one fixed
      * key, a tenant id), never on text the sender chooses.
      */
    publicDenialAudit: AuditRateLimiter = new AuditRateLimiter(),
    /** The live check of a session token's session (`CredentialScopes.live`), for [[whoami]],
      * [[refresh]] and [[ssoTicket]]: None once its account changed, answered as a revoked session;
      * a staff session with its row's current platform permissions (issue #274). It throws when the
      * control plane cannot be read. No default, so no wiring can skip it.
      */
    liveSession: SessionTokenStore.Session => Option[SessionTokenStore.Session],
    /** Binds a login's session to the account rows its rights come from. No default either. */
    standing: AccountStanding,
    /** The owner's maximum token lifetime, by tenant and user name (`PatStore.ownerMaximum`), for
      * [[whoami]]. Display only, so it has a default: creation enforces the maximum itself.
      */
    patMaximumFor: (Option[String], String) => Option[PatMaximum] = (_, _) => None,
    /** The caller's token warnings, by tenant and user name (`PatNotices.of` over the caller's
      * tokens), for [[whoami]]. Display only, so it has a default.
      */
    patNoticesFor: (Option[String], String) => PatNotices = (_, _) => PatNotices.Empty,
    /** Whether a tenant lets chat clients sign in to MCP with OAuth, for whoami's `mcpOAuth`; None
      * when the manager does not offer it. Display only: the authorization endpoint decides.
      */
    tenantMcpOAuth: String => Option[Boolean] = _ => None,
    /** The step after an MCP OAuth sign-in (issue #496): the OIDC callback hands a login started
      * from `/oauth/authorize` to it. None when MCP OAuth is off: such a callback then answers the
      * OAuth error page, and no session is minted either way. That page (`/oauth/error`) is mounted
      * only while MCP OAuth is on.
      */
    mcpSignIn: Option[McpOAuthSignIn] = None
) extends LazyLogging:

  type Out[A] = IO[Either[(StatusCode, ErrorResponse), A]]

  // sttp.model represents SameSite as Cookie.SameSite (sealed trait with
  // Lax / Strict / None case objects). Lax matches all top-level GETs but
  // blocks cross-origin POST/PUT/DELETE -- the right default for an admin
  // REST surface.
  private val sameSiteLax: Option[Cookie.SameSite] = Some(Cookie.SameSite.Lax)

  /** Decide whether the `qod_session` cookie should carry the `Secure` flag for this response. When
    * the operator has set an explicit override (env `QOD_SESSION_COOKIE_SECURE=true|false`) we
    * honor it unconditionally; otherwise we derive from the `X-Forwarded-Proto` header injected by
    * the TLS-terminating ingress, treating "no header" as plaintext HTTP. This lets `run-jar.sh` on
    * `http://localhost:20900` and a helm deploy behind a TLS ingress both work without an env var,
    * while still allowing operators to force-secure when they're behind a proxy that strips
    * `X-Forwarded-Proto`.
    */
  private def deriveSecure(forwardedProto: Option[String]): Boolean =
    cookieSecureOverride.getOrElse(
      forwardedProto.exists(_.equalsIgnoreCase("https"))
    )

  /** All qod cookies share the same hardened attributes (HttpOnly, SameSite=Lax, per-request Secure
    * derivation from X-Forwarded-Proto); only value, lifetime and path vary. The cookie NAME is
    * bound at the endpoint's setCookie output, so the two clear-variants stay distinct defs purely
    * for call-site readability. A `maxAge` of None makes a browser-session cookie, which the
    * browser drops when it closes.
    */
  private def cookie(
      value: String,
      maxAge: Option[Long],
      forwardedProto: Option[String],
      path: String = cookiePath
  ): CookieValueWithMeta =
    CookieValueWithMeta.unsafeApply(
      value = value,
      maxAge = maxAge,
      path = Some(path),
      domain = None,
      secure = deriveSecure(forwardedProto),
      httpOnly = true,
      sameSite = sameSiteLax,
      expires = None,
      otherDirectives = Map.empty
    )

  /** The session cookie: the browser's form of the session ([[SessionTokenStore.browserToken]]),
    * with no `Max-Age`, so closing the browser drops it, and the token itself ends after the idle
    * timeout unless the console renews it ([[refresh]]).
    */
  private def sessionCookie(
      browserToken: String,
      forwardedProto: Option[String]
  ): CookieValueWithMeta =
    cookie(browserToken, None, forwardedProto)

  private def clearCookie(forwardedProto: Option[String]): CookieValueWithMeta =
    cookie("", Some(0L), forwardedProto)

  /** Best-effort Starlake logout callback, started as a detached fiber so QoD's own logout never
    * blocks -- or fails -- on Starlake's availability. `starlakeNotifier` is
    * [[NoopStarlakeNotifier]] (a no-op) unless the Starlake SSO integration is on, so this only
    * ever reaches the network when `slIntegrationOn` is true. Failures are logged at warn and never
    * surfaced to the caller.
    */
  private def dispatchStarlakeLogout(tokenOpt: Option[String]): IO[Unit] =
    tokenOpt match
      case Some(raw) =>
        // Starlake holds the session's canonical token (ssoTicket hands that form), so the hash
        // names it, whichever form the logout presented.
        IO.blocking(
          starlakeNotifier.notifyLogout(StarlakeNotifier.sha256Hex(tokens.canonical(raw)))
        ).flatMap {
          case Left(err) => IO(logger.warn(s"starlake logout callback failed: $err"))
          case Right(_)  => IO.unit
        }.start
          .void
      case None => IO.unit

  private def stateCookie(value: String, forwardedProto: Option[String]): CookieValueWithMeta =
    cookie(value, Some(600L), forwardedProto)

  private def clearStateCookie(forwardedProto: Option[String]): CookieValueWithMeta =
    cookie("", Some(0L), forwardedProto)

  /** A tenant's SSO is served only while the tenant itself signs in through its IdP. A tenant
    * switched to `db` without clearing its auth config (or one whose sign-in is incomplete) keeps
    * no SSO, so the leftover issuer and client are not a way in.
    */
  private def tenantSsoEnabled(tenantId: String): Boolean =
    authModeResolver.modeFor(Some(tenantId)) == Right(ManagementAuthMode.Oidc)

  def oidcStart(
      tenant: Option[String],
      returnTo: Option[String],
      forwardedProto: Option[String] = None
  ): Out[(StatusCode, String, CookieValueWithMeta)] = IO.blocking {
    oidc match
      case None =>
        Left((StatusCode.NotFound, ErrorResponse("auth_mode_disabled", "SSO is not enabled")))
      case Some(svc) =>
        val scope = tenant.map(_.trim).filter(_.nonEmpty) match
          case Some(t) => OidcScope.Tenant(resolveTenant(t).getOrElse(t))
          case None    => OidcScope.System
        val allowed = scope match
          case OidcScope.System    => true
          case OidcScope.Tenant(t) => tenantSsoEnabled(t)
        if !allowed then
          Left(
            (
              StatusCode.BadRequest,
              ErrorResponse("oidc_not_configured", "OIDC start failed")
            )
          )
        else
          val seed = java.util.UUID.randomUUID().toString
          svc.startAuth(scope, returnTo.getOrElse("/ui/"), seed) match
            case Left(err) =>
              Left((StatusCode.BadRequest, ErrorResponse(err.code, "OIDC start failed")))
            case Right(req) =>
              Right(
                (
                  StatusCode.Found,
                  req.redirectLocation,
                  stateCookie(req.stateCookieValue, forwardedProto)
                )
              )
  }

  def oidcCallback(
      code: Option[String],
      state: Option[String],
      stateCookie: Option[String],
      forwardedProto: Option[String]
  ): IO[
    (
        StatusCode,
        String,
        Option[CookieValueWithMeta],
        CookieValueWithMeta,
        Option[CookieValueWithMeta]
    )
  ] = IO.blocking {
    oidc match
      case None =>
        (
          StatusCode.Found,
          "/ui/?error=auth_mode_disabled",
          Some(clearCookie(forwardedProto)),
          clearStateCookie(forwardedProto),
          None
        )
      case Some(svc) =>
        val now = System.currentTimeMillis()
        svc.completeAuth(
          code.getOrElse(""),
          state.getOrElse(""),
          stateCookie.getOrElse(""),
          now
        ) match
          case Left(err) =>
            // A failed login started for an MCP client goes where `mcpFailedLocation` says: back to
            // the client only after the identity provider's own failure (`IdpError`) and only for
            // a client the allow-list lists, else the OAuth error page. One started for a JDBC
            // driver goes to the driver. Either way the browser's console session is left as it
            // is.
            state.flatMap(svc.mcpRequestOf(_, now)) match
              case Some(blob) =>
                (
                  StatusCode.Found,
                  mcpFailedLocation(err, blob),
                  None,
                  clearStateCookie(forwardedProto),
                  None
                )
              case None =>
                state.flatMap(svc.handoffOf(_, now)) match
                  case Some(h) =>
                    (
                      StatusCode.Found,
                      DriverHandoff.errorLocation(h, err.code),
                      None,
                      clearStateCookie(forwardedProto),
                      None
                    )
                  case None =>
                    (
                      StatusCode.Found,
                      s"/ui/?error=${err.code}",
                      Some(clearCookie(forwardedProto)),
                      clearStateCookie(forwardedProto),
                      None
                    )
          case Right(result) if result.mcpRequest.isDefined =>
            // An MCP client's sign-in: the consent page next, with the qod_oauth cookie its
            // nonce binds; no console session. The tenant's mode is read again inside
            // afterIdp, which refuses a tenant that stopped signing in through its IdP.
            val blob = result.mcpRequest.get
            val next = (mcpSignIn, result.scope) match
              case (Some(si), OidcScope.Tenant(t)) => si.afterIdp(t, result.profile, blob)
              case (Some(si), OidcScope.System)    =>
                si.refused(blob, AuthorizeError.SignInNotConfigured)
              case (None, _) => McpOAuthSignIn.Next(McpUnavailable, None)
            val oauthCookie = for
              si    <- mcpSignIn
              nonce <- next.cookieNonce
            yield McpOAuthCookie.tapir(nonce, si.secureCookies)
            (StatusCode.Found, next.location, None, clearStateCookie(forwardedProto), oauthCookie)
          case Right(result) if result.handoff.isDefined =>
            // A JDBC driver's login: the validated id_token goes to the driver, encrypted to its
            // key, and no console session is minted. The Flight handshake makes its own checks
            // of the identity (provisioning, pool access) when the driver presents the token.
            val h        = result.handoff.get
            val location = result.scope match
              case OidcScope.Tenant(t) if tenantSsoEnabled(t) =>
                DriverHandoff.deliver(h, result.idToken)
              case _ => DriverHandoff.errorLocation(h, DriverHandoff.OidcNotConfigured)
            (StatusCode.Found, location, None, clearStateCookie(forwardedProto), None)
          case Right(result) if result.scope match
                case OidcScope.System    => false
                case OidcScope.Tenant(t) => !tenantSsoEnabled(t)
              =>
            (
              StatusCode.Found,
              "/ui/?error=oidc_not_configured",
              Some(clearCookie(forwardedProto)),
              clearStateCookie(forwardedProto),
              None
            )
          case Right(result) =>
            // mintSessionFor names a tenant-scope login's realm on the profile.
            val required = result.scope match
              case OidcScope.System    => RequiredScope.SystemStrict
              case OidcScope.Tenant(t) => RequiredScope.Tenant(t)
            mintSessionFor(
              result.profile,
              required,
              forwardedProto,
              ManagementAuthMode.Oidc,
              "oidc",
              lookupEmail = IdentityNaming.verifiedEmail(result.profile),
              before = None
            ) match
              case Left((_, err)) =>
                (
                  StatusCode.Found,
                  s"/ui/?error=${err.error}",
                  Some(clearCookie(forwardedProto)),
                  clearStateCookie(forwardedProto),
                  None
                )
              case Right((cookie, _)) =>
                (
                  StatusCode.Found,
                  result.returnTo,
                  Some(cookie),
                  clearStateCookie(forwardedProto),
                  None
                )
  }

  /** Where an MCP sign-in goes when MCP OAuth is not wired: the OAuth error page. */
  private val McpUnavailable = s"${McpOAuthPages.ErrorPath}?reason=unavailable"

  /** Where a failed callback of an MCP sign-in goes. Back to the client (`access_denied`) only
    * after [[OidcSsoError.IdpError]], which `completeAuth` answers once the state verified and its
    * cookie matched: the browser that started the sign-in came back from the identity provider (a
    * cancel there, its error, a failed exchange); and then only for a client the allow-list lists,
    * else the OAuth error page ([[McpOAuthSignIn.beforeConsent]]), since the provider can answer
    * with no click from the user. Any other failure, a missing or another state cookie among them
    * ([[OidcSsoError.InvalidState]]), is anyone's link to a state copied from a sign-in they
    * started, so it lands on the OAuth error page and never on the client's redirect URI (RFC 9700
    * 4.11.2): expired or unreadable as the pending request reads, else unmatched to this browser
    * (started in another one, or replaced by a sign-in started since in this one, as
    * `qod_oidc_state` is one cookie).
    */
  private def mcpFailedLocation(err: OidcSsoError, blob: String): String =
    mcpSignIn.fold(McpUnavailable) { si =>
      err match
        case OidcSsoError.IdpError => si.idpFailed(blob).location
        case _                     =>
          si.codecOf.pending(blob) match
            case Left(e)  => McpOAuthPages.errorLocation(e)
            case Right(_) => McpOAuthPages.OtherBrowserLocation
    }

  /** The start of an MCP client's sign-in at a tenant's identity provider (issue #496, step 5a):
    * the console's own start, with the pending request in the state, so the callback goes on to the
    * consent page. Answers the provider's location and the `qod_oidc_state` cookie, set as
    * `/api/auth/oidc/start` sets it. Blocking (discovery).
    */
  def mcpSsoStart(
      tenant: String,
      pendingBlob: String,
      forwardedProto: Option[String]
  ): Either[AuthorizeError, (String, CookieValueWithMeta)] =
    oidc match
      case None                                 => Left(AuthorizeError.SignInNotConfigured)
      case Some(_) if !tenantSsoEnabled(tenant) => Left(AuthorizeError.SignInNotConfigured)
      case Some(svc)                            =>
        val seed = java.util.UUID.randomUUID().toString
        svc.startAuth(OidcScope.Tenant(tenant), "/ui/", seed, mcpRequest = Some(pendingBlob)) match
          case Left(_)    => Left(AuthorizeError.IdpFailed)
          case Right(req) =>
            Right((req.redirectLocation, stateCookie(req.stateCookieValue, forwardedProto)))

  /** The password of the OAuth password page (issue #496, step 5b), checked by the console's own
    * password check ([[passwordChecked]]) in tenant `tenant`: the same chain, throttle and lockout,
    * an OAuth value refused before any backend. A failure writes the console login's failure row,
    * with `via=mcp-oauth`; a success writes nothing (the consent writes the row). Blocking.
    */
  def mcpPassword(
      tenant: String,
      username: String,
      password: String
  ): Either[AuthFailure, AuthenticatedProfile] =
    passwordChecked(
      AuthScope.Tenant(tenant),
      username,
      password,
      auditTenant = Some(tenant),
      via = Some("mcp-oauth")
    )

  /** Public logout of the browser's SSO session: always the same redirect, with the cookie cleared.
    * Only a session that is live earns a revoke, an audit row and a call to Starlake, so a cookie
    * that is garbage, forged, expired or already revoked costs a signature check and nothing else.
    */
  def oidcLogout(
      sessionCookie: Option[String],
      forwardedProto: Option[String]
  ): IO[(StatusCode, String, CookieValueWithMeta)] =
    IO.blocking {
      // Anyone can send any cookie here, so only a session that is live earns an audit row and a
      // call to Starlake. A row per request would be kept for the audit retention, and the call is
      // detached, so it holds no connection slot.
      val live = sessionCookie.filter(tok => tokens.get(tok).isDefined)
      live.foreach { tok =>
        val (actor, realm) = audit.actorOf(Some(tok))
        tokens.revoke(tok)
        audit.restAs(actor, realm, "auth", AuditActions.AuthRevoke, "ok")
      }
      // id_token_hint is not persisted in this iteration; RP-initiated logout still
      // clears the local cookie and (when configured) hits the IdP end-session endpoint.
      // Logout uses the system end-session endpoint; per-tenant end-session is a follow-up.
      val location = oidc.flatMap(_.endSessionUrl(OidcScope.System, None)).getOrElse("/ui/")
      ((StatusCode.Found, location, clearCookie(forwardedProto)), live)
    }.flatMap((answer, live) => dispatchStarlakeLogout(live).as(answer))

  // ---- Browser SQL-token flow (/api/auth/sql-token) ----

  private val sqlTokenStatePath = "/api/auth/sql-token"

  private def sqlTokenStateCookie(
      value: String,
      forwardedProto: Option[String],
      maxAge: Long
  ): CookieValueWithMeta =
    cookie(value, Some(maxAge), forwardedProto, path = sqlTokenStatePath)

  def sqlTokenStart(
      forwardedProto: Option[String]
  ): IO[(StatusCode, String, CookieValueWithMeta)] = IO.blocking {
    sqlToken.filter(_.enabled).map(_.startUrl()) match
      case Some(Right((url, state))) =>
        (StatusCode.Found, url, sqlTokenStateCookie(state, forwardedProto, 600L))
      case _ =>
        (
          StatusCode.Found,
          "/api/auth/sql-token/callback?error=oauth_not_configured",
          sqlTokenStateCookie("", forwardedProto, 0L)
        )
  }

  def sqlTokenCallback(
      code: Option[String],
      state: Option[String],
      error: Option[String],
      stateCookie: Option[String],
      forwardedProto: Option[String]
  ): IO[(StatusCode, Option[String], String, CookieValueWithMeta)] = IO.blocking {
    val clear   = sqlTokenStateCookie("", forwardedProto, 0L)
    val enabled = sqlToken.filter(_.enabled)
    val result  =
      for
        svc <- enabled.toRight("OAuth is not configured")
        c   <- code.filter(_.nonEmpty).toRight("missing authorization code")
        s   <- state.filter(_.nonEmpty).toRight("missing state")
        ck  <- stateCookie.filter(_.nonEmpty).toRight("missing state cookie")
        tok <- svc.completeAuth(c, s, ck)
      yield tok
    // A login started for a JDBC driver: the token (or the failure) goes to the driver's listener.
    // Only a state this manager signed, and still fresh, names one.
    enabled.flatMap(svc => state.flatMap(svc.handoffOf)) match
      case Some(h) =>
        val location =
          error.filter(_.nonEmpty) match
            case Some(e) => DriverHandoff.errorLocation(h, e)
            case None    =>
              result.fold(
                _ => DriverHandoff.errorLocation(h, DriverHandoff.IdpError),
                DriverHandoff.deliver(h, _)
              )
        (StatusCode.Found, Some(location), "", clear)
      case None =>
        val html =
          if error.exists(_.nonEmpty) then SqlTokenPage.error(error.get)
          else result.fold(SqlTokenPage.error, SqlTokenPage.success)
        (StatusCode.Ok, None, html, clear)
  }

  // ---- Browser login for a JDBC driver (/api/auth/driver/start) ----

  /** Start a JDBC driver's browser login (`authenticator=externalbrowser`). The parameters are
    * checked first (`400 invalid_driver_request`, naming the parameter). Then the realm: the
    * tenant's own IdP when the tenant signs in through one (its console SSO client, whose tokens
    * the Flight edge validates for that tenant), else the data-plane provider of the SQL-token
    * page, else the driver is told `oidc_not_configured` at once. The handoff rides in the signed
    * OAuth state, so the callback hands this login, and no other, to the driver.
    */
  def driverStart(
      tenant: Option[String],
      port: Option[String],
      key: Option[String],
      state: Option[String],
      forwardedProto: Option[String]
  ): Out[(StatusCode, String, Option[CookieValueWithMeta], Option[CookieValueWithMeta])] =
    IO.blocking {
      DriverHandoff.parse(port, key, state) match
        case Left(reason) =>
          Left((StatusCode.BadRequest, ErrorResponse("invalid_driver_request", reason)))
        case Right(h) =>
          val tenantId =
            tenant.map(_.trim).filter(_.nonEmpty).map(t => resolveTenant(t).getOrElse(t))
          val viaTenant =
            for
              t   <- tenantId.filter(tenantSsoEnabled)
              svc <- oidc
            yield (svc, t)
          viaTenant match
            case Some((svc, t)) =>
              val seed = java.util.UUID.randomUUID().toString
              svc.startAuth(OidcScope.Tenant(t), "/ui/", seed, Some(h)) match
                case Right(req) =>
                  Right(
                    (
                      StatusCode.Found,
                      req.redirectLocation,
                      Some(stateCookie(req.stateCookieValue, forwardedProto)),
                      None
                    )
                  )
                case Left(err) =>
                  Right((StatusCode.Found, DriverHandoff.errorLocation(h, err.code), None, None))
            case None =>
              sqlToken.filter(_.enabled).map(_.startUrl(Some(h))) match
                case Some(Right((url, st))) =>
                  Right(
                    (
                      StatusCode.Found,
                      url,
                      None,
                      Some(sqlTokenStateCookie(st, forwardedProto, 600L))
                    )
                  )
                case Some(Left(_)) =>
                  Right(
                    (
                      StatusCode.Found,
                      DriverHandoff.errorLocation(h, "discovery_failed"),
                      None,
                      None
                    )
                  )
                case None =>
                  Right(
                    (
                      StatusCode.Found,
                      DriverHandoff.errorLocation(h, DriverHandoff.OidcNotConfigured),
                      None,
                      None
                    )
                  )
    }

  /** The actor and the `username` detail of the audit row of a public auth route, for the user name
    * the caller typed. A credential QoD mints (a PAT or an OAuth value of MCP, issue #496), by the
    * rule FlightSQL and the front door apply
    * ([[ai.starlake.quack.edge.auth.CredentialNames.isCredential]]), is recorded as `anonymous`
    * with no `username`, so no row keeps a token, a refresh token or a code typed as a user name.
    * The route's answer does not change.
    */
  private def typedName(username: String): (String, Map[String, String]) =
    if ai.starlake.quack.edge.auth.CredentialNames.isCredential(username) then
      ("anonymous", Map.empty)
    else (username, Map("username" -> username))

  /** Password login. The tenant is named by its id, in any letter case (not by its display name).
    *
    * A tenant whose sign-in mode is OIDC takes no password: `400 sso_required`, answered before the
    * authentication service is asked, so no password is checked and no lockout counter moves. The
    * mode is no secret: the public `GET /api/auth/mode` tells any caller. An unknown or
    * misconfigured tenant authenticates first and keeps its answers: `401 invalid_credentials`, or
    * `400 tenant_oidc_misconfigured`. The system login (no tenant) is unchanged under either
    * `identitySource`.
    *
    * An OAuth value of MCP (issue #496) typed as the password or the user name, judged as FlightSQL
    * and the front door judge it ([[ai.starlake.quack.edge.EdgeHandshake.carriesOAuthValue]]),
    * reaches no authentication backend, neither the database authenticator nor a manager-wide
    * Keycloak or Azure password grant: past the `sso_required` answer, it is refused as a wrong
    * password ([[ai.starlake.quack.edge.auth.AuthenticationService.refusedPassword]], `401
    * invalid_credentials`) and audited as a failed login.
    */
  def login(
      req: LoginRequest,
      forwardedProto: Option[String] = None
  ): Out[(CookieValueWithMeta, LoginResponse)] = IO.blocking {
    if req.username.isEmpty || req.password.isEmpty then
      Left(
        (
          StatusCode.BadRequest,
          ErrorResponse("invalid_credentials", "username and password are required")
        )
      )
    else
      // The tenant as the caller typed it (trimmed): sso_required names it this way.
      val named            = req.tenant.map(_.trim).filter(_.nonEmpty)
      val scope: AuthScope = named match
        // Accept the tenant id in any letter case; normalize to the id
        // the authenticator's tenant query matches. Unknown -> pass through so
        // auth fails as "user not found" rather than 500-ing.
        case Some(t) => AuthScope.Tenant(resolveTenant(t).getOrElse(t))
        case None    => AuthScope.System
      val tenantOpt = scope match
        case AuthScope.System    => None
        case AuthScope.Tenant(t) => Some(t)
      val mode = authModeResolver.modeFor(tenantOpt)
      (named, tenantOpt, mode) match
        case (Some(typed), Some(id), Right(ManagementAuthMode.Oidc)) =>
          ssoRequired(req, typed, id)
        case _ =>
          // Read before the password is checked, so that a password written meanwhile ends the
          // session this login opens. A failed read refuses only a login that would otherwise
          // succeed (mintSessionFor), so no other answer depends on it.
          val before = readBefore(req.username, req.password, tenantOpt)
          passwordChecked(
            scope,
            req.username,
            req.password,
            auditTenant = req.tenant,
            via = None
          ) match
            case Left(err) =>
              val (status, code) = err match
                case AuthFailure.PasswordChangeRequired =>
                  (StatusCode.Unauthorized, "password_change_required")
                case AuthFailure.AccountLocked      => (StatusCode.Unauthorized, "account_locked")
                case AuthFailure.TooManyAttempts(_) =>
                  (StatusCode.TooManyRequests, "too_many_attempts")
                case AuthFailure.Unavailable =>
                  (StatusCode.ServiceUnavailable, "auth_unavailable")
                case _ => (StatusCode.Unauthorized, "invalid_credentials")
              Left((status, ErrorResponse(code, err.message)))
            case Right(profile) =>
              val required = scope match
                case AuthScope.System    => RequiredScope.System
                case AuthScope.Tenant(t) => RequiredScope.Tenant(t)
              mode match
                case Left(err) =>
                  Left(
                    (StatusCode.BadRequest, ErrorResponse(err.code, "tenant auth mode unresolved"))
                  )
                case Right(m) =>
                  // A password login matches the authenticated user name alone: an IdP account's
                  // email is whatever its holder typed, so it must not name a qodstate_user row.
                  mintSessionFor(
                    profile,
                    required,
                    forwardedProto,
                    m,
                    "rest",
                    lookupEmail = None,
                    before
                  )
  }

  /** The account rows a password login names, as they are before its password is checked; None for
    * an OAuth value of MCP typed as either, which reaches no store ([[passwordChecked]]).
    */
  private def readBefore(
      username: String,
      password: String,
      tenant: Option[String]
  ): Option[Try[AccountStanding.Reading]] =
    Option.when(
      !ai.starlake.quack.edge.EdgeHandshake.carriesOAuthValue(None, Some((username, password)))
    )(Try(standing.readNow(username, Set(tenant))))

  /** The password check of every sign-in form that takes one: the console's login ([[login]]) and
    * the MCP OAuth password page ([[mcpPassword]]), so a rule added here reaches both. An OAuth
    * value of MCP typed as the password or the user name reaches no backend (decision 10, the rule
    * of FlightSQL and the front door): it is refused as a wrong password, without the
    * authentication service, so no throttle count moves. Any other pair goes to the authentication
    * chain in `scope`. A failure writes one `auth.login.failure` row under `auditTenant`, its
    * `username` as [[typedName]] keeps it, plus `via` when the form names one; a success writes
    * nothing, the caller's next step does.
    */
  private def passwordChecked(
      scope: AuthScope,
      username: String,
      password: String,
      auditTenant: Option[String],
      via: Option[String]
  ): Either[AuthFailure, AuthenticatedProfile] =
    val checked =
      if ai.starlake.quack.edge.EdgeHandshake.carriesOAuthValue(None, Some((username, password)))
      then Left(authService.refusedPassword)
      else authService.authenticateBasic(scope, username, password)
    if checked.isLeft then
      val (actor, typed) = typedName(username)
      audit.restAs(
        actor,
        "tenant",
        "auth",
        AuditActions.AuthLoginFailure,
        "denied",
        tenant = auditTenant,
        detail = typed ++ via.map("via" -> _)
      )
    checked

  /** The answer to a password login naming a tenant that signs in through its identity provider:
    * `400 sso_required`, audited as a denied login with reason `sso_required` under the tenant id
    * the login resolved (not the typed text). The message names the tenant as the caller typed it
    * (`typed`, trimmed), but its link carries `id`, URL-encoded: the id is the one spelling the
    * tenant-scoped endpoints (`GET /api/auth/mode`, the SSO start) are sure to take.
    *
    * The refusal is answered before any password check and asks for no credential, so nothing
    * bounds how many a sender makes, and a row each would be kept for the audit retention: at most
    * one row an interval per tenant is written. The key is the tenant id, never the user name,
    * which the sender chooses; every refusal still gets its answer.
    */
  private def ssoRequired(
      req: LoginRequest,
      typed: String,
      id: String
  ): Either[(StatusCode, ErrorResponse), (CookieValueWithMeta, LoginResponse)] =
    if publicDenialAudit.allow("sso-required:" + id) then
      val (actor, typed) = typedName(req.username)
      audit.restAs(
        actor,
        "tenant",
        "auth",
        AuditActions.AuthLoginFailure,
        "denied",
        tenant = Some(id),
        detail = typed + ("reason" -> "sso_required")
      )
    val link = java.net.URLEncoder.encode(id, java.nio.charset.StandardCharsets.UTF_8)
    Left(
      (
        StatusCode.BadRequest,
        ErrorResponse(
          "sso_required",
          s"tenant '$typed' signs in through its identity provider: open /ui/?tenant=$link, " +
            "or use a personal access token"
        )
      )
    )

  /** Pre-session self-service password change. Anti-enumeration: unknown user, wrong current
    * password, disabled account, and an over-long current password all answer the same 401
    * invalid_credentials. Policy: the new password must be non-empty, at most 71 UTF-8 bytes
    * (bcrypt's limit), and differ from the current one; no complexity rules. Clears
    * `must_change_password` on success (inside [[ai.starlake.quack.ondemand.state.UserStore]]).
    */
  def changePassword(req: ChangePasswordRequest): Out[Unit] = IO.blocking {
    if req.username.isEmpty || req.currentPassword.isEmpty then
      Left((StatusCode.Unauthorized, ErrorResponse("invalid_credentials", "invalid credentials")))
    // BCrypt.withDefaults()'s strict long-password strategy throws
    // IllegalArgumentException above 71 UTF-8 bytes, both on the verify path
    // (currentPassword) and the hash path (newPassword). Nothing catches
    // that below, so an unauthenticated caller could 500 this public route
    // with an over-long value; reject both here instead. currentPassword
    // over the limit can never match a stored hash, so it gets the same
    // 401 invalid_credentials as any other bad-credential shape rather than
    // a distinguishable error.
    else if req.currentPassword.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 71 then
      Left((StatusCode.Unauthorized, ErrorResponse("invalid_credentials", "invalid credentials")))
    else if req.newPassword.isEmpty then
      Left((StatusCode.BadRequest, ErrorResponse("invalid_password", "new password is required")))
    else if req.newPassword.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 71 then
      Left(
        (
          StatusCode.BadRequest,
          ErrorResponse("invalid_password", "new password must be at most 71 bytes")
        )
      )
    else if req.newPassword == req.currentPassword then
      Left(
        (
          StatusCode.BadRequest,
          ErrorResponse("invalid_password", "new password must differ from the current password")
        )
      )
    else
      changePasswordStore match
        case None =>
          Left(
            (
              StatusCode.ServiceUnavailable,
              ErrorResponse("auth_disabled", "password change requires the database auth backend")
            )
          )
        case Some(users) =>
          // Same tenant resolution as login: the id, in any letter case; unknown values pass
          // through so the store answers invalid_credentials without a tenant oracle.
          val scopeTenant =
            req.tenant.map(_.trim).filter(_.nonEmpty).map(t => resolveTenant(t).getOrElse(t))
          users.changePassword(
            scopeTenant,
            req.username,
            req.currentPassword,
            req.newPassword
          ) match
            case Left(err) =>
              val (actor, typed) = typedName(req.username)
              audit.restAs(
                actor,
                "tenant",
                "auth",
                AuditActions.AuthPasswordChange,
                "denied",
                tenant = scopeTenant,
                detail = typed
              )
              // A locked row is surfaced distinctly (account_locked) so the caller is pointed at
              // the reset flow, and a throttled one (too_many_attempts) told when to try again,
              // mirroring the login path; every other failure collapses to the anti-enumeration
              // invalid_credentials.
              err match
                case UserStore.ChangePasswordError.Locked =>
                  Left(
                    (
                      StatusCode.Unauthorized,
                      ErrorResponse(
                        "account_locked",
                        "account locked - use forgot password to reset your credentials"
                      )
                    )
                  )
                case UserStore.ChangePasswordError.Throttled(left) =>
                  Left(
                    (
                      StatusCode.TooManyRequests,
                      ErrorResponse(
                        "too_many_attempts",
                        AuthFailure.TooManyAttempts(left).message
                      )
                    )
                  )
                case UserStore.ChangePasswordError.InvalidCredentials =>
                  Left(
                    (
                      StatusCode.Unauthorized,
                      ErrorResponse("invalid_credentials", "invalid credentials")
                    )
                  )
            case Right(()) =>
              // Written past the supervisor: the user's open sessions end now on this replica.
              standing.invalidateAll()
              val (actor, typed) = typedName(req.username)
              audit.restAs(
                actor,
                "tenant",
                "auth",
                AuditActions.AuthPasswordChange,
                "ok",
                tenant = scopeTenant,
                detail = typed
              )
              Right(())
  }

  /** Shared authorization + session minting for both the password login and the OIDC callback.
    *
    * `required` expresses what the chosen login URL demands:
    *   - `System`: no tenant was specified; any admin (superuser or tenant-admin) is accepted.
    *   - `Tenant(id)`: a specific tenant was requested; the grants are that tenant's rows alone, so
    *     the principal must be an admin of that tenant, or a regular user holding a row on it, who
    *     gets a non-admin, profile-only session (`LoginResponse.admin = false`).
    *
    * The grant computation and the not_provisioned / admin_required gates are shared by both entry
    * points, so they cannot drift.
    *
    * Grants: only the profile of a `Db`-mode login that the database authenticator produced
    * (`authMethod == DatabaseAuthenticator.AuthMethod`) is its own grant: its `(tenant, role)` is
    * the `qodstate_user` row whose password was verified. Every other profile only proves who the
    * user is, whatever it claims: the SSO callback's, a password login answered by the manager-wide
    * Keycloak / Azure password grant (no tenant, the IdP's role claim), and under
    * `identitySource=oidc` the database authenticator's own. Their grants come from
    * `grantsForIdentity` in the realm of `required` (`RequiredScope.Tenant(t)` reads
    * `LoginRealm.Tenant(t)`, `System` and `SystemStrict` read `LoginRealm.System`), kept to that
    * realm's rows by `LoginRealm.admits`: a tenant login never binds a superuser row or another
    * tenant's row, so it never yields `superuser = true` and manages at most its own tenant, and
    * the IdP's role claim grants nothing. The minted profile of such a tenant login also carries
    * the realm's tenant (the decision, not a tag on the profile: an SSO profile's `authMethod` is
    * the issuer host, which a tenant admin picks), so the audit rows, the `SessionOpened` event,
    * the token and a personal access token minted from the session all name the tenant the login
    * was verified for. A database-authenticator profile already carries the verified row's.
    *
    * The user name of such a profile binds a row only when `IdentityNaming.userNameMayBindRow`
    * allows it (the rule the data-plane handshake applies too): a name that fell back to the
    * token's email claim (no `preferred_username`, the email equals the user name) counts only when
    * the IdP marks the address verified, else nothing binds and the login is `403 not_provisioned`,
    * with no lookup.
    *
    * `lookupEmail` is the email the lookup may fall back to when the user name matches no row. The
    * entry point decides it, never this method: an email is whatever its account holder typed
    * unless the IdP vouches for it. `login` hands none (a password login, answered by the
    * manager-wide password grant, matches the authenticated user name alone, as the FlightSQL data
    * plane does); `oidcCallback` hands the token's email only when the IdP marks it verified
    * (`IdentityNaming.verifiedEmail`). It has no default, so a new entry point has to choose.
    *
    * `via` identifies the calling entry point for the [[ManagerEvent.SessionOpened]] emission:
    * `"rest"` from `login`, `"oidc"` from `oidcCallback`. `login` refuses a tenant whose mode is
    * `Oidc` before authenticating (`sso_required`), so `Oidc` mode reaches here only from the SSO
    * callback and from the system-realm password login under `identitySource=oidc`.
    *
    * The token is bound to the rows its rights come from ([[AccountStanding.bind]]): the account
    * they are kept under is the user name, or the email that matched them. `before` is what a
    * password login read of its rows before the check. Rows that are missing, locked or changed
    * since the grants were read bind nothing, and the login is `403 not_provisioned`; so is a user
    * whom a custom `QOD_AUTH_DB_*_QUERY` reads from another table and who has no `qodstate_user`
    * row. Rows that cannot be read answer `503 auth_unavailable`.
    */
  private def mintSessionFor(
      authenticated: AuthenticatedProfile,
      required: RequiredScope,
      forwardedProto: Option[String],
      mode: ManagementAuthMode,
      via: String,
      lookupEmail: Option[String],
      before: Option[Try[AccountStanding.Reading]]
  ): Either[(StatusCode, ErrorResponse), (CookieValueWithMeta, LoginResponse)] =
    // The realm the login was verified in: it bounds the qodstate_user rows its rights may come
    // from.
    val loginRealm = required match
      case RequiredScope.Tenant(t)                           => LoginRealm.Tenant(t)
      case RequiredScope.System | RequiredScope.SystemStrict => LoginRealm.System
    // Only a profile the database authenticator produced is its own grant: it verified exactly one
    // (tenant, username) row and its (tenant, role) is that row. Any other profile only proves who
    // the user is: its role is the IdP's claim, so qodstate_user is authoritative for role and
    // tenants, read in the realm and kept to that realm's rows (a tenant login never binds a
    // superuser row or another tenant's row, whatever the lookup answers).
    val fromDatabase = authenticated.authMethod == DatabaseAuthenticator.AuthMethod
    val verifiedRow  = mode == ManagementAuthMode.Db && fromDatabase
    val grants       =
      if verifiedRow then List(UserGrant(authenticated.tenant, authenticated.role))
      else if !IdentityNaming.userNameMayBindRow(authenticated) then Nil
      else
        grantsForIdentity(loginRealm, authenticated.username, lookupEmail)
          .filter(loginRealm.admits)
    // The profile everything below names (audit rows, SessionOpened, the token). A tenant login
    // whose rights were read from the realm's rows carries that realm's tenant, as a database login
    // does: PAT minting resolves the owning row by (profile.tenant, username). Keyed on the
    // decision (!verifiedRow), not on the profile's authMethod: an SSO profile's authMethod is the
    // issuer host, which a tenant admin controls through issuerUrl, so a host called "database"
    // must not leave the profile without its tenant (the PAT would then bind a superuser row).
    val profile = loginRealm match
      case LoginRealm.Tenant(t) if !verifiedRow => authenticated.copy(tenant = Some(t))
      case _                                    => authenticated

    val superuser                      = grants.exists(_.isSuperuser)
    val manageableTenants: Set[String] =
      grants.filter(_.kind.equalsIgnoreCase("admin")).flatMap(_.tenant).toSet

    val isAdminPrincipal = superuser || manageableTenants.nonEmpty
    // Issue #274: a tenant-less staff row signs in through the system login only. An identity that
    // also holds an admin grant signs in as that admin.
    val staff = !isAdminPrincipal && grants.exists(g =>
      g.tenant.isEmpty && g.kind.equalsIgnoreCase(ai.starlake.quack.ondemand.state.UserKind.Staff)
    )
    // Tenants where this principal exists at all (any role, admin included) -- what a
    // regular user may log into for the profile-only view.
    val selfTenants: Set[String] = grants.flatMap(_.tenant).toSet

    // `System` scope (no tenant in the login form) accepts any admin role (superuser or
    // tenant-admin) and a platform staff principal. This preserves the original `login` behavior
    // where the absence of a tenant did not restrict which admins could proceed.
    // `SystemStrict` (OIDC bare /ui/ login) admits a superuser or a staff principal only: `staff`
    // already requires no admin grant, so a tenant admin stays refused, staff row or not.
    // `Tenant(t)` scope admits whoever holds a row on that specific tenant, by password or SSO: its
    // admin, or a regular user (profile-only session). Nothing else: a tenant login's grants are
    // that tenant's rows, never an IdP claim, so a superuser grant never opens a tenant (it fails
    // closed if a profile ever carried one).
    val scopeOk = required match
      case RequiredScope.System       => isAdminPrincipal || staff
      case RequiredScope.SystemStrict => superuser || staff
      case RequiredScope.Tenant(t)    => selfTenants.contains(t)

    val realm = if superuser || staff then "system" else "tenant"

    def notProvisioned(): (StatusCode, ErrorResponse) =
      audit.restAs(
        profile.username,
        "tenant",
        "auth",
        AuditActions.AuthLoginFailure,
        "denied",
        tenant = profile.tenant,
        detail = Map("reason" -> "not_provisioned")
      )
      (
        StatusCode.Forbidden,
        ErrorResponse(
          "not_provisioned",
          s"user '${profile.username}' authenticated but has no qodstate_user grant"
        )
      )

    if grants.isEmpty then Left(notProvisioned())
    else if !scopeOk then
      // Preserve the pre-existing errors byte-for-byte: a non-admin on the
      // system login still gets admin_required; a scope mismatch keeps its
      // existing code/message. Only Tenant(t) logins where the user has a
      // grant on t now fall through to minting.
      if !isAdminPrincipal then
        audit.restAs(
          profile.username,
          "tenant",
          "auth",
          AuditActions.AuthLoginFailure,
          "denied",
          tenant = profile.tenant,
          detail = Map("reason" -> "admin_required")
        )
        Left(
          (
            StatusCode.Forbidden,
            ErrorResponse(
              "admin_required",
              s"user '${profile.username}' has no admin grant; manager UI is admin-only"
            )
          )
        )
      else
        audit.restAs(
          profile.username,
          realm,
          "auth",
          AuditActions.AuthLoginFailure,
          "denied",
          tenant = profile.tenant,
          detail = Map("reason" -> "admin_required")
        )
        Left(
          (
            StatusCode.Forbidden,
            ErrorResponse(
              "admin_required",
              s"user '${profile.username}' is not authorized for the requested scope " +
                "(system login requires a superuser; sign in via your tenant instead)"
            )
          )
        )
    else if !superuser && {
        val own = manageableTenants ++ profile.tenant
        own.nonEmpty && own.forall(tenantDisabled)
      }
    then
      audit.restAs(
        profile.username,
        "tenant",
        "auth",
        AuditActions.AuthLoginFailure,
        "denied",
        tenant = profile.tenant,
        detail = Map("reason" -> "tenant_disabled")
      )
      Left(
        (
          StatusCode.Forbidden,
          ErrorResponse("tenant_disabled", "this tenant is disabled; ask a superuser to enable it")
        )
      )
    else
      val sessionScope = SessionScope(superuser, manageableTenants)
      // Rows matched by the token's email are kept under that email, not the token's user name.
      val account = grants.flatMap(_.matchedEmail).headOption.getOrElse(profile.username)
      // The JWT kind claim must reflect AUTHORITY, not the IdP's descriptive
      // claim: an admin principal (superuser or tenant admin) always mints
      // role=admin so isAdmin() and the guard admit them; a non-admin principal
      // whose profile claims admin is demoted to user so a profile-only session
      // never carries role=admin. For a database-authenticator profile in Db
      // mode this is a no-op (profile.role already equals the qodstate grant);
      // it bites every profile whose rights were read from the rows, since the
      // IdP's claim may be admin for a user row, or "user" (RoleExtractor's
      // default when the IdP emits no known role) for an admin row.
      val mintProfile =
        if staff then profile.copy(role = ai.starlake.quack.ondemand.state.UserKind.Staff)
        else if isAdminPrincipal then profile.copy(role = "admin")
        else
          // Everything a regular user's session reaches is a profile route, which finds the row by
          // the session's user name: name the row that matched.
          val named = profile.copy(username = account)
          // The IdP's role claim grants nothing: a claim of admin or staff on a principal holding
          // neither is demoted to user.
          if profile.role.equalsIgnoreCase("admin") ||
            profile.role.equalsIgnoreCase(ai.starlake.quack.ondemand.state.UserKind.Staff)
          then named.copy(role = "user")
          else named
      // `get` rethrows the failure of a read made before the password check.
      Try(standing.bind(account, mintProfile, sessionScope, before.map(_.get))) match
        case Failure(e) =>
          logger.error(
            s"login of '${profile.username}' refused: its account could not be read: ${e.getMessage}",
            e
          )
          Left(accountUnreadable)
        case Success(None)          => Left(notProvisioned())
        case Success(Some(binding)) =>
          val token = tokens.mintWithScope(mintProfile, sessionScope, binding)
          audit.restAs(
            mintProfile.username,
            realm,
            "auth",
            AuditActions.AuthLogin,
            "ok",
            tenant = profile.tenant,
            detail = Map("authMethod" -> profile.authMethod, "admin" -> isAdminPrincipal.toString)
          )
          // profile.tenant is the tenant the login was verified for: the database authenticator
          // sets it for a tenant password login, and a tenant login whose rights were read from the
          // realm's rows (the tenant SSO callback, the manager-wide Keycloak / Azure password
          // grant) has it stamped above. A system login carries None. SessionScope itself carries
          // only a superuser flag plus a set of manageable tenants (no single tenant id to read
          // here), so profile.tenant is the source for tenantOrEmpty.
          events.emit(
            ManagerEvent.SessionOpened(profile.tenant.getOrElse(""), mintProfile.username, via)
          )
          val resp = LoginResponse(
            token = token,
            username = mintProfile.username,
            tenant = None,
            superuser = superuser,
            manageableTenants = manageableTenants.toList.sorted,
            admin = isAdminPrincipal,
            staff = staff
          )
          // The body keeps the canonical token (the CLI's, good for the session's whole lifetime);
          // the cookie gets the browser's form, which ends after the idle timeout without a
          // refresh. A token minted a moment ago is live, so the fallback never applies.
          Right((sessionCookie(tokens.browserToken(token).getOrElse(token), forwardedProto), resp))

  /** Logout. Accepts the token via X-API-Key header OR qod_session cookie -- the UI uses the cookie
    * (JS can't read HttpOnly cookies); CLI uses the header. The response always emits a
    * clear-cookie so the browser drops its copy.
    */
  def logout(
      apiKey: Option[String],
      cookie: Option[String],
      forwardedProto: Option[String] = None
  ): Out[CookieValueWithMeta] =
    val tok = apiKey.orElse(cookie)
    // revoke() now always does JDBC (persist + NOTIFY the denylist), so this runs
    // on the blocking pool. `oidcLogout` already uses IO.blocking for the same call.
    IO.blocking {
      val (actor, realm) = audit.actorOf(tok)
      tok.foreach(tokens.revoke)
      audit.restAs(actor, realm, "auth", AuditActions.AuthLogout, "ok")
    }.flatTap(_ => dispatchStarlakeLogout(tok))
      .as(Right(clearCookie(forwardedProto)))

  /** Renew the browser's session cookie: the console calls it while its user is active, so a
    * session nobody uses ends after the idle timeout. Cookie only (the CLI's canonical token has
    * nothing to renew: `400 cookie_required`), and only for a live session, through [[liveOf]] like
    * [[whoami]], so a session whose account changed is refused. Never past the session's absolute
    * deadline. Not audited: it fires about once a minute per active console.
    */
  def refresh(
      cookie: Option[String],
      forwardedProto: Option[String]
  ): Out[(CookieValueWithMeta, RefreshResponse)] =
    IO.blocking {
      cookie.filter(_.nonEmpty) match
        // The guard admitted the caller on its X-API-Key (a `qod login` token, a PAT), which has no
        // cookie to renew: a request this route does not serve, not an unauthenticated one.
        case None =>
          Left(
            (
              StatusCode.BadRequest,
              ErrorResponse("cookie_required", "only the console's session cookie is renewed")
            )
          )
        case Some(token) =>
          tokens.lookupResult(token) match
            case SessionTokenStore.LookupResult.Ok(s) =>
              liveOf(s).flatMap(_ =>
                tokens
                  .browserToken(token)
                  .toRight(sessionFailure(SessionTokenStore.LookupResult.Revoked))
                  .map { renewed =>
                    val left = tokens.secondsLeft(renewed).getOrElse(0L)
                    (sessionCookie(renewed, forwardedProto), RefreshResponse(left))
                  }
              )
            case failure => Left(sessionFailure(failure))
    }

  /** The session a session token stated, as it stands now ([[liveSession]]): the 401 a revoked one
    * gets once its account changed, and `503 auth_unavailable` when the control plane cannot be
    * read, never a 401 then, which would send every console to its sign-in form.
    */
  private def liveOf(
      s: SessionTokenStore.Session
  ): Either[(StatusCode, ErrorResponse), SessionTokenStore.Session] =
    Try(liveSession(s)) match
      case Success(Some(live)) => Right(live)
      case Success(None)       => Left(sessionFailure(SessionTokenStore.LookupResult.Revoked))
      case Failure(e)          =>
        logger.error(
          s"the session of '${s.profile.username}' could not be checked: ${e.getMessage}",
          e
        )
        Left(accountUnreadable)

  private val accountUnreadable: (StatusCode, ErrorResponse) =
    (
      StatusCode.ServiceUnavailable,
      ErrorResponse("auth_unavailable", AccountStanding.Unreadable)
    )

  /** Whoami. Same input shape as logout: header OR cookie, whichever carries the live JWT, or a
    * live personal access token, answered with its owner's identity and the token's own scope
    * (`patSessionOf`; a token restricted with `dropAdmin` is no superuser here either). The JWT is
    * tried first; a token that is not one, or not a live one, is tried as a PAT before the failure
    * below is answered.
    *
    * The error body distinguishes WHY the lookup failed so the client (and operators reading the
    * network tab) can tell apart the four very different cases that previously all surfaced as
    * `"expired"`:
    *   - `no_session` -- no header AND no cookie. The UI's mount-time probe hits this on every
    *     fresh load before login; it's not really an error.
    *   - `invalid` -- token is malformed, has no `jti`, or its HMAC signature doesn't verify under
    *     the manager's `QOD_SESSION_JWT_SECRET`. Signature mismatch usually means the secret
    *     rotated (e.g. helm regenerated the Secret on upgrade).
    *   - `expired` -- the JWT's `exp` claim is in the past. Actually expired.
    *   - `revoked` -- the jti is on the in-process denylist (an explicit logout, not yet GC'd), or
    *     the session's account changed since the login ([[liveOf]]).
    */
  def whoami(apiKey: Option[String], cookie: Option[String]): Out[WhoamiResponse] =
    // Blocking: a PAT is verified against the control-plane database.
    IO.blocking {
      val token = apiKey.orElse(cookie).getOrElse("")
      tokens.lookupResult(token) match
        case SessionTokenStore.LookupResult.Ok(s) =>
          liveOf(s).map(whoamiOf(_, tokens.secondsLeft(token), byToken = false))
        // No PAT is ever a JWT: a value without the PAT prefix costs no store call. Its session
        // comes from its own row, so it takes no live check. Told apart by how it was found, never
        // by the profile's authMethod: an SSO session's is the issuer host, which a tenant admin
        // picks.
        case failure =>
          patSessionOf(token)
            .map(whoamiOf(_, None, byToken = true))
            .toRight(sessionFailure(failure))
    }

  /** Whoami's answer for a live session. `byToken`: the credential was a personal access token,
    * whose `pat/list` shows only the tokens made from it, never warned (owner, Q9), so its answer
    * names none and reads no token.
    */
  private def whoamiOf(
      s: SessionTokenStore.Session,
      expiresInSec: Option[Long],
      byToken: Boolean
  ): WhoamiResponse =
    val notices = if byToken then PatNotices.Empty else patNoticesOf(s)
    WhoamiResponse(
      username = s.profile.username,
      role = s.profile.role,
      tenant = s.profile.tenant,
      superuser = s.scope.superuser,
      manageableTenants = s.scope.manageableTenants.toList.sorted,
      staff = s.profile.role.equalsIgnoreCase(ai.starlake.quack.ondemand.state.UserKind.Staff),
      permissions = s.scope.platformPermissions.toList.sorted,
      expiresInSec = expiresInSec,
      patMaxTtlSec = patMaxTtlSecOf(s),
      expiringTokens = notices.expiring.map(noticeEntry),
      stoppedTokens = notices.stopped.map(noticeEntry),
      mcpOAuth = mcpOAuthOf(s)
    )

  /** The caller's maximum token lifetime for [[whoami]], best effort: the field is display only
    * (creation enforces the maximum), so a failed read answers without it rather than failing the
    * console's session probe.
    */
  private def patMaxTtlSecOf(s: SessionTokenStore.Session): Option[Long] =
    try patMaximumFor(s.profile.tenant, s.profile.username).map(_.seconds)
    catch
      case NonFatal(e) =>
        logger.warn(
          s"whoami: could not read the caller's maximum token lifetime " +
            s"(${e.getClass.getName}: ${e.getMessage}); answering without it"
        )
        None

  /** The caller's token warnings for [[whoami]], best effort like [[patMaxTtlSecOf]]: display only,
    * so a failed read answers empty lists rather than failing the console's session probe.
    */
  private def patNoticesOf(s: SessionTokenStore.Session): PatNotices =
    try patNoticesFor(s.profile.tenant, s.profile.username)
    catch
      case NonFatal(e) =>
        logger.warn(
          s"whoami: could not read the caller's token warnings " +
            s"(${e.getClass.getName}: ${e.getMessage}); answering without them"
        )
        PatNotices.Empty

  /** Whether the caller's tenant lets chat clients use OAuth, for [[whoami]], best effort like
    * [[patMaxTtlSecOf]]: display only (the authorization endpoint decides), so a failed read
    * answers without it rather than failing the console's session probe. None for a session with no
    * tenant.
    */
  private def mcpOAuthOf(s: SessionTokenStore.Session): Option[Boolean] =
    try s.profile.tenant.flatMap(tenantMcpOAuth)
    catch
      case NonFatal(e) =>
        logger.warn(
          s"whoami: could not read whether the caller's tenant lets chat clients use OAuth " +
            s"(${e.getClass.getName}: ${e.getMessage}); answering without it"
        )
        None

  private def noticeEntry(n: PatNotice): PatNoticeEntry =
    PatNoticeEntry(n.id, n.name, n.expiresAt, n.limitedBy.map(_.wire))

  /** Why a session lookup found no session ([[whoami]], [[refresh]]). An `Ok` lookup reaches here
    * only when the session was refused after it (a staff row that no longer qualifies), which reads
    * as revoked.
    */
  private def sessionFailure(lookup: SessionTokenStore.LookupResult): (StatusCode, ErrorResponse) =
    lookup match
      case SessionTokenStore.LookupResult.NoSession =>
        (StatusCode.Unauthorized, ErrorResponse("no_session", "no session token presented"))
      case SessionTokenStore.LookupResult.Invalid =>
        (StatusCode.Unauthorized, ErrorResponse("invalid", "session token is invalid"))
      case SessionTokenStore.LookupResult.Expired =>
        (StatusCode.Unauthorized, ErrorResponse("expired", "session token has expired"))
      case SessionTokenStore.LookupResult.Revoked | SessionTokenStore.LookupResult.Ok(_) =>
        (StatusCode.Unauthorized, ErrorResponse("revoked", "session token has been revoked"))

  /** Mint a single-use Starlake SSO ticket carrying the caller's session grant. Session-authed
    * (token via header or cookie, [[Endpoints.authToken]]); any valid session may call this, admin
    * or not -- the minted grant mirrors whatever admin-ness the QoD session already has
    * ([[SessionTokenStore.isAdmin]]'s exact `role` check), it grants nothing new. `401
    * unauthorized` on no/invalid/expired/revoked session, or one whose account changed
    * ([[liveOf]]), collapsed to one code (unlike [[whoami]]) since the caller here is Starlake's
    * redirect target, not a UI that needs to distinguish failure reasons.
    */
  def ssoTicket(token: Option[String]): Out[SsoTicketResponse] = IO.blocking {
    val t    = token.getOrElse("")
    val live = tokens.lookupResult(t) match
      case SessionTokenStore.LookupResult.Ok(s) => liveOf(s)
      case failure                              => Left(sessionFailure(failure))
    live match
      case Right(session) =>
        val grant = SsoGrant(
          // The canonical form: Starlake keeps it for the session's whole lifetime, past the
          // browser form's idle deadline, and the back-channel logout names it by its hash.
          sessionToken = tokens.canonical(t),
          username = session.profile.username,
          tenant = session.profile.tenant,
          // Same derivation as SessionTokenStore.isAdmin: role, not scope.superuser.
          admin = session.profile.role.equalsIgnoreCase("admin"),
          // Distinct from `admin`: true only for a system-realm superuser, so the
          // redeemer (Starlake) can tell a tenant-admin apart from a platform admin.
          superuser = session.scope.superuser
        )
        val ticket = ssoTickets.mint(grant)
        // Audited under the acting session's identity, mirroring PAT create. The
        // minted ticket value is a bearer credential (like a raw PAT) and is never
        // logged, so no `target`/`detail` carries it.
        audit.rest(
          token,
          "auth",
          AuditActions.AuthSsoTicketMint,
          "ok",
          tenant = session.profile.tenant
        )
        Right(SsoTicketResponse(ticket))
      case Left(unreadable @ (StatusCode.ServiceUnavailable, _)) => Left(unreadable)
      case Left(_)                                               =>
        Left((StatusCode.Unauthorized, ErrorResponse("unauthorized", "session required")))
  }

  /** Redeem a Starlake SSO ticket for the QoD session grant it carries. Public: no X-API-Key/cookie
    * input, the ticket itself is the (single-use, 128-bit random, short-TTL) credential.
    * `401 invalid_ticket` on unknown / expired / already-redeemed.
    *
    * Attempts are not limited: a limiter keyed on caller-supplied input (the ticket string) would
    * itself be an unbounded, attacker-controlled memory-retention vector while providing no real
    * protection, as a 128-bit single-use ticket with a 60s TTL is already infeasible to brute
    * force. The audit row of a denied attempt is limited, on one fixed key: it is the detection
    * signal for ticket-guessing, so the first row per interval says what the rest would, and the
    * rest would be the sender's volume, kept for the audit retention. The ticket value itself is
    * never logged. Rows are written off the compute threads, as they block on the database.
    */
  def ssoRedeem(request: SsoRedeemRequest): Out[SsoRedeemResponse] =
    IO(ssoTickets.redeem(request.ticket)).flatMap {
      case Some(grant) =>
        // Identity comes from the redeemed grant, not a caller credential -- redeem
        // is public/unauthenticated. realm mirrors mintSessionFor: an empty tenant
        // means the grant was minted from a system-scope session.
        val realm = if grant.tenant.isEmpty then "system" else "tenant"
        IO.blocking(
          audit.restAs(
            grant.username,
            realm,
            "auth",
            AuditActions.AuthSsoTicketRedeem,
            "ok",
            tenant = grant.tenant
          )
        ).as(
          Right(
            SsoRedeemResponse(
              grant.sessionToken,
              grant.username,
              grant.tenant,
              grant.admin,
              grant.superuser
            )
          )
        )
      case None =>
        val denied: Either[(StatusCode, ErrorResponse), SsoRedeemResponse] = Left(
          (
            StatusCode.Unauthorized,
            ErrorResponse("invalid_ticket", "ticket unknown, expired, or already used")
          )
        )
        if publicDenialAudit.allow("sso-redeem") then
          IO.blocking(
            audit.restAs("anonymous", "system", "auth", AuditActions.AuthSsoTicketRedeem, "denied")
          ).as(denied)
        else IO.pure(denied)
    }

  /** Resolve the admin-UI login mode for a scope. Unauthenticated: the SPA calls this before login
    * with the tenant from the URL (absent for the system scope) to decide whether to render the
    * password form (`db`) or redirect to SSO (`oidc`). The tenant is trimmed and lowercased first
    * (tenant ids are lowercase slugs), so a typed `ACME` resolves to tenant `acme` as it does at
    * login, instead of answering `tenant_not_found`. An unknown or misconfigured tenant returns
    * `400` with a stable error code so the UI can surface it instead of silently falling back.
    */
  def authMode(tenant: Option[String]): Out[AuthModeResponse] = IO.blocking {
    authModeResolver.modeFor(tenant.map(_.trim.toLowerCase(Locale.ROOT)).filter(_.nonEmpty)) match
      case Left(err) =>
        Left((StatusCode.BadRequest, ErrorResponse(err.code, "tenant auth mode unresolved")))
      case Right(ManagementAuthMode.Db) =>
        Right(AuthModeResponse("db", ""))
      case Right(ManagementAuthMode.Oidc) =>
        Right(AuthModeResponse("oidc", ""))
  }

/** Minimal HTML rendered by the browser SQL-token flow (`/api/auth/sql-token/callback`). The
  * success page shows the access token (copyable) and the ready-to-paste DBeaver `token=` form.
  */
object SqlTokenPage:
  private def esc(s: String): String =
    s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("\"", "&quot;")

  def success(token: String): String =
    val safe = esc(token)
    s"""<!doctype html><html><head><meta charset="utf-8"><title>Quack on Demand token</title>
       |<style>body{font-family:system-ui,sans-serif;margin:3rem;max-width:760px}
       |textarea{width:100%;height:7rem;font-family:monospace}
       |button{padding:.5rem 1rem;margin-top:.5rem;cursor:pointer}</style></head><body>
       |<h2>Your access token</h2>
       |<p>Paste this into DBeaver's <code>token</code> driver property (Driver Properties tab),
       |then connect. Keep it secret; it expires.</p>
       |<textarea id="t" readonly>$safe</textarea>
       |<button onclick="navigator.clipboard.writeText(document.getElementById('t').value)">Copy token</button>
       |<h3>Or as a JDBC URL parameter</h3>
       |<textarea readonly>token=$safe</textarea>
       |</body></html>""".stripMargin

  def error(message: String): String =
    val safe = esc(message)
    s"""<!doctype html><html><head><meta charset="utf-8"><title>Login failed</title></head>
       |<body style="font-family:system-ui,sans-serif;margin:3rem"><h2>Login failed</h2>
       |<p>$safe</p></body></html>""".stripMargin
