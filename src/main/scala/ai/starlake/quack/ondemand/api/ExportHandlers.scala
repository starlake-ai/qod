package ai.starlake.quack.ondemand.api

import ai.starlake.quack.ondemand.PoolSupervisor
import ai.starlake.quack.ondemand.auth.{SessionScope, TokenRestriction}
import ai.starlake.quack.ondemand.exports.*
import ai.starlake.quack.ondemand.telemetry.{AuditActions, AuditRecorder}
import cats.effect.IO
import cats.syntax.either.*
import sttp.model.StatusCode

import java.time.Instant

/** Query exports over REST and MCP (issue 495).
  *
  *   - The caller's own exports ([[start]], [[get]], [[list]], [[cancel]], [[link]], [[open]],
  *     [[destinations]]): who is asking comes from the credential only, never from a request field.
  *   - The tenant's destinations ([[tenantList]], [[tenantAdd]], [[tenantUpdate]],
  *     [[tenantRemove]]): superusers and the tenant's admins only.
  *
  * [[ExportService]] checks no caller on a destination and answers it with its secret, so every
  * route checks the caller first, and a destination leaves only as
  * [[ExportHandlers.destinationDto]].
  *
  * Admin standing always comes from `scopeOf`, the management API's view of the credential, which
  * drops that of a narrowed token, never from the user's row or from the principal.
  */
final class ExportHandlers(
    service: ExportService,
    callers: RestCaller,
    sup: PoolSupervisor,
    /** `SessionTokenStore.canonical`: a session is checked again, before its export publishes, by
      * the token that does not end with the browser's idle time.
      */
    canonical: String => String,
    audit: AuditRecorder
):
  import ExportHandlers.*

  private type Refused = (StatusCode, ErrorResponse)

  type Out[A] = IO[Either[Refused, A]]

  // ---------------------------------------------------------------- the caller's own exports

  def start(req: ExportStartRequest, token: Option[String]): Out[ExportJobResponse] =
    after(requester(token)) { r =>
      service
        .submit(
          r,
          ExportRequest(
            database = req.database,
            pool = req.pool,
            sql = req.sql,
            destination = req.destination,
            format = req.format,
            spreadsheet = req.spreadsheet
          )
        )
        .map(answered(_)(jobResponse))
    }

  def get(req: ExportIdRequest, token: Option[String])(
      scopeOf: SessionScope.Resolver
  ): Out[ExportJobResponse] =
    after(viewer(token, scopeOf))((v, _) => service.get(v, req.id).map(answered(_)(jobResponse)))

  /** With a tenant, a caller who administers it: the scope first, so that no one else learns which
    * tenants exist, then the id it names ([[HandlerResolvers.resolveTenantId]]).
    */
  def list(req: ExportListRequest, token: Option[String])(
      scopeOf: SessionScope.Resolver
  ): Out[ExportListResponse] =
    def asked = viewer(token, scopeOf).flatMap { (v, scope) =>
      req.tenant match
        case None      => Right((v, None))
        case Some(raw) => administered(scope, raw).map(id => (v, Some(id)))
    }
    after(asked) { (v, tenant) =>
      service
        .list(v, tenant, req.limit)
        .map(answered(_)(jobs => ExportListResponse(service.enabled, jobs.map(dto))))
    }

  def cancel(req: ExportIdRequest, token: Option[String])(
      scopeOf: SessionScope.Resolver
  ): Out[ExportJobResponse] =
    after(viewer(token, scopeOf))((v, _) => service.cancel(v, req.id).map(answered(_)(jobResponse)))

  def link(req: ExportIdRequest, token: Option[String])(
      scopeOf: SessionScope.Resolver
  ): Out[ExportLinkResponse] =
    after(viewer(token, scopeOf)) { (v, _) =>
      service
        .link(v, req.id)
        .map(answered(_)(l => ExportLinkResponse(l.url, l.expiresAt, l.signIn)))
    }

  /** The file itself, for its owner: recorded under the token that asked, not the one that started
    * the export.
    */
  def open(req: ExportIdRequest, token: Option[String])(
      scopeOf: SessionScope.Resolver
  ): Out[ExportOpenResponse] =
    def asked =
      for
        principal <- principalOf(token)
        (v, _)    <- viewerOf(principal, token, scopeOf)
      yield (v, tokenIdOf(principal))
    after(asked) { (v, patId) =>
      service.open(v, req.id, patId).map(answered(_)(l => ExportOpenResponse(l.url, l.expiresAt)))
    }

  /** The destinations of the caller's own tenant, with their limits as they apply now and without
    * what only its admins see ([[ExportHandlers.destinationDto]]). A user of no tenant has none.
    */
  def destinations(
      req: ExportDestinationsRequest,
      token: Option[String]
  ): Out[ExportDestinationListResponse] =
    after(ProfileCaller.ownRow(callers, sup, token, NoIdentity)) { user =>
      user.tenant match
        case None         => IO.pure(Right(ExportDestinationListResponse(Nil)))
        case Some(tenant) =>
          service.destinationsNow(tenant).map(answered(_)(listOf(_, admin = false)))
    }

  // ---------------------------------------------------------------- the tenant's destinations

  def tenantList(req: TenantExportDestinationListRequest, token: Option[String])(
      scopeOf: SessionScope.Resolver
  ): Out[ExportDestinationListResponse] =
    after(administered(scopeOf(token), req.tenant)) { tenant =>
      service.destinations(tenant).map(answered(_)(listOf(_, admin = true)))
    }

  def tenantAdd(req: TenantExportDestinationAddRequest, token: Option[String])(
      scopeOf: SessionScope.Resolver
  ): Out[ExportDestinationDto] =
    after(writer(token, req.tenant, AuditActions.TenantExportDestinationAdd, scopeOf)) {
      (actor, tenant) =>
        service
          .addDestination(
            actor,
            tenant,
            ExportDestinationRules.Input(
              name = req.name,
              location = req.location,
              accessKeyId = req.accessKeyId,
              secretAccessKey = req.secretAccessKey,
              region = req.region,
              endpoint = req.endpoint,
              urlStyle = req.urlStyle,
              maxBytes = req.maxBytes,
              linkSeconds = req.linkSeconds,
              signedInLinks = req.signedInLinks.getOrElse(false)
            )
          )
          .map(answered(_)(destinationDto(_, admin = true)))
    }

  def tenantUpdate(req: TenantExportDestinationUpdateRequest, token: Option[String])(
      scopeOf: SessionScope.Resolver
  ): Out[ExportDestinationDto] =
    after(writer(token, req.tenant, AuditActions.TenantExportDestinationUpdate, scopeOf)) {
      (actor, tenant) =>
        service
          .updateDestination(
            actor,
            tenant,
            req.name,
            ExportDestinationPatch(
              location = req.location,
              accessKeyId = req.accessKeyId,
              secretAccessKey = req.secretAccessKey,
              region = req.region,
              endpoint = req.endpoint,
              urlStyle = req.urlStyle,
              maxBytes = req.maxBytes,
              linkSeconds = req.linkSeconds,
              signedInLinks = req.signedInLinks
            )
          )
          .map(answered(_)(destinationDto(_, admin = true)))
    }

  def tenantRemove(req: TenantExportDestinationRemoveRequest, token: Option[String])(
      scopeOf: SessionScope.Resolver
  ): Out[ExportDestinationDto] =
    after(writer(token, req.tenant, AuditActions.TenantExportDestinationRemove, scopeOf)) {
      (actor, tenant) =>
        service
          .removeDestination(actor, tenant, req.name)
          .map(answered(_)(destinationDto(_, admin = true)))
    }

  // ---------------------------------------------------------------- who is asking

  /** `run` on what `asked` found, or `asked`'s refusal. `asked` reads the credential, the user's
    * row and the tenant, so all of it is one blocking step: hand it over unevaluated, never as a
    * `val`, which would read it all on the compute thread that builds the call.
    */
  private def after[A, B](asked: => Either[Refused, A])(run: A => Out[B]): Out[B] =
    IO.blocking(asked).flatMap(_.fold(e => IO.pure(Left(e)), run))

  private def principalOf(token: Option[String]): Either[Refused, RestCaller.Principal] =
    callers.resolve(token).leftMap(_ => NoIdentity)

  /** Who an export runs as: the caller's own enabled row, with the credential to check again before
    * the file is published.
    */
  private def requester(token: Option[String]): Either[Refused, ExportRequester] =
    for
      bearer    <- token.toRight(NoIdentity)
      principal <- principalOf(token)
      user      <- ProfileCaller.rowOf(sup, principal).flatMap(_.toRight(NoIdentity))
    yield principal match
      case RestCaller.Principal.Session(_) =>
        ExportRequester(
          user,
          ExportCredential.Session(canonical(bearer)),
          TokenRestriction.Unrestricted,
          tokenId = None
        )
      case RestCaller.Principal.Pat(p) =>
        ExportRequester(user, ExportCredential.ofTokenId(p.patId), p.restriction, Some(p.patId))

  /** Who reads exports, with the scope it was read from. A caller whose session names no row, as an
    * administrator of tenants who signed in to none of them, owns no export and still reads those
    * it administers; anyone else needs a row.
    */
  private def viewer(
      token: Option[String],
      scopeOf: SessionScope.Resolver
  ): Either[Refused, (ExportViewer, SessionScope)] =
    principalOf(token).flatMap(viewerOf(_, token, scopeOf))

  /** [[viewer]], for a `token` already resolved to `principal`. */
  private def viewerOf(
      principal: RestCaller.Principal,
      token: Option[String],
      scopeOf: SessionScope.Resolver
  ): Either[Refused, (ExportViewer, SessionScope)] =
    for
      row <- ProfileCaller.rowOf(sup, principal)
      scope = scopeOf(token)
      _ <- Either.cond(
        row.isDefined || scope.superuser || scope.manageableTenants.nonEmpty,
        (),
        NoIdentity
      )
    yield
      val onlyToken = principal match
        case RestCaller.Principal.Session(_) => None
        case RestCaller.Principal.Pat(p)     => ExportViewer.onlyTokenOf(p.restriction, p.patId)
      (ExportViewer(row.map(_.id), scope.superuser, scope.manages, onlyToken), scope)

  /** The token that makes the request, None for a sign-in. */
  private def tokenIdOf(principal: RestCaller.Principal): Option[String] = principal match
    case RestCaller.Principal.Session(_) => None
    case RestCaller.Principal.Pat(p)     => Some(p.patId)

  /** The id of the tenant `raw` names, for a caller who administers it: the scope is checked before
    * the name is looked up, so a refusal never says whether the tenant exists.
    */
  private def administered(scope: SessionScope, raw: String): Either[Refused, String] =
    TenantScopeCheck
      .forScope(scope, raw)
      .toLeft(())
      .flatMap(_ => HandlerResolvers.resolveTenantId(sup, raw).toRight(noTenant(raw)))

  /** Who writes a destination, and in which tenant. The service records what it is asked to do; a
    * caller refused here never reaches it, so that refusal is recorded here. The row names a tenant
    * only when the request did: the caller's free text never reaches it.
    */
  private def writer(
      token: Option[String],
      raw: String,
      action: String,
      scopeOf: SessionScope.Resolver
  ): Either[Refused, (ExportActor, String)] =
    administered(scopeOf(token), raw) match
      case Right(tenant) =>
        val (name, realm) = audit.actorOf(token)
        Right((ExportActor(name, realm, audit.actingPatId(token)), tenant))
      case Left(refusal) =>
        if refusal._1 == StatusCode.Forbidden then
          audit.rest(
            token,
            "control-plane",
            action,
            "denied",
            tenant = HandlerResolvers.resolveTenantId(sup, raw)
          )
        Left(refusal)

object ExportHandlers:

  /** The code every profile route answers when the credential names no user. */
  val NoIdentity: (StatusCode, ErrorResponse) =
    StatusCode.Unauthorized -> ErrorResponse(
      "no_session_identity",
      "exports need a session or a token that names a user"
    )

  private def noTenant(raw: String): (StatusCode, ErrorResponse) =
    StatusCode.NotFound -> ErrorResponse("tenant_not_found", s"tenant '$raw' is not registered")

  def errorOf(e: ExportError): (StatusCode, ErrorResponse) =
    import ExportError.Kind.*
    val status = e.kind match
      case BadRequest  => StatusCode.BadRequest
      case Forbidden   => StatusCode.Forbidden
      case NotFound    => StatusCode.NotFound
      case Conflict    => StatusCode.Conflict
      case Busy        => StatusCode.TooManyRequests
      case Unavailable => StatusCode.ServiceUnavailable
    status -> ErrorResponse(e.code, e.message, retryable = Option.when(e.retryable)(true))

  private def answered[A, B](r: Either[ExportError, A])(
      f: A => B
  ): Either[(StatusCode, ErrorResponse), B] = r.bimap(errorOf, f)

  private def at(ms: Long): Instant = Instant.ofEpochMilli(ms)

  private def jobResponse(j: ExportJob): ExportJobResponse = ExportJobResponse(dto(j))

  /** A job as everyone who may read it is answered it. Its error is the row's own: what a tenant's
    * user may not read never got there ([[ExportFailures.kept]]).
    */
  private def dto(j: ExportJob): ExportJobDto =
    ExportJobDto(
      id = j.id,
      tenant = j.tenantId,
      user = j.username,
      destination = j.destinationName,
      database = j.tenantDb,
      pool = j.pool,
      sql = j.sql,
      sqlTruncated = j.sqlCut,
      format = j.format.wire,
      spreadsheet = j.spreadsheet,
      status = j.status.wire,
      tries = j.tries,
      location = j.location,
      rows = j.rowCount,
      bytes = j.byteCount,
      errorCode = j.errorCode,
      error = j.error,
      createdAt = at(j.createdAt),
      finishedAt = j.finishedAt.map(at)
    )

  /** A destination as an answer carries it: never the secret, and only for `admin` the key id and
    * who created it, an admin's login name. Links that need a sign-in have no life of their own,
    * whatever an older manager stored beside them.
    */
  def destinationDto(d: ExportDestination, admin: Boolean): ExportDestinationDto =
    ExportDestinationDto(
      tenant = d.tenantId,
      name = d.name,
      location = d.location,
      endpoint = d.endpoint,
      region = d.region,
      urlStyle = d.urlStyle,
      maxBytes = d.maxBytes,
      linkSeconds = if d.signedInLinks then 0 else d.linkSeconds,
      signedInLinks = d.signedInLinks,
      accessKeyId = Option.when(admin)(d.accessKeyId),
      secretSet = true,
      createdAt = at(d.createdAt),
      updatedAt = at(d.updatedAt),
      createdBy = d.createdBy.filter(_ => admin)
    )

  private def listOf(ds: List[ExportDestination], admin: Boolean): ExportDestinationListResponse =
    ExportDestinationListResponse(ds.map(destinationDto(_, admin)))
