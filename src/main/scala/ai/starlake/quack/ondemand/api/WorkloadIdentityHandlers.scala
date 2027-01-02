package ai.starlake.quack.ondemand.api

import ai.starlake.quack.edge.config.WorkloadIdentityConfig
import ai.starlake.quack.edge.workload.{WorkloadCategory, WorkloadSignIn}
import ai.starlake.quack.model.{WorkloadIssuer, WorkloadKind, WorkloadMappingView}
import ai.starlake.quack.ondemand.{PoolSupervisor, SupervisorError}
import ai.starlake.quack.ondemand.auth.SessionScope
import ai.starlake.quack.ondemand.telemetry.{AuditActions, AuditRecorder}
import cats.effect.IO
import sttp.model.StatusCode

/** `POST /api/tenant/workload/...`: a tenant's workload issuers and mappings, and the dry run of a
  * proof, for superusers and the tenant's admins. Every call passes [[TenantScopeCheck]] before
  * anything else runs, the dry run included (its answer names the caller's cloud identity, the user
  * it maps to and the mapping); a tenant user's or a staff session never gets here (`apiKeyGuard`
  * answers `403 admin_required`) and holds no admin grant anyway. Every write and every dry run is
  * audited: `ok`, or `denied` when the scope check or the supervisor refuses it (with the refusal's
  * code as `reason`). A proof is never logged, recorded nor answered.
  */
final class WorkloadIdentityHandlers(
    sup: PoolSupervisor,
    config: WorkloadIdentityConfig,
    signIn: WorkloadSignIn,
    audit: AuditRecorder
):
  import WorkloadIdentityHandlers.*

  type Out[A] = IO[Either[(StatusCode, ErrorResponse), A]]

  /** `run` once the caller administers `tenant`; else `403 tenant_forbidden`, recorded as `denied`
    * under `action` (None for a read, which records nothing).
    */
  private def gated[A](apiKey: Option[String], tenant: String, action: Option[String])(
      scopeOf: SessionScope.Resolver
  )(run: => Out[A]): Out[A] =
    TenantScopeCheck.reject(apiKey, tenant)(scopeOf) match
      case Some(err) =>
        action.foreach(a => audit.rest(apiKey, Family, a, "denied", tenant = Some(tenant)))
        IO.pure(Left(err))
      case None => run

  /** The tenant's id, as audit rows key it: a superuser may spell it in capitals. */
  private def tenantId(tenant: String): String =
    sup.getTenant(tenant).map(_.id).getOrElse(tenant)

  /** A write's answer, audited: `ok` with the target and detail `shown` reads from the row, or
    * `denied` with the request's `target` and `detail` and the refusal's code as `reason`.
    */
  private def written[A, B](
      apiKey: Option[String],
      action: String,
      tenant: String,
      target: String,
      detail: Map[String, String]
  )(result: Either[SupervisorError, A])(
      shown: A => (String, Map[String, String], B)
  ): Either[(StatusCode, ErrorResponse), B] =
    result match
      case Left(e) =>
        val err = errorOf(e)
        audit.rest(
          apiKey,
          Family,
          action,
          "denied",
          tenant = Some(tenantId(tenant)),
          target = Some(target),
          detail = detail + ("reason" -> err._2.error)
        )
        Left(err)
      case Right(a) =>
        val (rowTarget, rowDetail, answer) = shown(a)
        audit.rest(
          apiKey,
          Family,
          action,
          "ok",
          tenant = Some(tenantId(tenant)),
          target = Some(rowTarget),
          detail = rowDetail
        )
        Right(answer)

  def listIssuers(req: WorkloadIssuerListRequest, apiKey: Option[String])(
      scopeOf: SessionScope.Resolver
  ): Out[WorkloadIssuerListResponse] =
    gated(apiKey, req.tenant, None)(scopeOf) {
      IO.blocking(sup.listWorkloadIssuers(req.tenant)).map {
        case Left(e)   => Left(errorOf(e))
        case Right(is) => Right(WorkloadIssuerListResponse(is.map(issuerDto), defaults))
      }
    }

  def createIssuer(req: WorkloadIssuerCreateRequest, apiKey: Option[String])(
      scopeOf: SessionScope.Resolver
  ): Out[WorkloadIssuerResponse] =
    val action = AuditActions.TenantWorkloadIssuerCreate
    gated(apiKey, req.tenant, Some(action))(scopeOf) {
      sup
        .createWorkloadIssuer(
          req.tenant,
          req.name,
          req.kind,
          req.config,
          req.audience,
          config.deploymentAudience
        )
        .map(r =>
          written(apiKey, action, req.tenant, req.name.trim, Map("kind" -> req.kind.trim))(r)(i =>
            (i.name, Map("kind" -> i.kind.wire), WorkloadIssuerResponse(issuerDto(i)))
          )
        )
    }

  def updateIssuer(req: WorkloadIssuerUpdateRequest, apiKey: Option[String])(
      scopeOf: SessionScope.Resolver
  ): Out[WorkloadIssuerResponse] =
    val action = AuditActions.TenantWorkloadIssuerUpdate
    gated(apiKey, req.tenant, Some(action))(scopeOf) {
      sup
        .updateWorkloadIssuer(
          req.tenant,
          req.name,
          req.config,
          req.audience,
          config.deploymentAudience
        )
        .map(r =>
          written(apiKey, action, req.tenant, req.name.trim, Map.empty)(r)(i =>
            (i.name, Map.empty, WorkloadIssuerResponse(issuerDto(i)))
          )
        )
    }

  def deleteIssuer(req: WorkloadIssuerDeleteRequest, apiKey: Option[String])(
      scopeOf: SessionScope.Resolver
  ): Out[WorkloadIssuerResponse] =
    val action = AuditActions.TenantWorkloadIssuerDelete
    gated(apiKey, req.tenant, Some(action))(scopeOf) {
      sup
        .deleteWorkloadIssuer(req.tenant, req.name)
        .map(r =>
          written(apiKey, action, req.tenant, req.name.trim, Map.empty)(r)(i =>
            (i.name, Map.empty, WorkloadIssuerResponse(issuerDto(i)))
          )
        )
    }

  def listMappings(req: WorkloadMappingListRequest, apiKey: Option[String])(
      scopeOf: SessionScope.Resolver
  ): Out[WorkloadMappingListResponse] =
    gated(apiKey, req.tenant, None)(scopeOf) {
      IO.blocking(sup.listWorkloadMappings(req.tenant)).map {
        case Left(e)   => Left(errorOf(e))
        case Right(ms) =>
          val kept = req.issuer.map(_.trim).filter(_.nonEmpty) match
            case None    => ms
            case Some(i) => ms.filter(_.issuerName.equalsIgnoreCase(i))
          Right(WorkloadMappingListResponse(kept.map(toDto)))
      }
    }

  def createMapping(req: WorkloadMappingCreateRequest, apiKey: Option[String])(
      scopeOf: SessionScope.Resolver
  ): Out[WorkloadMappingResponse] =
    val action = AuditActions.TenantWorkloadMappingCreate
    gated(apiKey, req.tenant, Some(action))(scopeOf) {
      sup
        .createWorkloadMapping(req.tenant, req.issuer, req.subject, req.user)
        .map(r =>
          written(
            apiKey,
            action,
            req.tenant,
            req.subject.trim,
            Map("issuer" -> req.issuer.trim, "user" -> req.user.trim)
          )(r)(v => (v.mapping.subject, shownMapping(v), WorkloadMappingResponse(toDto(v))))
        )
    }

  def deleteMapping(req: WorkloadMappingDeleteRequest, apiKey: Option[String])(
      scopeOf: SessionScope.Resolver
  ): Out[WorkloadMappingResponse] =
    val action = AuditActions.TenantWorkloadMappingDelete
    gated(apiKey, req.tenant, Some(action))(scopeOf) {
      sup
        .deleteWorkloadMapping(req.tenant, req.issuer, req.subject)
        .map(r =>
          written(apiKey, action, req.tenant, req.subject.trim, Map("issuer" -> req.issuer.trim))(
            r
          )(v => (v.mapping.subject, shownMapping(v), WorkloadMappingResponse(toDto(v))))
        )
    }

  /** A dry run of `proof` for the tenant: nothing opens, the proof is neither logged nor recorded.
    * The scope check comes first: the answer names the caller's identity and its user.
    */
  def check(req: WorkloadCheckRequest, apiKey: Option[String])(
      scopeOf: SessionScope.Resolver
  ): Out[WorkloadCheckResponse] =
    gated(apiKey, req.tenant, Some(AuditActions.TenantWorkloadCheck))(scopeOf) {
      IO.blocking(signIn.check(req.tenant, req.proof)).map { c =>
        audit.rest(
          apiKey,
          Family,
          AuditActions.TenantWorkloadCheck,
          "ok",
          tenant = Some(tenantId(req.tenant)),
          target = c.issuer,
          detail = Map("result" -> c.category.getOrElse("ok"))
        )
        Right(
          WorkloadCheckResponse(
            ok = c.ok,
            reason = c.category,
            explanation = c.category.map(WorkloadCategory.explain),
            issuer = c.issuer,
            subject = c.subject,
            caller = c.caller,
            user = c.user,
            mappingId = c.mappingId
          )
        )
      }
    }

  private def defaults: WorkloadDefaultsDto =
    WorkloadDefaultsDto(
      enabled = config.enabled,
      audience = config.deploymentAudience,
      awsRegions = config.awsRegionList,
      presets =
        config.presets.map(p => WorkloadPresetDto(p.name, p.kind, p.configJson, p.audience)),
      kinds = WorkloadKind.values.map(_.wire).toList.sorted
    )

  /** Named apart from the companion's `toDto`, which a class member of that name would shadow. */
  private def issuerDto(i: WorkloadIssuer): WorkloadIssuerDto =
    WorkloadIssuerDto(
      name = i.name,
      kind = i.kind.wire,
      config = i.config,
      issuerKey = i.issuerKey,
      audience = i.audience,
      effectiveAudience = i.audience.orElse(config.deploymentAudience),
      createdAt = i.createdAt,
      updatedAt = i.updatedAt
    )

object WorkloadIdentityHandlers:

  private val Family = "control-plane"

  def toDto(v: WorkloadMappingView): WorkloadMappingDto =
    WorkloadMappingDto(
      v.mapping.id,
      v.issuerName,
      v.mapping.subject,
      v.username,
      v.mapping.createdAt
    )

  /** A mapping's audit detail: its issuer's and its user's names. */
  private def shownMapping(v: WorkloadMappingView): Map[String, String] =
    Map("issuer" -> v.issuerName, "user" -> v.username)

  /** A supervisor refusal: its `<code>: <text>` message split, the status by its kind. */
  def errorOf(e: SupervisorError): (StatusCode, ErrorResponse) =
    val (code, text) = e.message.split(": ", 2) match
      case Array(c, t) if c.matches("[a-z_]+") => (Some(c), t)
      case _                                   => (None, e.message)
    e match
      case SupervisorError.NotFound(_) =>
        StatusCode.NotFound -> ErrorResponse(code.getOrElse("not_found"), text)
      case SupervisorError.AlreadyExists(_) | SupervisorError.Conflict(_) =>
        StatusCode.Conflict -> ErrorResponse(code.getOrElse("conflict"), text)
      case SupervisorError.InvalidArgument(_) =>
        StatusCode.BadRequest -> ErrorResponse(code.getOrElse("invalid_argument"), text)
      case other => StatusCode.InternalServerError -> ErrorResponse("internal", other.message)
