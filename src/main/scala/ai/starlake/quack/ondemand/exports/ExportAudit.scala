package ai.starlake.quack.ondemand.exports

import ai.starlake.quack.ondemand.telemetry.{AuditActions, AuditRecorder}

/** Audit rows of exports (decision 27): `export.start`, `export.finish` and `export.fail` carry the
  * destination's name, the object's location, the rows and the bytes, never a link; `export.open`
  * says who asked for the file (issue 592); destination writes are `tenant.export-destination.*`.
  * No detail key may hold a word the recorder refuses (`TelemetryStore`: password, secret, token,
  * ...).
  *
  * The outcome is one of the audit log's own words: `ok` for a start and a published export,
  * `error` for any other end, whose job status and code are in the detail (`status`, `reason`).
  */
final class ExportAudit(emit: ExportAudit.Event => Unit):
  import ExportAudit.Event

  private def jobDetail(j: ExportJob): Map[String, String] = Map(
    "export"      -> j.id,
    "destination" -> j.destinationName,
    "location"    -> j.location,
    "format"      -> j.format.wire,
    "database"    -> j.tenantDb,
    "pool"        -> j.pool
  )

  def started(j: ExportJob): Unit =
    job(j, AuditActions.ExportStart, "ok", Map.empty, j.patId)

  /** The end of `j`, written by whoever recorded it on the job's row: the runner, or the sweep. */
  def finished(j: ExportJob, o: ExportOutcome): Unit =
    val published = o.status == ExportStatus.Succeeded
    job(
      j,
      if published then AuditActions.ExportFinish else AuditActions.ExportFail,
      if published then "ok" else "error",
      Map("status" -> o.status.wire) ++ o.rowCount.map("rows" -> _.toString) ++
        o.byteCount.map("bytes" -> _.toString) ++ o.errorCode.map("reason" -> _),
      j.patId
    )

  /** `j`'s owner was given a link that downloads its file at once. `patId`: the token that asked,
    * None for a sign-in. The job's own is the one that started the export.
    */
  def opened(j: ExportJob, patId: Option[String]): Unit =
    job(j, AuditActions.ExportOpen, "ok", Map.empty, patId)

  private def job(
      j: ExportJob,
      action: String,
      outcome: String,
      extra: Map[String, String],
      patId: Option[String]
  ): Unit =
    emit(
      Event(
        "data-export",
        j.username,
        ExportAudit.TenantRealm,
        patId,
        action,
        outcome,
        j.tenantId,
        j.id,
        jobDetail(j) ++ extra
      )
    )

  /** A write of the tenant's destination `name`, in the family of every other tenant setting and in
    * the realm of whoever made it.
    */
  def destination(
      actor: ExportActor,
      action: String,
      outcome: String,
      tenant: String,
      name: String,
      detail: Map[String, String] = Map.empty
  ): Unit =
    emit(
      Event(
        "control-plane",
        actor.username,
        actor.realm,
        actor.patId,
        action,
        outcome,
        tenant,
        name,
        detail
      )
    )

object ExportAudit:
  /** The realm of a job's own events: only tenant users export. */
  private val TenantRealm = "tenant"

  /** `realm`: the actor's, as `AuditRecorder.actorOf` answers it. `patId`: the token the action was
    * made with, or the MCP OAuth grant, whose id stands there as it does for a grant's statements.
    */
  final case class Event(
      family: String,
      actor: String,
      realm: String,
      patId: Option[String],
      action: String,
      outcome: String,
      tenant: String,
      target: String,
      detail: Map[String, String]
  )

  def over(r: AuditRecorder): ExportAudit =
    new ExportAudit(e =>
      r.restAs(
        e.actor,
        e.realm,
        e.family,
        e.action,
        e.outcome,
        tenant = Some(e.tenant),
        target = Some(e.target),
        detail = e.detail,
        patId = e.patId
      )
    )
