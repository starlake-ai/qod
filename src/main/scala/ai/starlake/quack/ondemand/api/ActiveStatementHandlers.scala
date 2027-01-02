package ai.starlake.quack.ondemand.api

import ai.starlake.quack.edge.{
  ActiveStatement,
  ActiveStatementRegistry,
  StatementHistoryStore,
  StatementRecord
}
import ai.starlake.quack.edge.admin.AdminSqlParser
import ai.starlake.quack.ondemand.auth.SessionScope
import ai.starlake.quack.ondemand.state.ControlPlaneStore
import ai.starlake.quack.ondemand.telemetry.{
  AuditActions,
  AuditRecorder,
  EventJournal,
  StatementEvent
}
import cats.effect.IO
import io.circe.Codec
import io.circe.generic.semiauto.deriveCodec
import io.circe.syntax.*
import sttp.model.StatusCode

import java.time.{Duration, Instant}

/** qod_kill NOTIFY payload. `tenants = None` means an unrestricted (superuser) kill; `Some(list)`
  * restricts the kill to statements owned by one of those tenants, carrying the broadcaster's scope
  * to the owning replica.
  */
final case class KillBroadcast(id: String, tenants: Option[List[String]])

object KillBroadcast:
  given Codec[KillBroadcast] = deriveCodec
  val Channel                = "qod_kill"

  def encode(id: String, tenants: Option[List[String]]): String =
    KillBroadcast(id, tenants).asJson.noSpaces

/** qod_pat_kill NOTIFY payload: the pat ids just revoked (the full cascaded subtree). Matching a
  * pat id IS the authorization -- ids are unguessable surrogates and the set was revoked
  * server-side before the broadcast -- so unlike [[KillBroadcast]] no tenant scope travels along.
  */
final case class PatKillBroadcast(patIds: List[String])

object PatKillBroadcast:
  given Codec[PatKillBroadcast] = deriveCodec
  val Channel                   = "qod_pat_kill"

  /** Ids per NOTIFY payload. Postgres caps a NOTIFY payload at 8000 bytes; a pat id is fixed-width
    * (`pat-` + 32 hex = 36 bytes, ~39 with JSON quoting and comma), so 100 ids encode to about 4
    * KB, half the cap. Raise only after redoing that arithmetic.
    */
  private val BatchSize = 100

  def encode(patIds: Set[String]): String =
    PatKillBroadcast(patIds.toList.sorted).asJson.noSpaces

  def encodeBatches(patIds: Set[String]): List[String] =
    patIds.toList.sorted
      .grouped(BatchSize)
      .map(batch => encode(batch.toSet))
      .toList

object ActiveStatementHandlers:

  /** Runs `stop` on a blocking fiber of its own, so a stop that blocks delays nothing else. */
  def stopApart(stop: () => Unit): Unit =
    import cats.effect.unsafe.implicits.global
    IO.blocking(ActiveStatementRegistry.quietly(stop)).start.void.unsafeRunAndForget()

final class ActiveStatementHandlers(
    registry: ActiveStatementRegistry,
    history: StatementHistoryStore,
    journal: EventJournal,
    store: ControlPlaneStore,
    haEnabled: Boolean,
    audit: AuditRecorder = AuditRecorder.noop
):
  type Out[A] = IO[Either[(StatusCode, ErrorResponse), A]]

  private def tenantFilter(
      apiKey: Option[String],
      scopeOf: SessionScope.Resolver
  ): Option[Set[String]] =
    // No ?tenant= param on this surface: admins pin to their manageable set (a caller with
    // no resolvable credential to none), a superuser stays unrestricted.
    SessionScope.tenantsFilter(scopeOf(apiKey), requested = None)

  def list(apiKey: Option[String])(
      scopeOf: SessionScope.Resolver
  ): Out[ActiveStatementsResponse] =
    IO.delay {
      val filter = tenantFilter(apiKey, scopeOf)
      val now    = Instant.now()
      val infos  = registry
        .list()
        .filter(a => filter.forall(_.contains(a.tenant)))
        .map { a =>
          ActiveStatementInfo(
            id = a.id,
            user = a.user,
            tenant = a.tenant,
            pool = a.pool,
            nodeId = a.nodeId,
            sql = a.sql,
            startedAt = a.startedAt.toString,
            elapsedMs = math.max(0L, Duration.between(a.startedAt, now).toMillis)
          )
        }
      Right(ActiveStatementsResponse(infos))
    }

  def kill(req: KillStatementRequest, apiKey: Option[String])(
      scopeOf: SessionScope.Resolver
  ): Out[KillStatementResponse] =
    IO.blocking {
      val filter = tenantFilter(apiKey, scopeOf)
      registry.list().find(_.id == req.id) match
        case Some(s) if filter.exists(t => !t.contains(s.tenant)) =>
          // Cross-tenant: 404, never 403 (no existence leak across tenants).
          Left((StatusCode.NotFound, ErrorResponse("not_found", s"statement ${req.id} not found")))
        case Some(s) =>
          val status =
            if killAndRecord(req.id) then "accepted"
            else if registry.isCommitting(req.id) then "committing"
            else "already-completed"
          audit.rest(
            apiKey,
            "control-plane",
            AuditActions.StatementKill,
            "ok",
            tenant = Some(s.tenant),
            target = Some(req.id)
          )
          Right(KillStatementResponse(status))
        case None if haEnabled =>
          // Another replica may own it: fan out, carrying the caller's tenant scope.
          store.notifyListeners(
            KillBroadcast.Channel,
            KillBroadcast.encode(req.id, filter.map(_.toList))
          )
          audit.rest(
            apiKey,
            "control-plane",
            AuditActions.StatementKill,
            "ok",
            target = Some(req.id)
          )
          Right(KillStatementResponse("accepted"))
        case None =>
          Right(KillStatementResponse("already-completed"))
    }

  /** qod_kill channel receiver, wired into the HaCoordinator handler map by Main. It runs on the HA
    * tick, so the stop runs apart: a node that does not answer must not hold the leader lock's
    * tick.
    */
  def onKillBroadcast(payload: String): Unit =
    io.circe.parser.decode[KillBroadcast](payload) match
      case Left(_)   => ()
      case Right(kb) =>
        val owned   = registry.list().find(_.id == kb.id)
        val allowed = owned.exists(s => kb.tenants.forall(_.contains(s.tenant)))
        if allowed then
          killAndRecord(kb.id, ActiveStatementHandlers.stopApart)
          ()

  /** Revocation: kill the tokens' running statements and drop their FlightSQL sessions. Runs on the
    * replica that revoked and, through qod_pat_kill, on every other. Each stop runs apart
    * ([[ActiveStatementHandlers.stopApart]]): a node that does not answer its interrupt delays
    * neither the other statements nor what the caller does next. The replica that revoked receives
    * its own broadcast too, and one stop after the other would leave that broadcast statements to
    * take, which the count returned here would then miss.
    */
  def killByPats(patIds: Set[String]): Int =
    ai.starlake.quack.edge.ConnectionContext.dropByPats(patIds)
    val killed = registry.killByPats(patIds, ActiveStatementHandlers.stopApart)
    killed.foreach(recordKilled)
    killed.size

  /** qod_pat_kill channel receiver, wired into the HaCoordinator handler map by Main. */
  def onPatKillBroadcast(payload: String): Unit =
    io.circe.parser.decode[PatKillBroadcast](payload) match
      case Left(_)  => ()
      case Right(b) =>
        killByPats(b.patIds.toSet)
        ()

  private def killAndRecord(
      id: String,
      runStop: (() => Unit) => Unit = ActiveStatementRegistry.quietly
  ): Boolean =
    val killed = registry.kill(id, runStop)
    killed.foreach(recordKilled)
    killed.isDefined

  /** The statement time limit's sweep (GHSA-5px6-7m8w-p99q), run every second by `Main`: stops
    * every statement past its deadline as a kill does (the node interrupts it) and records each
    * listed one with status `timeout`, as a kill records `killed`. Returns how many it stopped.
    * `runStop` runs each one's stop: by default here, one after the other; `Main` starts each on a
    * fiber of its own ([[ActiveStatementHandlers.stopApart]]).
    */
  def expireOverdue(
      now: Instant = Instant.now(),
      runStop: (() => Unit) => Unit = ActiveStatementRegistry.quietly
  ): Int =
    // Every overdue statement is taken and recorded before any stop runs, and `runStop` runs each
    // (Main: each on a thread of its own), so a node that does not answer its interrupt holds no
    // other statement past its deadline.
    val overdue = registry.takeOverdue(now)
    overdue.foreach((s, _) => recordEnded(s, StatementEvent.TimedOut, now))
    overdue.foreach((_, stop) => runStop(stop))
    overdue.size

  private def recordKilled(s: ActiveStatement): Unit =
    recordEnded(s, StatementEvent.Killed, Instant.now())

  /** The stop's row, in the recent statements and in the stored history. It comes beside the
    * statement's own row (`ok` once its node answered, else `permanent` with the reason), which
    * alone counts in usage ([[StatementEvent.StopStatuses]]). A probe (not listed) is stopped like
    * any statement but leaves no row, as it records none when it ends by itself.
    */
  private def recordEnded(s: ActiveStatement, status: String, now: Instant): Unit =
    if s.listed then
      // As on the statement's own row: an admin statement can hold a password.
      val sql = if AdminSqlParser.claims(s.sql) then AdminSqlParser.RedactedPlaceholder else s.sql
      val durationMs = math.max(0L, Duration.between(s.startedAt, now).toMillis)
      history.record(
        StatementRecord(
          ts = now,
          user = s.user,
          tenant = s.tenant,
          pool = s.pool,
          nodeId = s.nodeId,
          sql = sql,
          durationMs = durationMs,
          status = status,
          error = None
        )
      )
      journal.offerStatement(
        StatementEvent(
          ts = now,
          username = s.user,
          tenant = s.tenant,
          pool = s.pool,
          nodeId = s.nodeId,
          sql = sql.take(500),
          durationMs = durationMs,
          prepareMs = None,
          status = status,
          error = None,
          patId = s.patId,
          tenantDb = s.tenantDb
        )
      )
