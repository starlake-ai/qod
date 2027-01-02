package ai.starlake.quack.ondemand.api

import ai.starlake.quack.ExportConfig
import ai.starlake.quack.edge.adapter.NodeLoadTracker
import ai.starlake.quack.edge.auth.AuthenticatedProfile
import ai.starlake.quack.model.{Tenant, TenantDb}
import ai.starlake.quack.ondemand.{ManagerServer, PoolSupervisor}
import ai.starlake.quack.ondemand.api.Dtos.given
import ai.starlake.quack.ondemand.auth.{PatPrincipal, SessionScope, TokenRestriction}
import ai.starlake.quack.ondemand.exports.*
import ai.starlake.quack.ondemand.runtime.testkit.StubQuackBackend
import ai.starlake.quack.ondemand.state.{ControlPlaneStore, InMemoryControlPlaneStore, RbacUser}
import ai.starlake.quack.ondemand.storage.ManagedBucketMask
import ai.starlake.quack.ondemand.telemetry.testkit.RecordingTelemetryStore
import ai.starlake.quack.ondemand.telemetry.{AuditActions, AuditEvent, AuditRecorder}
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import io.circe.Json
import io.circe.parser.parse
import io.circe.syntax.*
import org.http4s.headers.`Content-Type`
import org.http4s.{MediaType, Method, Request, Response, Uri}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import sttp.model.StatusCode

import java.lang.reflect.{InvocationHandler, InvocationTargetException, Proxy}
import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger
import scala.reflect.ClassTag
import scala.concurrent.duration.*

class ExportHandlersSpec extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val Secret = "s3cr3t-of-finance"

  private var open: List[World] = Nil

  override def afterEach(): Unit =
    open.foreach(_.exports.close())
    open = Nil

  private def world(): World =
    val w = new World
    open = w :: open
    w

  /** Tenants acme (alice, bob, a disabled user, and its admin carol) and globex, displayed as
    * "Finance" (its admin gina), and the superuser root. Sessions are `<user>-tok`; `token` makes a
    * personal access token.
    */
  private final class World:
    /** Every reading of a credential, of its scope, of the control plane and of the exports. */
    val reads = new AtomicInteger(0)

    /** `inner`, each call counted in [[reads]]. */
    private def counted[A <: AnyRef](inner: A)(using shape: ClassTag[A]): A =
      val call: InvocationHandler = (_, method, args) =>
        reads.incrementAndGet()
        try method.invoke(inner, args*)
        catch case e: InvocationTargetException => throw e.getCause
      Proxy
        .newProxyInstance(getClass.getClassLoader, Array(shape.runtimeClass), call)
        .asInstanceOf[A]

    val store = new InMemoryControlPlaneStore()
    val sup   = new PoolSupervisor(
      StubQuackBackend.noop(),
      new NodeLoadTracker,
      counted[ControlPlaneStore](store),
      defaultMetastore = Map("pgHost" -> "pg.qod.internal", "pgPort" -> "5432")
    )
    sup.restore()
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup.createTenant(Tenant("globex", displayName = "Finance")).unsafeRunSync()

    private def user(tenant: Option[String], name: String, kind: String, enabled: Boolean = true) =
      name -> RbacUser(
        store.upsertUserWithHash(tenant, name, "x", kind, enabled = enabled),
        tenant,
        name,
        kind
      )

    val users: Map[String, RbacUser] = Map(
      user(Some("acme"), "alice", "user"),
      user(Some("acme"), "bob", "user"),
      user(Some("acme"), "off", "user", enabled = false),
      user(Some("acme"), "carol", "admin"),
      user(Some("globex"), "gina", "admin"),
      user(None, "root", "admin")
    )

    /** What a user's own standing gives, before any restriction of a token. */
    private def standing(u: RbacUser): SessionScope =
      if u.kind != "admin" then SessionScope.NoAccess
      else u.tenant.fold(SessionScope.Superuser)(t => SessionScope(false, Set(t)))

    private def session(name: String, tenant: Option[String], scope: SessionScope) =
      SessionTokenStore.Session(
        AuthenticatedProfile(name, "user", Set.empty, Map.empty, "db", tenant),
        scope,
        Instant.now()
      )

    private val sessions: Map[String, SessionTokenStore.Session] =
      users.values
        .map(u => s"${u.username}-tok" -> session(u.username, u.tenant, standing(u)))
        .toMap ++
        Map(
          // Signed in through an identity provider under a name no row has.
          "sso-root-tok"  -> session("root@corp.example", None, SessionScope.Superuser),
          "sso-alice-tok" -> session("alice@corp.example", Some("acme"), SessionScope.NoAccess),
          // Matched by a verified email: the session's own name is no user's, its account is.
          "sso-carol-tok" -> session(
            "carol@corp.example",
            Some("acme"),
            SessionScope(false, Set("acme"))
          ).copy(binding = Some(SessionTokenStore.SessionBinding("carol", "standing")))
        )

    @volatile private var pats = Map.empty[String, PatPrincipal]

    /** A token of `name` under `restriction`, resolved as MCP reads it: a `tools` axis leaves its
      * owner's admin standing there, which `scopeOf`, the API's view, drops.
      */
    def token(name: String, id: String, restriction: TokenRestriction): String =
      val scope  = if restriction.dropsAdmin then SessionScope.NoAccess else standing(users(name))
      val bearer = s"qod_pat_$id"
      pats += bearer -> PatPrincipal(users(name), id, scope, scope.superuser, restriction)
      bearer

    /** The credential resolutions a request made, and the readings of its scope. */
    val resolved = new AtomicInteger(0)
    val scoped   = new AtomicInteger(0)

    val scopeOf: SessionScope.Resolver = t =>
      reads.incrementAndGet()
      scoped.incrementAndGet()
      t.flatMap(sessions.get)
        .map(_.scope)
        .orElse(
          t.flatMap(pats.get)
            .map(p => if p.restriction.dropsAdminOnApi then SessionScope.NoAccess else p.scope)
        )
        .getOrElse(SessionScope.NoAccess)

    val rows          = new RecordingTelemetryStore
    private val audit = new AuditRecorder(
      rows,
      t =>
        reads.incrementAndGet()
        sessions
          .get(t)
          .orElse(pats.get(t).map(p => session(p.user.username, p.user.tenant, p.scope)))
      ,
      // The manager's own resolves the token again.
      patIdOf = t =>
        reads.incrementAndGet()
        resolved.incrementAndGet()
        pats.get(t).map(_.patId)
    )
    def events(action: String): List[AuditEvent] = rows.events.toList.filter(_.action == action)

    val exports =
      new TestExports(ExportAudit.over(audit), seenAs = s => counted[ExportStore](s))
    val h = new ExportHandlers(
      exports.service,
      RestCaller(
        sessionOf = t => {
          reads.incrementAndGet()
          resolved.incrementAndGet()
          sessions.get(t)
        },
        patOf = t => pats.get(t)
      ),
      sup,
      canonical = t => s"canonical-$t",
      audit
    )

    def add(token: String, tenant: String = "acme", name: String = "finance") =
      run(h.tenantAdd(destination(tenant, name), Some(token))(scopeOf))
    def update(token: String, req: TenantExportDestinationUpdateRequest) =
      run(h.tenantUpdate(req, Some(token))(scopeOf))
    def remove(token: String, tenant: String = "acme") =
      run(
        h.tenantRemove(TenantExportDestinationRemoveRequest(tenant, "finance"), Some(token))(
          scopeOf
        )
      )
    def destinationsOf(token: String, tenant: String = "acme") =
      run(h.tenantList(TenantExportDestinationListRequest(tenant), Some(token))(scopeOf))
    def start(token: String, sql: String = "SELECT 1 AS x", database: String = "sales") =
      run(h.start(ExportStartRequest(database, None, sql, "finance"), Some(token)))
    def get(token: String, id: String)    = run(h.get(ExportIdRequest(id), Some(token))(scopeOf))
    def cancel(token: String, id: String) =
      run(h.cancel(ExportIdRequest(id), Some(token))(scopeOf))
    def link(token: String, id: String) = run(h.link(ExportIdRequest(id), Some(token))(scopeOf))
    def open(token: String, id: String) = run(h.open(ExportIdRequest(id), Some(token))(scopeOf))
    def list(token: String, tenant: Option[String] = None) =
      run(h.list(ExportListRequest(tenant), Some(token))(scopeOf))
    def ids(token: String, tenant: Option[String] = None): List[String] =
      ok(list(token, tenant)).exports.map(_.id)

    /** An export that has published its file. */
    def published(token: String, sql: String = "SELECT 1 AS x"): String =
      val id = ok(start(token, sql)).job.id
      exports.awaitEnd(id).status shouldBe ExportStatus.Succeeded
      id

  private def destination(tenant: String = "acme", name: String = "finance") =
    TenantExportDestinationAddRequest(
      tenant,
      name,
      s"s3://exports/$tenant/$name/",
      "AKIAEXAMPLE",
      Secret
    )

  private def run[A](io: IO[A]): A = io.unsafeRunTimed(30.seconds).getOrElse(fail("no answer"))

  private def ok[A](r: Either[(StatusCode, ErrorResponse), A]): A =
    r.fold((s, e) => fail(s"$s $e"), identity)

  private def code[A](r: Either[(StatusCode, ErrorResponse), A]): (Int, String) =
    r.fold((s, e) => (s.code, e.error), a => fail(s"expected a refusal, got $a"))

  private val OnSales = TokenRestriction.Unrestricted.copy(databases = Some(Set("sales")))

  private val DestinationWrites = List(
    AuditActions.TenantExportDestinationAdd,
    AuditActions.TenantExportDestinationUpdate,
    AuditActions.TenantExportDestinationRemove
  )

  /** Each of the four destination routes, called for `tenant`. */
  private def everyRoute(
      w: World,
      token: String,
      tenant: String
  ): List[(String, Either[(StatusCode, ErrorResponse), Any])] =
    List(
      "list"   -> w.destinationsOf(token, tenant),
      "add"    -> w.add(token, tenant),
      "update" -> w.update(
        token,
        TenantExportDestinationUpdateRequest(tenant, "finance", linkSeconds = Some(60))
      ),
      "remove" -> w.remove(token, tenant)
    )

  // ---------------------------------------------------------------- destinations

  "the destination routes" should "be the tenant's admins' only and never answer the secret" in {
    val w     = world()
    val added = ok(w.add("carol-tok"))
    (added.secretSet, added.accessKeyId, added.createdBy) shouldBe
      ((true, Some("AKIAEXAMPLE"), Some("carol")))
    val updated = ok(
      w.update(
        "carol-tok",
        TenantExportDestinationUpdateRequest("acme", "finance", secretAccessKey = Some(Secret))
      )
    )
    val listed  = ok(w.destinationsOf("root-tok"))
    val mine    = ok(run(w.h.destinations(ExportDestinationsRequest(), Some("alice-tok"))))
    val removed = ok(w.remove("carol-tok"))
    listed.destinations.map(_.accessKeyId) shouldBe List(Some("AKIAEXAMPLE"))
    listed.destinations.map(_.createdBy) shouldBe List(Some("carol"))
    mine.destinations.map(d => (d.name, d.secretSet, d.accessKeyId, d.createdBy)) shouldBe
      List(("finance", true, None, None))
    List(added.asJson, updated.asJson, listed.asJson, mine.asJson, removed.asJson).foreach { j =>
      j.noSpaces should not include Secret
      j.noSpaces should include("\"secretSet\":true")
    }
    mine.asJson.noSpaces should (not include "AKIAEXAMPLE" and not include "carol")
    destination().toString should not include Secret
    TenantExportDestinationUpdateRequest(
      "acme",
      "finance",
      secretAccessKey = Some(Secret)
    ).toString should not include Secret
  }

  it should "tell a user the limits as they apply, and an admin the stored ones" in {
    val w        = world()
    val (mb, hr) = (1L << 20, 3600)
    // Stored while the manager's own limits were higher.
    List(("high", Some(1L << 50), 7 * 24 * hr), ("low", Some(mb), 60), ("none", None, 0)).foreach {
      (name, maxBytes, linkSeconds) =>
        val added = ok(w.add("carol-tok", name = name))
        val row   = w.exports.store.destination("acme", added.name).get
        w.exports.store.updateDestination(
          row.copy(maxBytes = maxBytes, linkSeconds = linkSeconds, updatedAt = row.updatedAt + 1),
          row.updatedAt
        ) shouldBe a[ExportStore.Update.Updated]
    }
    def limits(r: ExportDestinationListResponse) =
      r.destinations.map(d => d.name -> (d.maxBytes, d.linkSeconds)).toMap
    val manager = ExportConfig(enabled = true)
    limits(ok(run(w.h.destinations(ExportDestinationsRequest(), Some("alice-tok"))))) shouldBe Map(
      "high" -> (Some(manager.maxBytes), manager.maxLinkSec),
      "low"  -> (Some(mb), 60),
      "none" -> (Some(manager.maxBytes), 0)
    )
    limits(ok(w.destinationsOf("carol-tok"))) shouldBe
      Map("high" -> (Some(1L << 50), 7 * 24 * hr), "low" -> (Some(mb), 60), "none" -> (None, 0))
  }

  it should "refuse a caller without an admin grant on the tenant, and store nothing" in {
    val w = world()
    // Another tenant's admin, a tenant user, and a tenant that does not exist all read alike.
    for (token, tenant) <- List(
        "gina-tok"  -> "acme",
        "alice-tok" -> "acme",
        "carol-tok" -> "globex",
        "carol-tok" -> "nowhere"
      )
    do
      everyRoute(w, token, tenant).foreach { (route, r) =>
        withClue(s"$route on $tenant as $token: ")(code(r) shouldBe ((403, "tenant_forbidden")))
      }
    w.exports.store.listDestinations("acme") shouldBe Nil
    w.exports.store.listDestinations("globex") shouldBe Nil
  }

  it should "find a tenant by its id in any letter case, and by nothing else (R1)" in {
    val w     = world()
    val added = ok(w.add("carol-tok", tenant = "ACME"))
    added.tenant shouldBe "acme"
    w.exports.store.listDestinations("acme").map(_.name) shouldBe List("finance")
    ok(w.destinationsOf("carol-tok", "Acme")).destinations.map(_.name) shouldBe List("finance")
    val limit = TenantExportDestinationUpdateRequest("ACME", "finance", linkSeconds = Some(60))
    ok(w.update("carol-tok", limit)).linkSeconds shouldBe 60
    val export1 = w.published("alice-tok")
    w.ids("carol-tok", Some("ACME")) shouldBe List(export1)
    ok(w.remove("root-tok", "ACME")).tenant shouldBe "acme"
    w.exports.store.listDestinations("acme") shouldBe Nil
    // Only who may ask about every tenant learns that one does not exist. "Finance" is a display
    // name, of globex.
    for tenant <- List("nowhere", "Finance", " acme ") do
      everyRoute(w, "root-tok", tenant).foreach { (route, r) =>
        withClue(s"$route on '$tenant': ")(code(r) shouldBe ((404, "tenant_not_found")))
      }
      code(w.list("root-tok", Some(tenant))) shouldBe ((404, "tenant_not_found"))
      code(w.list("carol-tok", Some(tenant))) shouldBe ((403, "tenant_forbidden"))
    w.events(AuditActions.TenantExportDestinationAdd).map(_.outcome) shouldBe List("ok")
  }

  it should "record a refused write as denied, under who asked (R2)" in {
    val w = world()
    everyRoute(w, "gina-tok", "ACME").foreach((_, r) =>
      code(r) shouldBe ((403, "tenant_forbidden"))
    )
    // A name no tenant has: the caller's text stays out of the log.
    everyRoute(w, "gina-tok", "nowhere")
    w.rows.events.toList.map(_.action) shouldBe DestinationWrites ++ DestinationWrites
    w.rows.events.toList.foreach { e =>
      (e.family, e.outcome, e.actor, e.actorRealm) shouldBe
        (("control-plane", "denied", "gina", "tenant"))
    }
    w.rows.events.toList.map(_.tenant) shouldBe
      List.fill(3)(Some("acme")) ++ List.fill(3)(None)
  }

  it should "record a write under the actor, the realm and the token the recorder reads (R3)" in {
    val w   = world()
    val pat = w.token("carol", "pat-carol", TokenRestriction.Unrestricted)
    ok(w.add("root-tok"))
    ok(w.remove(pat))
    code(w.remove("carol-tok")) shouldBe ((404, "destination_not_found"))
    w.rows.events.toList.map(e =>
      (e.action, e.outcome, e.actor, e.actorRealm, e.patId, e.tenant, e.target)
    ) shouldBe List(
      (DestinationWrites(0), "ok", "root", "system", None, Some("acme"), Some("finance")),
      (
        DestinationWrites(2),
        "ok",
        "carol",
        "tenant",
        Some("pat-carol"),
        Some("acme"),
        Some("finance")
      ),
      (DestinationWrites(2), "denied", "carol", "tenant", None, Some("acme"), Some("finance"))
    )
  }

  // ---------------------------------------------------------------- jobs

  "the export routes" should "answer the job, map refusals and keep a job to its viewers" in {
    val w = world()
    ok(w.add("carol-tok"))
    val started = ok(w.start("alice-tok", s"SELECT ${TestExports.Held} AS x")).job
    (started.status, started.user, started.tenant, started.database, started.pool) shouldBe
      (("running", "alice", "acme", "sales", "bi"))
    (started.format, started.spreadsheet, started.finishedAt) shouldBe (("csv", false, None))
    code(w.start("bob-tok", "DELETE FROM t")) shouldBe ((400, "select_required"))
    code(w.start("alice-tok")) shouldBe ((409, "export_running"))
    code(w.get("bob-tok", started.id)) shouldBe ((404, "export_not_found"))
    code(w.cancel("bob-tok", started.id)) shouldBe ((404, "export_not_found"))
    ok(w.get("carol-tok", started.id)).job.user shouldBe "alice"
    code(w.cancel("carol-tok", started.id)) shouldBe ((403, "owner_only"))
    code(w.get("gina-tok", started.id)) shouldBe ((404, "export_not_found"))
    ok(w.get("root-tok", started.id)).job.id shouldBe started.id
    ok(w.cancel("alice-tok", started.id)).job.id shouldBe started.id
    w.exports.awaitEnd(started.id)
    ok(w.get("alice-tok", started.id)).job.status shouldBe "cancelled"
    code(w.cancel("alice-tok", started.id)) shouldBe ((409, "export_finished"))
  }

  it should "need a live credential that names an enabled user" in {
    val w = world()
    ok(w.add("carol-tok"))
    def all(token: Option[String]): List[Either[(StatusCode, ErrorResponse), Any]] = List(
      run(w.h.start(ExportStartRequest("sales", None, "SELECT 1", "finance"), token)),
      run(w.h.get(ExportIdRequest("exp-1"), token)(w.scopeOf)),
      run(w.h.list(ExportListRequest(), token)(w.scopeOf)),
      run(w.h.cancel(ExportIdRequest("exp-1"), token)(w.scopeOf)),
      run(w.h.link(ExportIdRequest("exp-1"), token)(w.scopeOf)),
      run(w.h.open(ExportIdRequest("exp-1"), token)(w.scopeOf)),
      run(w.h.destinations(ExportDestinationsRequest(), token))
    )
    for token <- List(None, Some("gone-tok"), Some("sso-alice-tok")) do
      all(token).map(code(_)) shouldBe List.fill(7)((401, "no_session_identity"))
    all(Some("off-tok")).map(code(_)) shouldBe List.fill(7)((403, "account_disabled"))
  }

  it should "let an admin whose session names no row read, never start" in {
    val w = world()
    ok(w.add("carol-tok"))
    val id = w.published("alice-tok")
    w.ids("sso-root-tok") shouldBe Nil
    w.ids("sso-root-tok", Some("acme")) shouldBe List(id)
    ok(w.get("sso-root-tok", id)).job.id shouldBe id
    code(w.link("sso-root-tok", id)) shouldBe ((403, "owner_only"))
    code(w.start("sso-root-tok")) shouldBe ((401, "no_session_identity"))
    code(w.start("root-tok")) shouldBe ((403, "tenant_user_required"))
    ok(run(w.h.destinations(ExportDestinationsRequest(), Some("root-tok")))).destinations shouldBe
      Nil
  }

  it should "resolve the credential and its scope once a request (R5)" in {
    val w = world()
    ok(w.add("carol-tok"))
    val id                                   = w.published("alice-tok")
    def counted(request: => Any): (Int, Int) =
      w.resolved.set(0)
      w.scoped.set(0)
      request
      (w.resolved.get, w.scoped.get)
    counted(w.start("alice-tok")) shouldBe ((1, 0))
    counted(w.get("alice-tok", id)) shouldBe ((1, 1))
    counted(w.list("alice-tok")) shouldBe ((1, 1))
    counted(w.list("carol-tok", Some("acme"))) shouldBe ((1, 1))
    counted(w.link("alice-tok", id)) shouldBe ((1, 1))
    counted(w.open("alice-tok", id)) shouldBe ((1, 1))
    // The token its audit row names is the one resolved already.
    val pat = w.token("alice", "pat-alice", TokenRestriction.Unrestricted)
    counted(ok(w.open(pat, id))) shouldBe ((1, 1))
  }

  "every route" should "read nothing until it runs, so never on the caller's thread (R5)" in {
    val w     = world()
    val token = Some(w.token("carol", "pat-carol", TokenRestriction.Unrestricted))
    val byId  = ExportIdRequest(ExportJob.newId())
    def calls(token: Option[String]): List[(String, () => IO[Any])] = List(
      "start" -> (() => w.h.start(ExportStartRequest("sales", None, "SELECT 1", "finance"), token)),
      "get"   -> (() => w.h.get(byId, token)(w.scopeOf)),
      "list"  -> (() => w.h.list(ExportListRequest(), token)(w.scopeOf)),
      "list tenant"  -> (() => w.h.list(ExportListRequest(Some("acme")), token)(w.scopeOf)),
      "cancel"       -> (() => w.h.cancel(byId, token)(w.scopeOf)),
      "link"         -> (() => w.h.link(byId, token)(w.scopeOf)),
      "open"         -> (() => w.h.open(byId, token)(w.scopeOf)),
      "destinations" -> (() => w.h.destinations(ExportDestinationsRequest(), token)),
      "tenant list"  -> (() =>
        w.h.tenantList(TenantExportDestinationListRequest("acme"), token)(w.scopeOf)
      ),
      "tenant add"    -> (() => w.h.tenantAdd(destination(), token)(w.scopeOf)),
      "tenant update" -> (() =>
        w.h.tenantUpdate(TenantExportDestinationUpdateRequest("acme", "finance"), token)(w.scopeOf)
      ),
      "tenant remove" -> (() =>
        w.h.tenantRemove(TenantExportDestinationRemoveRequest("acme", "finance"), token)(w.scopeOf)
      )
    )
    for
      who          <- List(token, Some("carol-tok"))
      (name, call) <- calls(who)
    do
      w.reads.set(0)
      val built = call()
      withClue(s"$name, built: ")(w.reads.get shouldBe 0)
      // The readings are counted at all: the same call, run.
      run(built)
      withClue(s"$name, run: ")(w.reads.get should be > 0)
  }

  "the export routes" should "start as the session's canonical token, or as the token's own id" in {
    val w = world()
    ok(w.add("carol-tok"))
    w.published("alice-tok")
    w.exports.sessionsRechecked shouldBe List("canonical-alice-tok")
    val byToken = w.published(w.token("alice", "pat-1", OnSales))
    w.exports.sessionsRechecked shouldBe List("canonical-alice-tok")
    w.exports.store.job(byToken).get.patId shouldBe Some("pat-1")
    // The token's own restriction holds.
    code(w.start(w.token("alice", "pat-1", OnSales), database = "hr")) shouldBe
      ((403, "not_permitted"))
  }

  it should "keep a narrowed token to the exports it started (R4)" in {
    val w = world()
    ok(w.add("carol-tok"))
    val bySession = w.published("alice-tok")
    val narrow    = w.token("alice", "pat-sales", OnSales)
    val byToken   = w.published(narrow)
    val held      = ok(w.start("alice-tok", s"SELECT ${TestExports.Held} AS x")).job.id
    w.ids(narrow) shouldBe List(byToken)
    ok(w.get(narrow, byToken)).job.id shouldBe byToken
    ok(w.link(narrow, byToken)).url should include(w.exports.store.job(byToken).get.key)
    ok(w.open(narrow, byToken)).url should include(w.exports.store.job(byToken).get.key)
    for id <- List(bySession, held) do
      code(w.get(narrow, id)) shouldBe ((404, "export_not_found"))
      code(w.link(narrow, id)) shouldBe ((404, "export_not_found"))
      code(w.open(narrow, id)) shouldBe ((404, "export_not_found"))
      code(w.cancel(narrow, id)) shouldBe ((404, "export_not_found"))
    w.exports.store.job(held).get.cancelRequested shouldBe false
    // Another token as narrow reaches neither; one that reads what its owner reads, and the
    // owner's session, reach all three.
    w.ids(w.token("alice", "pat-other", OnSales)) shouldBe Nil
    val whole = w.token("alice", "pat-whole", TokenRestriction.Unrestricted)
    for viewer <- List(whole, "alice-tok") do
      w.ids(viewer).toSet shouldBe Set(bySession, byToken, held)
      ok(w.get(viewer, bySession)).job.id shouldBe bySession
      ok(w.link(viewer, bySession)).url should include(w.exports.store.job(bySession).get.key)
    ok(w.cancel(whole, held))
    w.exports.awaitEnd(held).status shouldBe ExportStatus.Cancelled
  }

  it should "let an RO token start and read as its owner, and hold a DDL one to its own (decision 10)" in {
    val w = world()
    ok(w.add("carol-tok"))
    val bySession = w.published("alice-tok")
    val ro        =
      w.token("alice", "pat-ro", TokenRestriction.Unrestricted.copy(verbCeiling = Some("RO")))
    val ddl =
      w.token("alice", "pat-ddl", TokenRestriction.Unrestricted.copy(verbCeiling = Some("DDL")))
    val byRo  = w.published(ro)
    val byDdl = w.published(ddl)
    w.ids(ro).toSet shouldBe Set(bySession, byRo, byDdl)
    ok(w.get(ro, bySession)).job.id shouldBe bySession
    ok(w.link(ro, bySession)).url should include(w.exports.store.job(bySession).get.key)
    ok(w.open(ro, bySession)).url should include(w.exports.store.job(bySession).get.key)
    // A ceiling that covers no read reads nothing its owner made without it.
    w.ids(ddl) shouldBe List(byDdl)
    ok(w.get(ddl, byDdl)).job.id shouldBe byDdl
    for id <- List(bySession, byRo) do
      code(w.get(ddl, id)) shouldBe ((404, "export_not_found"))
      code(w.link(ddl, id)) shouldBe ((404, "export_not_found"))
  }

  it should "cut a long statement in a listing only, and say so (R10)" in {
    val w = world()
    ok(w.add("carol-tok"))
    val long    = "SELECT 1 AS x" + " " * ExportJob.ListedSqlChars + "-- end"
    val started = ok(w.start("alice-tok", long)).job
    (started.sql, started.sqlTruncated) shouldBe ((long, false))
    w.exports.awaitEnd(started.id)
    val short = w.published("alice-tok")
    ok(w.list("alice-tok")).exports.map(j => (j.id, j.sql, j.sqlTruncated)).toSet shouldBe Set(
      (started.id, long.take(ExportJob.ListedSqlChars), true),
      (short, "SELECT 1 AS x", false)
    )
    val whole = ok(w.get("alice-tok", started.id)).job
    (whole.sql, whole.sqlTruncated) shouldBe ((long, false))
    val held      = ok(w.start("alice-tok", s"SELECT ${TestExports.Held} AS x" + long.drop(13))).job
    val cancelled = ok(w.cancel("alice-tok", held.id)).job
    (cancelled.sql, cancelled.sqlTruncated) shouldBe ((held.sql, false))
    held.sql.length should be > ExportJob.ListedSqlChars
  }

  it should "read a right guess of the managed bucket as a wrong one, listed and got (P2)" in {
    val w = world()
    ok(w.add("carol-tok"))
    val like = w.published("alice-tok")
    val mask = ManagedBucketMask("qod-managed", "https://minio.internal:9000", "managed-storage")

    /** `body` as `ManagerServer` answers it to a tenant user. */
    def shown(path: String, sent: Json, body: Json): Json =
      val said = ManagerServer.requestText(
        Request[IO](Method.POST, Uri.unsafeFromString(path)),
        sent.noSpaces.getBytes("UTF-8")
      )
      val answer = Response[IO]()
        .withEntity(body.noSpaces)
        .withContentType(`Content-Type`(MediaType.application.json))
      parse(
        run(
          ManagerServer
            .withManagedBucketMasked(mask, Method.POST, said)(answer)
            .flatMap(_.as[String])
        )
      ).fold(e => fail(e.message), identity)

    /** What a failed export reads as, listed and got, whose statement names a file of `bucket`
      * after `pad` and whose error quotes that name, beside a location of the system's own.
      */
    def reads(bucket: String, pad: String): List[(String, Boolean, String, Option[String])] =
      val file = s"s3://$bucket/acme/x.parquet"
      val id   = w.exports.failedLike(
        like,
        s"SELECT * /* $pad */ FROM '$file'",
        "refused",
        s"cannot read '$file' beside 's3://qod-managed/acme_sales-0123abcd/a.parquet'"
      )
      val listed = shown(
        "/api/export/list",
        ExportListRequest(None).asJson,
        ok(w.list("alice-tok")).asJson
      ).hcursor.downField("exports").values.get.find(_.hcursor.get[String]("id") == Right(id)).get
      val got = shown(
        "/api/export/get",
        ExportIdRequest(id).asJson,
        ok(w.get("alice-tok", id)).asJson
      ).hcursor.downField("job").focus.get
      List(listed, got).map { j =>
        val c = j.hcursor
        (
          c.get[String]("sql").toOption.get.replace(bucket, "<guess>"),
          c.get[Boolean]("sqlTruncated").toOption.get,
          c.get[String]("errorCode").toOption.get,
          c.get[Option[String]]("error").toOption.get.map(_.replace(bucket, "<guess>"))
        )
      }

    val text = Some(
      "cannot read 's3://<guess>/acme/x.parquet' beside " +
        "'s3://managed-storage/acme_sales-0123abcd/a.parquet'"
    )
    for pad <- List("short", "x" * ExportJob.ListedSqlChars) do
      withClue(s"${pad.length} characters before the location: ") {
        val right = reads("qod-managed", pad)
        right shouldBe reads("qod-guessed", pad)
        val cut = pad.length >= ExportJob.ListedSqlChars
        right.map((_, truncated, code, error) => (truncated, code, error)) shouldBe
          List((cut, "refused", if cut then None else text), (false, "refused", text))
      }
  }

  it should "give a tenant admin's narrowed token no admin standing (R11)" in {
    val w = world()
    ok(w.add("carol-tok"))
    val alices = w.published("alice-tok")
    val narrow = List(
      w.token("carol", "pat-db", OnSales),
      // MCP leaves this one its admin tools; the API does not.
      w.token(
        "carol",
        "pat-tools",
        TokenRestriction.Unrestricted.copy(tools = Some(Set(ExportService.ToolName)))
      )
    )
    for token <- narrow do
      code(w.list(token, Some("acme"))) shouldBe ((403, "tenant_forbidden"))
      code(w.get(token, alices)) shouldBe ((404, "export_not_found"))
      w.ids(token) shouldBe Nil
      everyRoute(w, token, "acme").foreach { (route, r) =>
        withClue(s"$route: ")(code(r) shouldBe ((403, "tenant_forbidden")))
      }
    val whole = w.token("carol", "pat-whole", TokenRestriction.Unrestricted)
    w.ids(whole, Some("acme")) shouldBe List(alices)
    ok(w.get(whole, alices)).job.user shouldBe "alice"
  }

  "a link" should "be its owner's, with the time it ends, and never printed" in {
    val w = world()
    ok(w.add("carol-tok"))
    val id     = w.published("alice-tok")
    val before = Instant.now()
    val link   = ok(w.link("alice-tok", id))
    link.url should startWith("https://fake.invalid/")
    link.expiresAt.isBefore(before.plusSeconds(899)) shouldBe false
    link.expiresAt.isAfter(Instant.now().plusSeconds(900)) shouldBe false
    link.toString should not include "fake.invalid"
    link.asJson.hcursor.get[String]("expiresAt") shouldBe Right(link.expiresAt.toString)
    code(w.link("carol-tok", id)) shouldBe ((403, "owner_only"))
    code(w.link("root-tok", id)) shouldBe ((403, "owner_only"))
    ok(
      w.update(
        "carol-tok",
        TenantExportDestinationUpdateRequest("acme", "finance", linkSeconds = Some(0))
      )
    )
    code(w.link("alice-tok", id)) shouldBe ((409, "links_off"))
  }

  it should "say what became of a file that cannot be linked" in {
    val w = world()
    ok(w.add("carol-tok"))
    val id                               = w.published("alice-tok")
    def refused(f: Option[StoreFailure]) =
      w.exports.objects.failExists = f
      code(w.link("alice-tok", id))
    refused(Some(StoreFailure(Some(403), transient = false))) shouldBe ((409, "file_unreadable"))
    refused(Some(StoreFailure(None, transient = true))) shouldBe ((503, "store_failed"))
    w.exports.objects.completed.clear()
    refused(None) shouldBe ((409, "file_gone"))
  }

  it should "pass the masking of answers whole, on the managed storage's own endpoint too (R7)" in {
    // As a tenant user reads an answer (ManagerServer.withManagedBucketMasked): the bucket the
    // operator keeps is rewritten, a presigned link to a tenant's own never is.
    val url = "https://minio.internal:9000/exports/finance/alice/exp-1.csv" +
      "?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKIAEXAMPLE%2F20261227%2Fus-east-1" +
      "%2Fs3%2Faws4_request&X-Amz-Expires=900&X-Amz-Signature=0a1b2c"
    val until  = Instant.parse("2026-12-27T10:00:00Z")
    val bodies = List(
      ExportLinkResponse(url, until, signIn = false).asJson.noSpaces,
      ExportOpenResponse(url, until).asJson.noSpaces
    )
    for
      endpoint <- List("https://minio.internal:9000", "")
      body     <- bodies
    do
      val mask = ManagedBucketMask("qod-managed", endpoint, "managed-storage")
      mask.maskBody(body, error = false) shouldBe body
      mask.isNoop shouldBe false
  }

  "open" should "be the owner's alone, live a minute, and be recorded under who asked" in {
    val w = world()
    ok(w.add("carol-tok"))
    val id  = w.published("alice-tok")
    val pat = w.token("alice", "pat-alice", TokenRestriction.Unrestricted)
    for token <- List("alice-tok", pat) do
      val opened = ok(w.open(token, id))
      opened.url should endWith("&expires=60")
      opened.toString should not include "fake.invalid"
      opened.asJson.hcursor.get[String]("expiresAt") shouldBe Right(opened.expiresAt.toString)
    for token <- List("carol-tok", "root-tok") do
      code(w.open(token, id)) shouldBe ((403, "owner_only"))
    code(w.open("bob-tok", id)) shouldBe ((404, "export_not_found"))
    w.events(AuditActions.ExportOpen).map(e => (e.actor, e.patId, e.outcome, e.target)) shouldBe
      List(("alice", None, "ok", Some(id)), ("alice", Some("pat-alice"), "ok", Some(id)))
    all(w.rows.events.toList.map(_.toString)) should not include "fake.invalid"
  }

  "links that need a sign-in" should "be set by an admin, shown to users, and lead to the console" in {
    val w  = world()
    val on = destination().copy(signedInLinks = Some(true))
    on.toString should include("signedInLinks=Some(true)")
    val added = ok(run(w.h.tenantAdd(on, Some("carol-tok"))(w.scopeOf)))
    (added.signedInLinks, added.linkSeconds) shouldBe ((true, 0))
    ok(run(w.h.destinations(ExportDestinationsRequest(), Some("alice-tok")))).destinations
      .map(d => (d.signedInLinks, d.linkSeconds)) shouldBe List((true, 0))
    val id   = w.published("alice-tok")
    val link = ok(w.link("alice-tok", id))
    (link.url, link.signIn) shouldBe
      ((s"https://qod.example.com/ui/exports/$id?tenant=acme", true))
    link.asJson.hcursor.get[Boolean]("signIn") shouldBe Right(true)
    ok(w.open("alice-tok", id)).url should startWith("https://fake.invalid/")

    val change = TenantExportDestinationUpdateRequest("acme", "finance")
    code(w.update("carol-tok", change.copy(linkSeconds = Some(300)))) shouldBe
      ((400, "invalid_link_seconds"))
    val off = change.copy(signedInLinks = Some(false), linkSeconds = Some(300))
    off.toString should include("signedInLinks=Some(false)")
    val shared = ok(w.update("carol-tok", off))
    (shared.signedInLinks, shared.linkSeconds) shouldBe ((false, 300))
    ok(w.link("alice-tok", id)).signIn shouldBe false
  }

  it should "be shown with no life of their own, whatever an older manager stored beside them" in {
    val w = world()
    ok(w.add("carol-tok"))
    val row = w.exports.store.destination("acme", "finance").get
    w.exports.store.updateDestination(
      row.copy(signedInLinks = true, linkSeconds = 300, updatedAt = row.updatedAt + 1),
      row.updatedAt
    ) shouldBe a[ExportStore.Update.Updated]
    ok(w.destinationsOf("carol-tok")).destinations
      .map(d => (d.signedInLinks, d.linkSeconds)) shouldBe List((true, 0))
  }

  "an admin matched by email" should "export as their own user, and open what they exported" in {
    val w = world()
    ok(w.add("carol-tok"))
    // Another user bears the session's own name: the account matched decides, never that name.
    w.store.upsertUserWithHash(Some("acme"), "carol@corp.example", "x", "user", enabled = true)
    val id = w.published("sso-carol-tok")
    ok(w.get("sso-carol-tok", id)).job.user shouldBe "carol"
    w.ids("sso-carol-tok") shouldBe List(id)
    ok(w.open("sso-carol-tok", id)).url should endWith("&expires=60")
    // The same user, however they signed in.
    val hers = w.published("carol-tok")
    ok(w.open("carol-tok", id)).url should endWith("&expires=60")
    ok(w.open("sso-carol-tok", hers)).url should endWith("&expires=60")
    code(w.open("sso-carol-tok", w.published("alice-tok"))) shouldBe ((403, "owner_only"))
  }

  "a job" should "carry its times as ISO text and its end's reason" in {
    val w = world()
    ok(w.add("carol-tok"))
    val id = w.published("alice-tok")
    val j  = ok(w.get("alice-tok", id)).asJson.hcursor.downField("job")
    Instant.parse(j.get[String]("createdAt").toOption.get)
    Instant.parse(j.get[String]("finishedAt").toOption.get)
    (j.get[Long]("rows"), j.get[Long]("tries")) shouldBe ((Right(1L), Right(1L)))
    j.get[Boolean]("sqlTruncated") shouldBe Right(false)
    w.exports.admits = _ => false
    code(w.start("alice-tok")) shouldBe ((403, "no_pool_access"))
  }

  // ---------------------------------------------------------------- codes

  it should "carry the error its row holds, to whoever reads it" in {
    val w = world()
    ok(w.add("carol-tok"))
    // What a tenant's user may not read was decided as the export ended, and not again here.
    List(
      "the manager   stopped",
      TenantDb.ServerTextWithheld,
      """connection to server at "pg.qod.internal", port 5432 failed"""
    ).foreach { said =>
      val id = w.exports.failedLike(w.published("alice-tok"), "SELECT 1", "failed", said)
      List("alice-tok", "carol-tok", "root-tok")
        .foreach(token => ok(w.get(token, id)).job.error shouldBe Some(said))
      List("carol-tok", "root-tok").foreach(token =>
        ok(w.list(token, Some("acme"))).exports.find(_.id == id).flatMap(_.error) shouldBe
          Some(said)
      )
    }
  }

  "a refusal" should "keep the service's code, under its status (R12)" in {
    val w = world()
    ok(w.add("carol-tok"))
    code(w.start("alice-tok", "SELECT 1" + " " * ExportService.MaxSqlChars)) shouldBe
      ((400, "sql_too_long"))
    val id = w.published("alice-tok")

    // Someone else changes the destination while the new keys are tried.
    val moved = TenantExportDestinationUpdateRequest(
      "acme",
      "finance",
      location = Some("s3://exports/moved/"),
      secretAccessKey = Some(Secret)
    )
    w.exports.opening = () =>
      w.exports.opening = () => ()
      ok(
        w.update(
          "root-tok",
          moved.copy(location = None, secretAccessKey = None, linkSeconds = Some(30))
        )
      )
    code(w.update("carol-tok", moved)) shouldBe ((409, "destination_changed"))
    ok(w.update("carol-tok", moved)).location shouldBe "s3://exports/moved/"
    code(w.link("alice-tok", id)) shouldBe ((409, "destination_changed"))

    def unavailable(
        r: Either[(StatusCode, ErrorResponse), Any],
        expected: String,
        retryable: Option[Boolean] = Some(true)
    ) =
      code(r) shouldBe ((503, expected))
      r.left.map(_._2.retryable) shouldBe Left(retryable)
    w.exports.opening = () => throw new IllegalStateException("bad endpoint at minio.internal")
    unavailable(w.update("carol-tok", moved), "store_failed")
    w.exports.opening = () => ()
    w.exports.picking = () => throw new java.sql.SQLException("no route to pg.internal")
    // It may have started all the same: the answer says to look first.
    unavailable(w.start("alice-tok"), "store_unavailable", retryable = None)
    w.exports.picking = () => ()
    w.exports.admits = _ => throw new IllegalStateException("OPA unreachable")
    unavailable(w.start("alice-tok"), "authz_unavailable")
    w.exports.admits = _ => true
    run(w.exports.service.stopAll(5.seconds))
    unavailable(w.start("alice-tok"), "manager_stopping")
  }

  "errorOf" should "map every kind to its status, and say which may be tried again" in {
    import ExportError.Kind.*
    List(
      (BadRequest, 400, None),
      (Forbidden, 403, None),
      (NotFound, 404, None),
      (Conflict, 409, None),
      (Busy, 429, Some(true)),
      (Unavailable, 503, Some(true))
    ).foreach { (kind, status, retryable) =>
      val (s, e) = ExportHandlers.errorOf(ExportError(kind, "c", "m"))
      (s.code, e.error, e.message, e.retryable) shouldBe ((status, "c", "m", retryable))
    }
    val look = ExportError.unavailable("c", "look first").copy(lookFirst = true)
    ExportHandlers.errorOf(look) shouldBe
      ((StatusCode.ServiceUnavailable, ErrorResponse("c", "look first")))
    ExportError.Kind.values.length shouldBe 6
  }

  "every export route" should "be described, for the API reference (R6)" in {
    val routes = EndpointModules.all.collect { case ExportEndpoints => ExportEndpoints }
    routes should have size 1
    val all = List(
      ExportEndpoints.start,
      ExportEndpoints.get,
      ExportEndpoints.list,
      ExportEndpoints.cancel,
      ExportEndpoints.link,
      ExportEndpoints.open,
      ExportEndpoints.destinations,
      ExportEndpoints.tenantList,
      ExportEndpoints.tenantAdd,
      ExportEndpoints.tenantUpdate,
      ExportEndpoints.tenantRemove
    )
    all.foreach(e => withClue(e.showShort)(e.info.description.exists(_.nonEmpty) shouldBe true))
  }
