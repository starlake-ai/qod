package ai.starlake.quack.mcp

import ai.starlake.quack.edge.adapter.NodeLoadTracker
import ai.starlake.quack.edge.auth.AuthenticatedProfile
import ai.starlake.quack.mcp.oauth.{McpOAuthAuthenticator, McpOAuthSettings, McpResource}
import ai.starlake.quack.model.Tenant
import ai.starlake.quack.ondemand.PoolSupervisor
import ai.starlake.quack.ondemand.api.*
import ai.starlake.quack.ondemand.auth.{PatPrincipal, SessionScope, TokenRestriction}
import ai.starlake.quack.ondemand.exports.*
import ai.starlake.quack.ondemand.runtime.testkit.{LogCapture, StubQuackBackend}
import ai.starlake.quack.ondemand.state.{InMemoryControlPlaneStore, OAuthGrantStore, RbacUser}
import ai.starlake.quack.ondemand.storage.ManagedBucketMask
import ai.starlake.quack.ondemand.telemetry.AuditRecorder
import ai.starlake.quack.ondemand.telemetry.testkit.RecordingTelemetryStore
import ai.starlake.quack.{ExportConfig, McpConfig, RestLimitsConfig}
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import io.circe.Json
import io.circe.parser.parse
import io.circe.syntax.*
import org.http4s.{Header, Method, Request, Uri}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.typelevel.ci.CIString

import java.lang.reflect.{InvocationHandler, Proxy}
import java.time.Instant
import scala.concurrent.duration.*

/** The export tools, each called through `McpRoutes` with the bearer an agent sends: a personal
  * access token on `/mcp`, or an OAuth access token on its grant's MCP URL.
  */
class McpExportToolsSpec extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val Secret   = "s3cr3t-of-finance"
  private val Settings = McpOAuthSettings("https://qod.example.com", Nil)
  private val AcmeUrl  = McpResource.Tenant("acme")

  private val Names =
    List("export_query", "get_export", "list_exports", "cancel_export", "list_export_destinations")

  private val HeldSql = s"SELECT ${TestExports.Held} AS x"

  private var open: List[World] = Nil

  override def afterEach(): Unit =
    open.foreach(_.exports.close())
    open = Nil

  private def world(
      cfg: ExportConfig = ExportConfig(enabled = true),
      publicAddress: Option[String] = Some(Settings.issuer)
  ): World =
    val w = new World(cfg, publicAddress)
    open = w :: open
    w

  /** Tenant acme with alice, bob and its admin carol, whose destination `finance` gives links. */
  private final class World(cfg: ExportConfig, publicAddress: Option[String]):
    private val control = new InMemoryControlPlaneStore()
    private val sup     =
      new PoolSupervisor(StubQuackBackend.noop(), new NodeLoadTracker, control)
    sup.restore()
    run(sup.createTenant(Tenant("acme")))
    run(sup.createTenant(Tenant("globex")))

    private val users: Map[String, RbacUser] =
      List("alice" -> "user", "bob" -> "user", "carol" -> "admin").map { (name, kind) =>
        val id = control.upsertUserWithHash(Some("acme"), name, "x", kind, enabled = true)
        name -> RbacUser(id, Some("acme"), name, kind)
      }.toMap

    @volatile private var pats   = Map.empty[String, PatPrincipal]
    @volatile private var grants = Map.empty[String, OAuthGrantStore.Grant]

    /** A personal access token of `name`, resolved as MCP reads it. */
    def token(
        name: String,
        id: String,
        restriction: TokenRestriction = TokenRestriction.Unrestricted
    ): String =
      val admin  = users(name).kind == "admin" && !restriction.dropsAdmin
      val scope  = if admin then SessionScope(false, Set("acme")) else SessionScope.NoAccess
      val bearer = s"qod_pat_$id"
      pats += bearer -> PatPrincipal(users(name), id, scope, admin, restriction)
      bearer

    /** An access token of a grant `name` approved for a chat client at `ceiling`. */
    def grant(name: String, ceiling: String, hex: Char = '1'): String =
      val bearer = s"qod_oat_$hex"
      grants += bearer -> OAuthGrantStore.Grant(
        id = "oag-" + hex.toString * 32,
        userId = users(name).id,
        username = name,
        tenant = "acme",
        clientId = "https://chat.example.com/client.json",
        clientHost = "chat.example.com",
        clientName = None,
        redirectUri = "https://chat.example.com/callback",
        resource = Settings.resourceOf(AcmeUrl),
        verbCeiling = ceiling,
        createdAt = Instant.now(),
        lastUsedAt = None,
        capAt = None,
        revokedAt = None,
        revokedReason = None,
        live = true
      )
      bearer
    def grantId(bearer: String): String = grants(bearer).id
    def revoke(bearer: String): Unit    =
      grants += bearer -> grants(bearer).copy(live = false, revokedAt = Some(Instant.now()))

    private def access(bearer: String): Option[OAuthGrantStore.Access] =
      grants.get(bearer).filter(_.live).map { g =>
        OAuthGrantStore.Access(g, Instant.now().plusSeconds(3600))
      }

    private val oauth = new McpOAuthAuthenticator(
      admitAccess = (t, resource) => access(t).filter(_.grant.resource == resource),
      peekAccess = access,
      userById = id => users.values.find(_.id == id),
      tenantDisabled = _ => false
    )

    val rows          = new RecordingTelemetryStore
    private val audit = new AuditRecorder(
      rows,
      t =>
        pats.get(t).map { p =>
          val who =
            AuthenticatedProfile(p.user.username, "user", Set.empty, Map.empty, "db", p.user.tenant)
          SessionTokenStore.Session(who, p.scope, Instant.now())
        },
      patIdOf = t => pats.get(t).map(_.patId)
    )

    private val mcpScopeOf: SessionScope.Resolver = t =>
      t.flatMap(b => pats.get(b).orElse(oauth.resolve(b)))
        .fold(SessionScope.NoAccess)(_.scope)

    /** The control plane fails to read an export's destination again. */
    @volatile var destinationsDown = false

    /** Runs once the cancel of an export is written, with its id. */
    @volatile var onCancel: String => Unit = _ => ()

    /** `inner`, whose read of a destination by its id fails while [[destinationsDown]]. */
    private def failing(inner: ExportStore): ExportStore =
      val call: InvocationHandler = (_, method, args) =>
        if destinationsDown && method.getName == "destinationById" then
          throw new IllegalStateException("no route to pg.internal")
        val answer = method.invoke(inner, args*)
        if method.getName == "requestCancel" then onCancel(args(0).asInstanceOf[String])
        answer
      Proxy
        .newProxyInstance(getClass.getClassLoader, Array(classOf[ExportStore]), call)
        .asInstanceOf[ExportStore]

    val exports = new TestExports(ExportAudit.over(audit), cfg, failing, publicAddress)
    exports.grantLive = id => grants.values.exists(g => g.id == id && g.live)

    private val handlers = new ExportHandlers(
      exports.service,
      RestCaller(patOf = t => pats.get(t), oauthOf = oauth.resolve),
      sup,
      canonical = t => t,
      audit
    )
    private val tools = new McpExportTools(handlers, mcpScopeOf).tools

    private val carol = Some(token("carol", "pat-setup"))

    def add(name: String): Unit =
      ok(
        run(
          handlers.tenantAdd(
            TenantExportDestinationAddRequest(
              "acme",
              name,
              s"s3://exports/acme/$name/",
              "AKIAEXAMPLE",
              Secret
            ),
            carol
          )(mcpScopeOf)
        )
      )
    def update(req: TenantExportDestinationUpdateRequest): Unit =
      ok(run(handlers.tenantUpdate(req, carol)(mcpScopeOf)))
    def remove(name: String): Unit =
      ok(
        run(
          handlers.tenantRemove(TenantExportDestinationRemoveRequest("acme", name), carol)(
            mcpScopeOf
          )
        )
      )
    add("finance")

    /** The JSON-RPC answer to `method`, from the MCP URL the bearer is for. */
    def rpc(
        bearer: String,
        method: String,
        params: Json,
        mask: ManagedBucketMask = ManagedBucketMask.Noop
    ): Json =
      val routes = new McpRoutes(
        cfg = McpConfig(),
        credentials = new McpCredentials {
          def pat(token: String): Option[PatPrincipal]                     = pats.get(token)
          def patUsed(patId: String): Boolean                              = true
          def oauth(token: String, resource: String): Option[PatPrincipal] =
            World.this.oauth.admit(token, resource)
        },
        tools = tools,
        serverVersion = "test",
        limits = RestLimitsConfig(),
        textForTenant = identity,
        managedBucketMask = mask,
        oauth = Some(Settings)
      ).routes
      val url  = if bearer.startsWith("qod_oat_") then AcmeUrl.path else McpResource.Bare.path
      val body = Json.obj(
        "jsonrpc" -> "2.0".asJson,
        "id"      -> 1.asJson,
        "method"  -> method.asJson,
        "params"  -> params
      )
      val answer = run(
        routes.orNotFound
          .run(
            Request[IO](Method.POST, Uri.unsafeFromString(url))
              .withEntity(body.noSpaces)
              .putHeaders(Header.Raw(CIString("Authorization"), s"Bearer $bearer"))
          )
          .flatMap(r => r.as[String].map(text => (r.status.code, text)))
      )
      withClue(s"$method as $bearer: ")(answer._1 shouldBe 200)
      parse(answer._2).fold(e => fail(e.message), identity)

    /** What tool `name` answers: its JSON, or the text of its error. */
    def ask(
        bearer: String,
        name: String,
        args: Json = Json.obj(),
        mask: ManagedBucketMask = ManagedBucketMask.Noop
    ): Either[String, Json] =
      val params = Json.obj("name" -> name.asJson, "arguments" -> args)
      val answer = rpc(bearer, "tools/call", params, mask).hcursor
      answer.downField("error").get[String]("message") match
        case Right(refused) => Left(s"rpc: $refused")
        case Left(_)        =>
          val result = answer.downField("result")
          val text   = result.downField("content").downArray.get[String]("text").toOption.get
          if result.get[Boolean]("isError").toOption.get then Left(text)
          else Right(parse(text).toOption.get)

    def start(
        bearer: String,
        sql: String = "SELECT 1 AS x",
        database: String = "sales",
        more: List[(String, Json)] = Nil
    ): Either[String, Json] =
      val named = List(
        "database"    -> database.asJson,
        "sql"         -> sql.asJson,
        "destination" -> "finance".asJson
      )
      ask(bearer, "export_query", Json.obj((named ++ more)*))

    def get(bearer: String, id: String): Either[String, Json] =
      ask(bearer, "get_export", idOf(id))

    /** An export of `bearer`'s that has published its file. */
    def published(bearer: String, sql: String = "SELECT 1 AS x"): String =
      val id = str(ok(start(bearer, sql)), "id")
      exports.awaitEnd(id).status shouldBe ExportStatus.Succeeded
      id

    def ids(bearer: String, args: Json = Json.obj()): List[String] =
      ok(ask(bearer, "list_exports", args)).hcursor
        .downField("exports")
        .values
        .get
        .map(str(_, "id"))
        .toList

  private def idOf(id: String): Json = Json.obj("id" -> id.asJson)

  private def run[A](io: IO[A]): A = io.unsafeRunTimed(30.seconds).getOrElse(fail("no answer"))

  private def ok[E, A](r: Either[E, A]): A = r.fold(e => fail(s"refused: $e"), identity)

  /** The code a tool's error starts with. */
  private def code(r: Either[String, Json]): String =
    r.fold(_.takeWhile(_ != ':'), j => fail(s"expected a refusal, got $j"))

  private def str(j: Json, field: String): String =
    j.hcursor.get[String](field).fold(e => fail(s"$e in $j"), identity)

  private def keys(j: Json): Set[String] = j.hcursor.keys.fold(Set.empty[String])(_.toSet)

  private val LinkKeys = Set("link", "linkExpiresAt", "linkNeedsSignIn", "linkError")

  private val OnSales = TokenRestriction.Unrestricted.copy(databases = Some(Set("sales")))

  // ---------------------------------------------------------------- export_query

  "export_query" should "answer the running job, under the caller's own token" in {
    val w     = world()
    val alice = w.token("alice", "pat-alice")
    val job   = ok(w.start(alice, HeldSql))
    (str(job, "status"), str(job, "user"), str(job, "tenant"), str(job, "database")) shouldBe
      (("running", "alice", "acme", "sales"))
    (str(job, "destination"), str(job, "pool"), str(job, "sql")) shouldBe
      (("finance", "bi", HeldSql))
    (str(job, "format"), job.hcursor.get[Boolean]("spreadsheet")) shouldBe (("csv", Right(false)))
    w.exports.store.job(str(job, "id")).get.patId shouldBe Some("pat-alice")
  }

  it should "pass the format, the spreadsheet form and the pool on" in {
    val w       = world()
    val onBi    = TokenRestriction.Unrestricted.copy(pools = Some(Set("bi")))
    val alice   = w.token("alice", "pat-alice", onBi)
    val parquet =
      ok(w.start(alice, more = List("format" -> "parquet".asJson, "pool" -> "bi".asJson)))
    str(parquet, "format") shouldBe "parquet"
    w.exports.awaitEnd(str(parquet, "id")).status shouldBe ExportStatus.Succeeded
    val sheet =
      ok(w.start(alice, more = List("spreadsheet" -> true.asJson, "format" -> Json.Null)))
    (str(sheet, "format"), sheet.hcursor.get[Boolean]("spreadsheet")) shouldBe
      (("csv", Right(true)))
    w.exports.awaitEnd(str(sheet, "id")).status shouldBe ExportStatus.Succeeded
    code(w.start(alice, more = List("pool" -> "etl".asJson))) shouldBe "not_permitted"
    code(w.start(alice, more = List("format" -> "xlsx".asJson))) shouldBe "invalid_format"
  }

  it should "answer the codes an agent acts on, each named in its description" in {
    val w     = world(ExportConfig(enabled = true, maxConcurrent = 1))
    val alice = w.token("alice", "pat-alice")
    val bob   = w.token("bob", "pat-bob")
    val other = Json.obj(
      "database"    -> "sales".asJson,
      "sql"         -> "SELECT 1".asJson,
      "destination" -> "nowhere".asJson
    )
    val refusals = List(
      "select_required"       -> code(w.start(alice, "DELETE FROM t")),
      "destination_not_found" -> code(w.ask(alice, "export_query", other)),
      "too_many_exports"      -> {
        ok(w.start(bob, HeldSql))
        code(w.start(alice))
      }
    )
    refusals.foreach((expected, answered) => answered shouldBe expected)
    val roomy = world()
    val carol = roomy.token("carol", "pat-carol")
    ok(roomy.start(carol, HeldSql))
    code(roomy.start(carol)) shouldBe "export_running"
    val described = descriptionOf(w, alice, "export_query")
    ("export_running" :: "destination_not_allowed" :: refusals.map(_._1))
      .foreach(c => described should include(c))
  }

  // ---------------------------------------------------------------- arguments

  "a missing or wrong-typed argument" should "be an error that names it, never read as omitted" in {
    val w     = world()
    val alice = w.token("alice", "pat-alice")
    val whole = List("database" -> "sales", "sql" -> "SELECT 1 AS x", "destination" -> "finance")
    for (missing, _) <- whole do
      val args = Json.obj(whole.filter(_._1 != missing).map((k, v) => k -> v.asJson)*)
      w.ask(alice, "export_query", args) shouldBe
        Left(s"the '$missing' argument is required")
    val wrong = List(
      ("spreadsheet", "true".asJson, "true or false"),
      ("spreadsheet", 1.asJson, "true or false"),
      ("format", 1.asJson, "a string"),
      ("pool", List("bi").asJson, "a string")
    )
    for (name, value, what) <- wrong do
      w.start(alice, more = List(name -> value)) shouldBe Left(
        s"the '$name' argument must be $what"
      )
    w.exports.store.listJobs(Some("acme"), None, None, 10) shouldBe Nil
    for tool <- List("get_export", "cancel_export") do
      w.ask(alice, tool) shouldBe Left("the 'id' argument is required")
      w.ask(alice, tool, Json.obj("id" -> 7.asJson)) shouldBe Left("the 'id' argument is required")
    for value <- List("10".asJson, 1.5.asJson, true.asJson) do
      w.ask(alice, "list_exports", Json.obj("limit" -> value)) shouldBe
        Left("the 'limit' argument must be an integer")
    // Read as left out, it would answer the caller's own exports for a tenant's.
    w.ask(alice, "list_exports", Json.obj("tenant" -> 1.asJson)) shouldBe
      Left("the 'tenant' argument must be a string")
  }

  // ---------------------------------------------------------------- get_export

  "get_export" should "answer a running job without a link, and a finished one with its link" in {
    val w       = world()
    val alice   = w.token("alice", "pat-alice")
    val held    = str(ok(w.start(alice, HeldSql)), "id")
    val running = ok(w.get(alice, held))
    str(running, "status") shouldBe "running"
    keys(running) intersect LinkKeys shouldBe empty
    ok(w.ask(alice, "cancel_export", idOf(held)))
    w.exports.awaitEnd(held)
    val ended = ok(w.get(alice, held))
    (str(ended, "status"), str(ended, "errorCode")) shouldBe (("cancelled", "cancelled"))
    keys(ended) intersect LinkKeys shouldBe empty

    val id     = w.published(alice)
    val before = Instant.now()
    val done   = ok(w.get(alice, id))
    (str(done, "status"), done.hcursor.get[Long]("rows")) shouldBe (("succeeded", Right(1L)))
    str(done, "location") should startWith("s3://exports/acme/finance/")
    str(done, "link") shouldBe linkOf(w, id)
    Instant.parse(str(done, "linkExpiresAt")).isBefore(before.plusSeconds(899)) shouldBe false
    keys(done) should not contain "linkError"
    code(w.get(alice, ExportJob.newId())) shouldBe "export_not_found"
  }

  it should "answer the job without a link when the destination gives none or changed (M1)" in {
    val w      = world()
    val alice  = w.token("alice", "pat-alice")
    val id     = w.published(alice)
    def bare() =
      val job = ok(w.get(alice, id))
      (str(job, "id"), str(job, "status")) shouldBe ((id, "succeeded"))
      keys(job) intersect LinkKeys shouldBe empty
    ok(w.get(alice, id)).hcursor.get[String]("link").isRight shouldBe true
    // links_off
    w.update(TenantExportDestinationUpdateRequest("acme", "finance", linkSeconds = Some(0)))
    bare()
    // destination_changed: moved, then removed.
    w.update(
      TenantExportDestinationUpdateRequest(
        "acme",
        "finance",
        location = Some("s3://exports/acme/moved/"),
        secretAccessKey = Some(Secret),
        linkSeconds = Some(900)
      )
    )
    bare()
    w.remove("finance")
    bare()
  }

  it should "say that a link needs the user's sign-in, and that it is not the agent's to open" in {
    val w     = world()
    val alice = w.token("alice", "pat-alice")
    val id    = w.published(alice)
    keys(ok(w.get(alice, id))) should not contain "linkNeedsSignIn"
    val signed = w.exports.objects.calls.count(_ == "link")
    w.update(TenantExportDestinationUpdateRequest("acme", "finance", signedInLinks = Some(true)))
    val job = ok(w.get(alice, id))
    str(job, "link") shouldBe s"https://qod.example.com/ui/exports/$id?tenant=acme"
    job.hcursor.get[Boolean]("linkNeedsSignIn") shouldBe Right(true)
    val until = Instant.parse(str(job, "linkExpiresAt"))
    until.isAfter(Instant.now().plusSeconds(29L * 24 * 3600)) shouldBe true
    // No agent gets the store's own link to such a file, nor a word of it.
    w.exports.objects.calls.count(_ == "link") shouldBe signed
    val said = descriptionOf(w, alice, "get_export")
    said should (include("linkNeedsSignIn") and include("never open it yourself"))
    val listed =
      ok(w.ask(alice, "list_export_destinations")).hcursor.downField("destinations").downArray
    (listed.get[Boolean]("signedInLinks"), listed.get[Int]("linkSeconds")) shouldBe
      ((Right(true), Right(0)))
    descriptionOf(w, alice, "list_export_destinations") should include(
      "0: no links, unless signedInLinks is true"
    )
  }

  it should "name the refusal of a link that needs a sign-in, which no retry cures" in {
    // Settings an operator can change under a destination whose links need a sign-in.
    val noAddress = world(publicAddress = None)
    val noLinks   = world(ExportConfig(enabled = true, maxLinkSec = 0))
    for w <- List(noAddress, noLinks) do
      val alice = w.token("alice", "pat-alice")
      val id    = w.published(alice)
      val row   = w.exports.store.destination("acme", "finance").get
      w.exports.store.updateDestination(
        row.copy(signedInLinks = true, linkSeconds = 0, updatedAt = row.updatedAt + 1),
        row.updatedAt
      ) shouldBe a[ExportStore.Update.Updated]
      val job = ok(w.get(alice, id))
      (str(job, "status"), str(job, "linkError")) shouldBe
        (("succeeded", "signed_in_links_unavailable"))
      keys(job) intersect LinkKeys shouldBe Set("linkError")
      descriptionOf(w, alice, "get_export") should include("signed_in_links_unavailable: ")
  }

  it should "say that a link could not be made just now, with its code (M1)" in {
    val w     = world()
    val alice = w.token("alice", "pat-alice")
    val id    = w.published(alice)
    w.exports.objects.failLink = Some(new IllegalStateException("signer down at minio.internal"))
    val job = ok(w.get(alice, id))
    (str(job, "id"), str(job, "status"), str(job, "linkError")) shouldBe
      ((id, "succeeded", "store_failed"))
    keys(job) intersect Set("link", "linkExpiresAt") shouldBe empty
    job.noSpaces should not include "minio.internal"
    w.exports.objects.failLink = None
    w.destinationsDown = true
    val unread = ok(w.get(alice, id))
    (str(unread, "status"), str(unread, "linkError")) shouldBe (("succeeded", "store_unavailable"))
    unread.noSpaces should not include "pg.internal"
    w.destinationsDown = false
    keys(ok(w.get(alice, id))) intersect LinkKeys shouldBe Set("link", "linkExpiresAt")
  }

  it should "say why the file of a succeeded export cannot be linked, never that it has none" in {
    val w                                          = world()
    val alice                                      = w.token("alice", "pat-alice")
    val id                                         = w.published(alice)
    def linkError(f: Option[StoreFailure]): String =
      w.exports.objects.failExists = f
      val job = ok(w.get(alice, id))
      str(job, "status") shouldBe "succeeded"
      keys(job) intersect Set("link", "linkExpiresAt") shouldBe empty
      str(job, "linkError")
    linkError(Some(StoreFailure(Some(403), transient = false))) shouldBe "file_unreadable"
    linkError(Some(StoreFailure(None, transient = true))) shouldBe "store_failed"
    w.exports.objects.completed.clear()
    linkError(None) shouldBe "file_gone"
    val said = descriptionOf(w, alice, "get_export")
    said should include("file_gone: the file is not at location")
    said should include("file_unreadable: ")
    said should include("destination_not_allowed: ")
  }

  it should "give a tenant admin another user's job with neither a link nor an error (M2)" in {
    val w     = world()
    val id    = w.published(w.token("alice", "pat-alice"))
    val carol = w.token("carol", "pat-carol")
    val job   = ok(w.get(carol, id))
    (str(job, "user"), str(job, "status")) shouldBe (("alice", "succeeded"))
    keys(job) intersect LinkKeys shouldBe empty
    w.exports.objects.calls should not contain "link"
    // Her own export has one.
    keys(ok(w.get(carol, w.published(carol)))) should contain("link")
    code(w.get(w.token("bob", "pat-bob"), id)) shouldBe "export_not_found"
  }

  it should "give an admin's token limited to it no link to what it did not start (P5)" in {
    val w     = world()
    val whole = w.published(w.token("carol", "pat-carol"))
    val other = w.published(w.token("alice", "pat-alice"))
    val only  = TokenRestriction.Unrestricted.copy(tools = Some(Set("get_export")))
    val carol = w.token("carol", "pat-only", only)
    // On MCP it keeps its owner's reads of the tenant, her own export among them.
    for (id, user) <- List(whole -> "carol", other -> "alice") do
      val job = ok(w.get(carol, id))
      (str(job, "user"), str(job, "status")) shouldBe ((user, "succeeded"))
      keys(job) intersect LinkKeys shouldBe empty
    descriptionOf(w, carol, "get_export") should include("this token did not start the export")
  }

  // ---------------------------------------------------------------- list, cancel, destinations

  "list_exports" should "answer the caller's own, or a tenant's to its admins, up to the limit" in {
    val w                = world()
    val alice            = w.token("alice", "pat-alice")
    val carol            = w.token("carol", "pat-carol")
    val alices           = List.fill(2)(w.published(alice))
    val carols           = w.published(carol)
    def limited(n: Int)  = Json.obj("limit" -> n.asJson)
    def of(name: String) = Json.obj("tenant" -> name.asJson)
    w.ids(alice).toSet shouldBe alices.toSet
    w.ids(alice, limited(1)) should have size 1
    w.ids(alice, Json.obj("limit" -> Json.Null)) should have size 2
    w.ids(carol) shouldBe List(carols)
    w.ids(carol, of("acme")).toSet shouldBe (carols :: alices).toSet
    code(w.ask(alice, "list_exports", of("acme"))) shouldBe "tenant_forbidden"
    code(w.ask(carol, "list_exports", of("globex"))) shouldBe "tenant_forbidden"
    val listed = ok(w.ask(alice, "list_exports"))
    listed.hcursor.get[Boolean]("enabled") shouldBe Right(true)
    // A list mints no link.
    listed.noSpaces should not include "fake.invalid"
  }

  "cancel_export" should "end the caller's own running export only" in {
    val w     = world()
    val alice = w.token("alice", "pat-alice")
    val id    = str(ok(w.start(alice, HeldSql)), "id")
    code(w.ask(w.token("bob", "pat-bob"), "cancel_export", idOf(id))) shouldBe "export_not_found"
    code(w.ask(w.token("carol", "pat-carol"), "cancel_export", idOf(id))) shouldBe "owner_only"
    str(ok(w.ask(alice, "cancel_export", idOf(id))), "id") shouldBe id
    w.exports.awaitEnd(id).status shouldBe ExportStatus.Cancelled
    w.exports.objects.completed shouldBe empty
    code(w.ask(alice, "cancel_export", idOf(id))) shouldBe "export_finished"
  }

  "list_export_destinations" should "name the tenant's destinations and show no key" in {
    val w      = world()
    val answer = ok(w.ask(w.token("alice", "pat-alice"), "list_export_destinations"))
    val listed = answer.hcursor.downField("destinations").values.get.toList
    listed.map(d => (str(d, "name"), str(d, "location"))) shouldBe
      List(("finance", "s3://exports/acme/finance/"))
    answer.noSpaces should (not include "AKIAEXAMPLE" and not include Secret)
  }

  // ---------------------------------------------------------------- who asks

  "a token limited to one database" should "reach only the exports it made (M3)" in {
    val w       = world()
    val owner   = w.token("alice", "pat-whole")
    val narrow  = w.token("alice", "pat-sales", OnSales)
    val byOwner = w.published(owner)
    val byToken = w.published(narrow)
    val held    = str(ok(w.start(owner, HeldSql)), "id")
    code(w.start(narrow, database = "hr")) shouldBe "not_permitted"
    w.ids(narrow) shouldBe List(byToken)
    str(ok(w.get(narrow, byToken)), "link") shouldBe linkOf(w, byToken)
    code(w.get(narrow, byOwner)) shouldBe "export_not_found"
    code(w.ask(narrow, "cancel_export", idOf(held))) shouldBe "export_not_found"
    w.exports.store.job(held).get.cancelRequested shouldBe false
    w.ids(owner).toSet shouldBe Set(byOwner, byToken, held)
  }

  "an OAuth access token" should "export as its grant's owner, kept by the grant's id (M4, M8)" in {
    val w       = world()
    val byToken = w.published(w.token("alice", "pat-alice"))
    val chat    = w.grant("alice", "RO")
    val byChat  = w.published(chat)
    val job     = w.exports.store.job(byChat).get
    (job.username, job.patId) shouldBe (("alice", Some(w.grantId(chat))))
    // It reads its owner's exports as its owner does, and nobody else's.
    w.ids(chat).toSet shouldBe Set(byToken, byChat)
    str(ok(w.get(chat, byToken)), "link") shouldBe linkOf(w, byToken)
    code(w.get(chat, w.published(w.token("bob", "pat-bob")))) shouldBe "export_not_found"
    // Its owner's admin standing is no part of it.
    val admins = w.grant("carol", "RW", hex = '2')
    code(w.ask(admins, "list_exports", Json.obj("tenant" -> "acme".asJson))) shouldBe
      "tenant_forbidden"
    code(w.get(admins, byChat)) shouldBe "export_not_found"
  }

  it should "publish nothing once its grant is revoked while the export runs (M4)" in {
    val w    = world()
    val chat = w.grant("alice", "RW")
    // The caller is known by then; the last checks come after.
    w.exports.picking = () => w.revoke(chat)
    val id    = str(ok(w.start(chat)), "id")
    val ended = w.exports.awaitEnd(id)
    (ended.status, ended.errorCode) shouldBe ((ExportStatus.Failed, Some("credential_ended")))
    w.exports.objects.completed shouldBe empty
    w.exports.objects.calls should not contain "complete"
  }

  "an RO token" should "list and use the five tools (decision 10)" in {
    val w        = world()
    val readOnly = TokenRestriction.Unrestricted.copy(verbCeiling = Some("RO"))
    val alice    = w.token("alice", "pat-ro", readOnly)
    toolsOf(w, alice).map(str(_, "name")) shouldBe Names
    toolsOf(w, w.grant("alice", "RO")).map(str(_, "name")) shouldBe Names
    val id = w.published(alice)
    keys(ok(w.get(alice, id))) should contain("link")
    w.ids(alice) shouldBe List(id)
    val held = str(ok(w.start(alice, HeldSql)), "id")
    ok(w.ask(alice, "cancel_export", idOf(held)))
    ok(w.ask(alice, "list_export_destinations"))
    // A `tools` axis still decides which of them.
    val one = w.token("alice", "pat-one", readOnly.copy(tools = Some(Set("list_exports"))))
    toolsOf(w, one).map(str(_, "name")) shouldBe List("list_exports")
    w.start(one) shouldBe Left("rpc: unknown tool: 'export_query'")
  }

  // ---------------------------------------------------------------- answers

  "every answer that carries a job" should "hold the start of its statement (P2)" in {
    val w     = world()
    val alice = w.token("alice", "pat-alice")
    // One character, two Java chars: the cut counts characters and splits none.
    val wide   = "\ud835\udd38"
    val long   = s"SELECT ${TestExports.Held} || '${wide * 600}' AS x"
    val start  = "SELECT 'held' || '"
    val shown  = start + wide * (ExportJob.ListedSqlChars - start.length)
    val begun  = ok(w.start(alice, long))
    val id     = str(begun, "id")
    val read   = ok(w.get(alice, id))
    val listed = ok(w.ask(alice, "list_exports")).hcursor.downField("exports").downArray.focus.get
    ok(w.ask(alice, "cancel_export", idOf(id)))
    w.exports.awaitEnd(id).sql shouldBe long
    // One that another replica runs still runs as the cancel is answered.
    val stopped = ok(w.ask(alice, "cancel_export", idOf(w.exports.elsewhere(id, long))))
    str(stopped, "status") shouldBe "running"
    for (name, job) <- List("export" -> begun, "get" -> read, "list" -> listed, "cancel" -> stopped)
    do
      withClue(s"$name: ") {
        str(job, "sql") shouldBe shown
        job.hcursor.get[Boolean]("sqlTruncated") shouldBe Right(true)
      }
    // A statement that fits is answered whole.
    val bob   = w.token("bob", "pat-bob")
    val fits  = "SELECT 1 AS x --".padTo(ExportJob.ListedSqlChars, '-')
    val whole = ok(w.get(bob, w.published(bob, fits)))
    (str(whole, "sql"), whole.hcursor.get[Boolean]("sqlTruncated")) shouldBe
      ((fits, Right(false)))
    // The answer with a link is cut like the others.
    val linked = ok(w.get(bob, w.published(bob, fits + "-")))
    (str(linked, "sql"), linked.hcursor.get[Boolean]("sqlTruncated")) shouldBe
      ((fits, Right(true)))
    keys(linked) should contain("link")
  }

  it should "hold the whole of it beside an error's text, which a listing leaves out (P2)" in {
    val w           = world()
    val alice       = w.token("alice", "pat-alice")
    val long        = "SELECT 1 AS x --".padTo(ExportJob.ListedSqlChars + 1, '-')
    val like        = w.published(alice)
    val id          = w.exports.failedLike(like, long, "refused", "no such table")
    def of(j: Json) = (str(j, "sql"), j.hcursor.get[Boolean]("sqlTruncated"), str(j, "errorCode"))
    val got         = ok(w.get(alice, id))
    of(got) shouldBe ((long, Right(false), "refused"))
    str(got, "error") shouldBe "no such table"
    val listed = ok(w.ask(alice, "list_exports")).hcursor
      .downField("exports")
      .values
      .get
      .find(str(_, "id") == id)
      .get
    of(listed) shouldBe ((long.dropRight(1), Right(true), "refused"))
    listed.hcursor.get[Option[String]]("error") shouldBe Right(None)
    // The export ends between the cancel's request and its answer.
    w.onCancel = w.exports.store.finishJob(_, ExportOutcome.Cancelled)
    val stopped = ok(w.ask(alice, "cancel_export", idOf(w.exports.elsewhere(like, long))))
    of(stopped) shouldBe ((long, Right(false), "cancelled"))
    str(stopped, "error") should include("cancelled")
  }

  it should "read a right guess of the managed bucket as a wrong one (P2)" in {
    val w     = world()
    val alice = w.token("alice", "pat-alice")
    val like  = w.published(alice)
    val mask  = ManagedBucketMask("qod-managed", "https://minio.internal:9000", "managed-storage")

    /** `sql`, `sqlTruncated`, `errorCode` and `error` of a failed export, listed and got, whose
      * statement names a file of `bucket` past its cut and whose error quotes that name.
      */
    def reads(bucket: String): List[(String, Boolean, String, Option[String])] =
      val file = s"s3://$bucket/acme/x.parquet"
      val sql  = s"SELECT * /* ${"x" * ExportJob.ListedSqlChars} */ FROM '$file'"
      val id   = w.exports.failedLike(like, sql, "refused", s"cannot read '$file'")
      val all  = ok(w.ask(alice, "list_exports", mask = mask)).hcursor.downField("exports")
      List(
        all.values.get.find(str(_, "id") == id).get,
        ok(w.ask(alice, "get_export", idOf(id), mask))
      ).map { j =>
        (
          str(j, "sql").replace(bucket, "<guess>"),
          j.hcursor.get[Boolean]("sqlTruncated").toOption.get,
          str(j, "errorCode"),
          j.hcursor.get[Option[String]]("error").toOption.get.map(_.replace(bucket, "<guess>"))
        )
      }

    val right = reads("qod-managed")
    right shouldBe reads("qod-guessed")
    right.map((_, cut, code, error) => (cut, code, error)) shouldBe List(
      (true, "refused", None),
      (false, "refused", Some("cannot read 's3://<guess>/acme/x.parquet'"))
    )
  }

  "a link" should "reach the caller whole through the masking, and no log or audit row" in {
    val w     = world()
    val alice = w.token("alice", "pat-alice")
    val id    = w.published(alice)
    val link  = linkOf(w, id)
    // Every logger's lines, at every level.
    def logged[A](body: => A): (A, List[String]) =
      val (answer, events) = LogCapture.logged(org.slf4j.Logger.ROOT_LOGGER_NAME)(body)
      (answer, events.map(e => s"${e.getFormattedMessage} ${e.getThrowableProxy}"))
    def read(mask: ManagedBucketMask): Json =
      val (job, lines) = logged(ok(w.ask(alice, "get_export", idOf(id), mask)))
      lines.filter(_.contains("fake.invalid")) shouldBe Nil
      job
    val plain = read(ManagedBucketMask.Noop)
    str(plain, "link") shouldBe link
    // As a real one, it names the key it was signed with, which the mask hides in error text.
    link should include("X-Amz-Credential=AKIAEXAMPLE")
    // The managed bucket on the very endpoint the link is on: nothing here names it.
    val beside = read(ManagedBucketMask("qod-managed", "https://fake.invalid", "managed-storage"))
    str(beside, "link") shouldBe link
    str(beside, "location") shouldBe str(plain, "location")
    // The mask at work in the same answer: the bucket's own name is rewritten, the link is not.
    val within = read(ManagedBucketMask("exports", "https://fake.invalid", "managed-storage"))
    str(within, "location") shouldBe
      str(plain, "location").replace("s3://exports/", "s3://managed-storage/")
    str(within, "link") shouldBe link

    // A link that fails is logged, without what it would have been.
    w.exports.objects.failLink = Some(new IllegalStateException(s"cannot sign $link"))
    val (_, lines) = logged(ok(w.get(alice, id)))
    lines.count(_.contains("object store failed")) shouldBe 1
    lines.filter(_.contains("fake.invalid")) shouldBe Nil

    val audited = w.rows.events.toList
    audited.map(_.action) should contain allOf ("export.start", "export.finish")
    audited.filter(_.toString.contains("fake.invalid")) shouldBe Nil
  }

  "the descriptions" should "tell an agent the limits, the wait and what a link is (M5, M7)" in {
    val w     = world()
    val alice = w.token("alice", "pat-alice")
    val query = descriptionOf(w, alice, "export_query")
    query should include("statement time limit")
    query should include("one running export")
    query should include("wait a few seconds between two calls")
    query should include("if list_exports shows none running, it was started elsewhere")
    val get = descriptionOf(w, alice, "get_export")
    get should include("wait a few seconds between two calls")
    get should include("hand it only to the user")
    get should include("For any other, try once or twice more, then give the user the location")
    for tool <- List("get_export", "list_exports") do
      descriptionOf(w, alice, tool) should include("only the exports it started")
    toolsOf(w, alice).find(str(_, "name") == "export_query").get.noSpaces should include(
      "byte order mark"
    )
  }

  it should "say when an export that did not succeed may have a file (P1)" in {
    val w     = world()
    val alice = w.token("alice", "pat-alice")
    val codes = List(ExportFailures.PublishUnknown, ExportOutcome.ReplicaLost).flatMap(_.errorCode)
    codes shouldBe List("publish_unknown", "replica_lost")
    for tool <- List("export_query", "get_export") do
      val said = descriptionOf(w, alice, tool)
      withClue(s"$tool: ") {
        codes.foreach(c => said should include(c))
        said should include("tell the user to check there before exporting again")
        said should not include "Nothing is published"
      }
    val cancel = descriptionOf(w, alice, "cancel_export")
    cancel should include("cancelled in time publishes nothing")
    cancel should include("already completing ends succeeded, with its file")
  }

  private def toolsOf(w: World, bearer: String): List[Json] =
    w.rpc(bearer, "tools/list", Json.obj())
      .hcursor
      .downField("result")
      .downField("tools")
      .values
      .get
      .toList

  private def descriptionOf(w: World, bearer: String, tool: String): String =
    str(toolsOf(w, bearer).find(str(_, "name") == tool).get, "description")

  /** The link the store signs for export `id`, at the destination's default life. */
  private def linkOf(w: World, id: String): String =
    s"https://fake.invalid/${w.exports.store.job(id).get.key}?" +
      s"${FakeExportObjectStore.Credential}&expires=900"
