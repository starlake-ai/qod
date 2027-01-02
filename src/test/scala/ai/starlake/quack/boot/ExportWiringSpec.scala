package ai.starlake.quack.boot

import ai.starlake.quack.ExportConfig
import ai.starlake.quack.edge.RouterFailure
import ai.starlake.quack.edge.adapter.NodeLoadTracker
import ai.starlake.quack.edge.auth.AuthenticatedProfile
import ai.starlake.quack.model.{PoolKey, RoleDistribution, Tenant, TenantDb, TenantDbKind}
import ai.starlake.quack.ondemand.PoolSupervisor
import ai.starlake.quack.ondemand.api.{ExecCaller, SessionTokenStore}
import ai.starlake.quack.ondemand.auth.{PatRecheck, SessionScope, TokenRestriction}
import ai.starlake.quack.ondemand.exports.*
import ai.starlake.quack.ondemand.rbac.{
  AuthorizedHandshake,
  AuthzRequest,
  EffectiveSet,
  HandshakeDenial
}
import ai.starlake.quack.ondemand.runtime.testkit.StubQuackBackend
import ai.starlake.quack.ondemand.state.{InMemoryControlPlaneStore, RbacUser}
import ai.starlake.quack.ondemand.telemetry.AuditRecorder
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Paths}
import java.time.Instant
import scala.concurrent.duration.*

/** What Main hands the exports: readers that tell "no" from "could not be read", the pool pick, a
  * manager with exports off, and Main's own call sites, which no other spec reaches.
  */
class ExportWiringSpec extends AnyFlatSpec with Matchers:

  private val pool   = PoolKey("acme", "acme_sales", "bi")
  private val alice  = RbacUser("u-1", Some("acme"), "alice", kind = "user")
  private val caller =
    ExecCaller("c-1", "alice", TokenRestriction.Unrestricted, superuserAdmissible = false)

  "poolAdmits" should "answer the pool's decision, and throw when there is none" in {
    def admits(decision: Either[HandshakeDenial, AuthorizedHandshake]): Boolean =
      ExportWiring.poolAdmits((_: AuthzRequest) => decision)(caller, pool)
    val granted = EffectiveSet(alice, Nil, Nil, Nil, Nil)
    admits(Right(AuthorizedHandshake(pool, "acme", "p-1", alice, granted))) shouldBe true
    admits(Left(HandshakeDenial.Denied("no grant"))) shouldBe false
    an[IllegalStateException] should be thrownBy
      admits(Left(HandshakeDenial.Unavailable("OPA unreachable")))
  }

  "sessionLive" should "be true for a session that stands, and throw when it cannot tell" in {
    import SessionTokenStore.LookupResult
    val session = SessionTokenStore.Session(
      AuthenticatedProfile("alice", "user", Set.empty, Map.empty, "db", Some("acme")),
      SessionScope.NoAccess,
      Instant.now()
    )
    ExportWiring.sessionLive(_ => LookupResult.Ok(session))("t") shouldBe true
    List(LookupResult.NoSession, LookupResult.Invalid, LookupResult.Expired, LookupResult.Revoked)
      .foreach(r => ExportWiring.sessionLive(_ => r)("t") shouldBe false)
    an[java.sql.SQLException] should be thrownBy
      ExportWiring.sessionLive(_ => throw new java.sql.SQLException("down"))("t")
  }

  "patLive" should "tell a stopped token from one that could not be read" in {
    ExportWiring.patLive(PatRecheck.Live(None)) shouldBe Some(true)
    ExportWiring.patLive(PatRecheck.Stopped) shouldBe Some(false)
    ExportWiring.patLive(PatRecheck.Unavailable) shouldBe None
  }

  private def supervisor(
      controlPlane: InMemoryControlPlaneStore = new InMemoryControlPlaneStore()
  ): PoolSupervisor =
    val sup = new PoolSupervisor(
      StubQuackBackend.noop(),
      new NodeLoadTracker,
      controlPlane,
      defaultMetastore = Map("pgHost" -> "pg.qod.internal")
    )
    sup.restore()
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup

  "pickPool" should "pick the database's pool, and answer every miss with one 404" in {
    val sup = supervisor()
    List("sales", "spare").foreach(db =>
      sup
        .createTenantDb("acme", db, TenantDbKind.InMemory, Map.empty, "", writerTrusted = true)
        .unsafeRunSync()
    )
    sup.createPool(pool, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val pick = ExportWiring.pickPool(sup)
    pick("acme", "acme_sales", None) shouldBe Right(pool)
    pick("acme", "acme_sales", Some("bi")) shouldBe Right(pool)

    def refused(db: String, named: Option[String]): ExportError =
      pick("acme", db, named).left.getOrElse(fail("a pool was picked"))
    // A pool that serves another database, one that is not there, and a database without a pool.
    val misses = List(
      refused("acme_spare", Some("bi")),
      refused("acme_sales", Some("none")),
      refused("acme_spare", None),
      refused("acme_none", None)
    )
    misses.map(e => (e.kind, e.code)).distinct shouldBe
      List((ExportError.Kind.NotFound, "pool_not_found"))
    // Where that pool is instead is not told.
    misses.head.message should not include "acme_sales"
  }

  it should "pick the database's pool for exports, whatever pool was named" in {
    val sup = supervisor()
    List("sales", "spare").foreach(db =>
      sup
        .createTenantDb("acme", db, TenantDbKind.InMemory, Map.empty, "", writerTrusted = true)
        .unsafeRunSync()
    )
    val forExports = PoolKey("acme", "acme_sales", "exports")
    val elsewhere  = PoolKey("acme", "acme_spare", "hr")
    List(pool, forExports, elsewhere).foreach(k =>
      sup.createPool(k, RoleDistribution(0, 0, 1)).unsafeRunSync()
    )
    val pick  = ExportWiring.pickPool(sup)
    val named = List(None, Some("exports"), Some("bi"), Some("none"))
    sup.setPoolExports(forExports, true).unsafeRunSync() shouldBe Right(())
    // Disabled or stopped, it is still the one: an export fails there and never goes elsewhere.
    List[() => Any](
      () => (),
      () => sup.setPoolDisabled(forExports, disabled = true).unsafeRunSync(),
      () => sup.stopPool(forExports, force = true).unsafeRunSync()
    ).foreach { change =>
      change()
      named.map(pick("acme", "acme_sales", _)).distinct shouldBe List(Right(forExports))
    }
    pick("acme", "acme_spare", None) shouldBe Right(elsewhere)
    // Gone, the database picks as before.
    sup.deletePool(forExports, force = true).unsafeRunSync()
    named.take(3).map(p => pick("acme", "acme_sales", p).toOption) shouldBe
      List(Some(pool), None, Some(pool))
  }

  "The exports" should "withhold an error that names the manager's own Postgres server" in {
    val controlPlane = new InMemoryControlPlaneStore()
    val sup          = supervisor(controlPlane)
    sup
      .createTenantDb("acme", "sales", TenantDbKind.InMemory, Map.empty, "", writerTrusted = true)
      .unsafeRunSync()
    sup.createPool(pool, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val id = controlPlane.upsertUserWithHash(Some("acme"), "alice", "x", "user")
    sup.grantPoolPermission("acme", None, Some(id), None).unsafeRunSync().isRight shouldBe true

    val store = new InMemoryExportStore
    store.insertDestination(
      ExportDestination(
        id = ExportDestination.newId(),
        tenantId = "acme",
        name = "out",
        location = "s3://exports/out/",
        endpoint = None,
        region = None,
        urlStyle = None,
        accessKeyId = "AKIA",
        secretAccessKey = "s",
        maxBytes = None,
        linkSeconds = 0,
        signedInLinks = false,
        createdAt = 0L,
        updatedAt = 0L,
        createdBy = None
      )
    )
    val wiring = new ExportWiring(
      ExportConfig(enabled = true),
      store,
      workspace = Some(ExportWorkspace.open(Files.createTempDirectory("qod-wiring"))),
      sup,
      execute = (_, _, _) =>
        IO.pure(Left(RouterFailure.BadRequest("IO Error: host=pg.qod.internal refused"))),
      isLoneRead = _ => true,
      statementTimeout = None,
      session = _ => SessionTokenStore.LookupResult.NoSession,
      pat = _ => PatRecheck.Live(None),
      grant = _ => None,
      dataFolders = () => Right(Nil),
      limits = ExportDestinationRules.Limits(Nil, 1L << 20, 0, None, None),
      audit = AuditRecorder.noop,
      touch = _ => ()
    )
    val asked = wiring.service
      .submit(
        ExportRequester(
          alice.copy(id = id),
          ExportCredential.Pat("p-1"),
          TokenRestriction.Unrestricted,
          Some("p-1")
        ),
        ExportRequest("acme_sales", None, "SELECT 1", "out", "csv", spreadsheet = false)
      )
      .unsafeRunSync()
    val job   = asked.fold(e => fail(e.toString), _.id)
    def ended = store.job(job).filter(_.status != ExportStatus.Running)
    val until = System.nanoTime() + 20.seconds.toNanos
    while ended.isEmpty && System.nanoTime() < until do Thread.sleep(5)
    ended.map(j => (j.errorCode, j.error)) shouldBe
      Some((Some("failed"), Some(TenantDb.ServerTextWithheld)))
  }

  "A manager with exports off" should "refuse a new export and still answer the lists" in {
    val wiring = new ExportWiring(
      ExportConfig(enabled = false),
      new InMemoryExportStore,
      workspace = None,
      supervisor(),
      execute = (_, _, _) => IO.raiseError(new AssertionError("nothing may run")),
      isLoneRead = _ => true,
      statementTimeout = None,
      session = _ => SessionTokenStore.LookupResult.NoSession,
      pat = _ => PatRecheck.Stopped,
      grant = _ => None,
      dataFolders = () => Right(Nil),
      limits = ExportDestinationRules.Limits(Nil, 1L << 20, 0, None, None),
      audit = AuditRecorder.noop,
      touch = _ => ()
    )
    val asked = wiring.service
      .submit(
        ExportRequester(
          alice,
          ExportCredential.Pat("p-1"),
          TokenRestriction.Unrestricted,
          Some("p-1")
        ),
        ExportRequest("acme_sales", None, "SELECT 1", "out", "csv", spreadsheet = false)
      )
      .unsafeRunSync()
    asked.left.map(_.code) shouldBe Left("export_disabled")
    val viewer = ExportViewer(Some(alice.id), superuser = false, _ => false, onlyToken = None)
    wiring.service.list(viewer, None, 50).unsafeRunSync() shouldBe Right(Nil)
    wiring.service.destinations("acme").unsafeRunSync() shouldBe Right(Nil)
  }

  "Main" should "wire the exports, their sweep and their stop" in {
    val main = Files
      .readString(Paths.get("src/main/scala/ai/starlake/quack/Main.scala"))
      .linesIterator
      .filterNot(_.trim.startsWith("//"))
      .mkString("\n")
      .replaceAll("\\s+", "")
    def includes(code: String): Unit =
      withClue(s"Main must hold $code: ")(main should include(code.replaceAll("\\s+", "")))

    includes("BootPreflight.checkExport(mgrCfg0.queryExport).left.foreach(sys.error)")
    includes("val exportWorkspace = Option.when(mgrCfg.queryExport.enabled)(")
    includes("execute = routedExecutor(recordExecution = true),")
    // A session is read again with its account, not by its signature alone.
    includes("session = credentialScopes.lookupResult,")
    includes("exports = Some(exportHandlers),")
    includes("new ai.starlake.quack.mcp.McpExportTools(exportHandlers, credentialScopes.mcpScopeOf")
    includes("stopExports = exportWiring.service.stopAll,")
    includes("oaFiber.traverse_(_.cancel) *> ExportWiring.stopSweep(exFiber) *>")
    // Only the hibernation sweep empties what a touch keeps.
    includes("touch = if mgrCfg.hibernation.enabled then poolActivity.touch else _ => ()")
  }
