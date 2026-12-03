package ai.starlake.quack.ondemand.api

import ai.starlake.quack.edge.adapter.NodeLoadTracker
import ai.starlake.quack.model.{DuckDbCatalogs, Tenant}
import ai.starlake.quack.ondemand.PoolSupervisor
import ai.starlake.quack.ondemand.auth.SessionScope
import ai.starlake.quack.ondemand.initsql.{InitSqlChecker, InitSqlRefusal, InitSqlVerdict}
import ai.starlake.quack.ondemand.manifest.{ConfigManifest, ManifestImporter}
import ai.starlake.quack.ondemand.runtime.testkit.{LogCapture, StubQuackBackend}
import ai.starlake.quack.ondemand.state.InMemoryControlPlaneStore
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import ch.qos.logback.classic.Level
import io.circe.yaml.v12.parser
import org.scalatest.OptionValues
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** `__qod_` names QoD's own catalogs on a node (`__qod_split`, decision 15): no new database's
  * catalog alias (its catalogAlias, else its dbName) and no new federated source alias may start
  * with it, in any case, `400 reserved_name` on create and update, for every caller. A stored one
  * keeps working and keeps taking updates that leave it alone, and a manifest import keeps it with
  * one ERROR line, so a backup always restores. The federated sources' REST side is in
  * [[FederatedSourceHandlersSpec]].
  */
class ReservedCatalogAliasSpec extends AnyFlatSpec with Matchers with OptionValues:

  private val superuser: SessionScope.Resolver   = _ => SessionScope.Superuser
  private val tenantAdmin: SessionScope.Resolver = _ => SessionScope(false, Set("acme"))

  private val fileMeta = Map("dbName" -> "acme_lake", "schemaName" -> "main")

  private def fixture() =
    val store = new InMemoryControlPlaneStore()
    val sup   = new PoolSupervisor(new StubQuackBackend(), new NodeLoadTracker, store)
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    (store, sup, new TenantDbHandlers(sup, requireEncryption = false))

  private def createFile(h: TenantDbHandlers, metastore: Map[String, String]) =
    h.createTenantDb(
      TenantDbRequest(
        tenant = "acme",
        name = "lake",
        kind = "duckdb-file",
        metastore = metastore,
        dataPath = "/nonexistent/ddb/acme_lake.duckdb"
      ),
      None
    )(superuser)
      .unsafeRunSync()

  private def assertReserved(res: Either[(sttp.model.StatusCode, ErrorResponse), ?]): Unit =
    val (status, err) = res.left.toOption.value
    status.code shouldBe 400
    err.error shouldBe "reserved_name"
    err.message should include(DuckDbCatalogs.ReservedPrefix)

  private def stored(store: InMemoryControlPlaneStore, name: String) =
    store.snapshot().tenantDbs.find(_.name == name)

  "DuckDbCatalogs.isReserved" should "match the prefix in any ASCII case, and nothing else" in {
    List("__qod_split", "__QOD_split", "__Qod_x", "__qod_").foreach(a =>
      withClue(a)(DuckDbCatalogs.isReserved(a) shouldBe true)
    )
    List("_qod_x", "qod_x", "__qodx", "x__qod_", "__ducklake_metadata_x", "").foreach(a =>
      withClue(a)(DuckDbCatalogs.isReserved(a) shouldBe false)
    )
    DuckDbCatalogs.isReserved(DuckDbCatalogs.Internal) shouldBe true
  }

  "database/create" should "refuse a reserved catalogAlias or dbName, writing nothing" in {
    for meta <- List(
        fileMeta + ("catalogAlias" -> "__qod_split"),
        fileMeta + ("catalogAlias" -> "__QOD_mine"),
        Map("dbName" -> "__qod_lake", "schemaName" -> "main")
      )
    do
      val (store, sup, h) = fixture()
      withClue(meta)(assertReserved(createFile(h, meta)))
      stored(store, "acme_lake") shouldBe None
      sup.findTenantDb("acme", "acme_lake") shouldBe None
    // The premise: the same create with another alias goes through.
    val (_, _, h) = fixture()
    createFile(h, fileMeta + ("catalogAlias" -> "sales")).isRight shouldBe true
  }

  it should "refuse a tenant admin's reserved alias before initSql's check starts a process" in {
    val asked                   = new java.util.concurrent.atomic.AtomicInteger(0)
    val checker: InitSqlChecker = _ =>
      asked.incrementAndGet()
      IO.pure(InitSqlVerdict.Checked(1, List(InitSqlRefusal(1, "refused"))))
    val (store, sup, _) = fixture()
    val h = new TenantDbHandlers(sup, requireEncryption = false, initSqlChecker = checker)
    def create(alias: String) =
      h.createTenantDb(
        TenantDbRequest(
          tenant = "acme",
          name = "mem",
          kind = "memory",
          metastore = Map("catalogAlias" -> alias),
          initSql = "SET threads = 2;"
        ),
        None
      )(tenantAdmin)
        .unsafeRunSync()
    assertReserved(create("__qod_mine"))
    asked.get shouldBe 0
    stored(store, "acme_mem") shouldBe None
    // The premise: the same create with another alias reaches the check.
    create("mine").left.toOption.value._2.error shouldBe "init_sql_refused"
    asked.get shouldBe 1
  }

  // A tenant admin meets the same check (it sits in the supervisor, for every writer): on create
  // above, ahead of initSql's check, and on update here.
  "database/update" should "refuse moving the catalog alias to a reserved one, leaving the row" in {
    val (store, _, h) = fixture()
    createFile(h, fileMeta).isRight shouldBe true
    for scope <- List(superuser, tenantAdmin) do
      assertReserved(
        h.update(
          UpdateTenantDbRequest(
            "acme",
            "acme_lake",
            metastore = Some(fileMeta + ("catalogAlias" -> "__qod_split"))
          ),
          None
        )(scope)
          .unsafeRunSync()
      )
    stored(store, "acme_lake").value.metastore shouldBe fileMeta
  }

  it should "refuse a tenant admin's move to a reserved alias before initSql's check starts a process" in {
    val asked                   = new java.util.concurrent.atomic.AtomicInteger(0)
    val checker: InitSqlChecker = _ =>
      asked.incrementAndGet()
      IO.pure(InitSqlVerdict.Checked(1, Nil))
    val (store, sup, plain) = fixture()
    createFile(plain, fileMeta).isRight shouldBe true
    val h = new TenantDbHandlers(sup, requireEncryption = false, initSqlChecker = checker)
    def update(alias: String) =
      h.update(
        UpdateTenantDbRequest(
          "acme",
          "acme_lake",
          metastore = Some(fileMeta + ("catalogAlias" -> alias)),
          initSql = Some("SET threads = 2;")
        ),
        None
      )(tenantAdmin)
        .unsafeRunSync()
    assertReserved(update("__qod_mine"))
    asked.get shouldBe 0
    stored(store, "acme_lake").value.metastore shouldBe fileMeta
    // The premise: the same update with another alias reaches the check.
    update("mine").isRight shouldBe true
    asked.get shouldBe 1
  }

  it should "keep taking updates that leave a stored reserved alias as it is" in {
    val (store, sup, h) = fixture()
    createFile(h, fileMeta).isRight shouldBe true
    val reserved = fileMeta + ("catalogAlias" -> "__qod_old")
    store.upsertTenantDb(stored(store, "acme_lake").value.copy(metastore = reserved))
    sup.restore()
    h.update(UpdateTenantDbRequest("acme", "acme_lake", defaultSchema = Some("main")), None)(
      superuser
    ).unsafeRunSync()
      .isRight shouldBe true
    // Sent again as stored, in another case: the same catalog, still accepted.
    h.update(
      UpdateTenantDbRequest(
        "acme",
        "acme_lake",
        metastore = Some(fileMeta + ("catalogAlias" -> "__QOD_OLD"))
      ),
      None
    )(superuser)
      .unsafeRunSync()
      .isRight shouldBe true
    // Moving it to another reserved alias is a new reserved alias: refused.
    assertReserved(
      h.update(
        UpdateTenantDbRequest(
          "acme",
          "acme_lake",
          metastore = Some(fileMeta + ("catalogAlias" -> "__qod_new"))
        ),
        None
      )(superuser)
        .unsafeRunSync()
    )
    // Moving it away from the reserved prefix is the fix.
    h.update(
      UpdateTenantDbRequest(
        "acme",
        "acme_lake",
        metastore = Some(fileMeta + ("catalogAlias" -> "sales"))
      ),
      None
    )(superuser)
      .unsafeRunSync()
      .isRight shouldBe true
    stored(store, "acme_lake").value.metastore.get("catalogAlias") shouldBe Some("sales")
  }

  // ---------- manifest import ----------

  private val manifest: String =
    s"""apiVersion: quack-on-demand/v1
       |kind: ConfigManifest
       |exportedAt: '2026-12-03T00:00:00Z'
       |exportedFrom: { managerVersion: test, hostname: host }
       |tenants:
       |  - name: acme
       |    tenantDbs:
       |      - name: acme_lake
       |        kind: duckdb-file
       |        dataPath: /nonexistent/ddb/acme_lake.duckdb
       |        metastore:
       |          "dbName": "acme_lake"
       |          "schemaName": "main"
       |          "catalogAlias": "__qod_old"
       |        federatedSources:
       |          - alias: __qod_fed
       |            setupSql: "SELECT 1"
       |          - alias: fedok
       |            setupSql: "SELECT 1"
       |""".stripMargin

  private def manifestHandlers(store: InMemoryControlPlaneStore): ManifestHandlers =
    val sup = new PoolSupervisor(StubQuackBackend.noop(), new NodeLoadTracker, store)
    new ManifestHandlers(
      store,
      sup,
      managerVersion = "test",
      hostname = "host",
      requireEncryption = false
    )

  "a manifest import" should "keep a stored reserved catalog alias, with one ERROR line" in {
    val noSources = manifest.linesIterator.takeWhile(!_.contains("federatedSources")).mkString("\n")
    val store     = new InMemoryControlPlaneStore()
    val (result, events) = LogCapture.logged(ManifestImporter.getClass.getName)(
      manifestHandlers(store).importYaml(noSources + "\n", None)(superuser).unsafeRunSync()
    )
    result.isRight shouldBe true
    stored(store, "acme_lake").value.metastore.get("catalogAlias") shouldBe Some("__qod_old")
    val lines = events
      .filter(_.getLevel == Level.ERROR)
      .map(_.getFormattedMessage)
      .filter(_.contains(DuckDbCatalogs.ReservedPrefix))
    lines.size shouldBe 1
    lines.head should include("'acme_lake'")
    lines.head should include("'acme'")
  }

  "ManifestImporter.reservedAliases" should "name each catalog and source alias, once each" in {
    val m     = parser.parse(manifest).flatMap(_.as[ConfigManifest]).toOption.value
    val lines = ManifestImporter.reservedAliases(m)
    lines.size shouldBe 2
    lines.exists(l => l.contains("'acme_lake'") && l.contains("'__qod_old'")) shouldBe true
    lines.exists(l => l.contains("'acme_lake'") && l.contains("'__qod_fed'")) shouldBe true
    lines.exists(_.contains("fedok")) shouldBe false
    lines.foreach(_ should include("imported as it is"))
  }
