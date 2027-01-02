package ai.starlake.quack.ondemand.api

import ai.starlake.quack.edge.adapter.NodeLoadTracker
import ai.starlake.quack.model.{Tenant, TenantDb, TenantDbKind}
import ai.starlake.quack.ondemand.PoolSupervisor
import ai.starlake.quack.ondemand.auth.SessionScope
import ai.starlake.quack.ondemand.catalog.{DuckLakeCatalogReader, NodeCatalog, NodeCatalogFailure}
import ai.starlake.quack.ondemand.runtime.QuackBackend
import ai.starlake.quack.ondemand.runtime.testkit.StubQuackBackend
import ai.starlake.quack.ondemand.state.InMemoryControlPlaneStore
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import sttp.model.StatusCode

class CatalogHandlersSpec extends AnyFlatSpec with Matchers:

  // Key-less caller over a superuser fixture: TenantScopeCheck admits, the gate still
  // resolves tenant + tenant-db against the supervisor.
  private val NoKey: Option[String]                 = None
  private val SuperuserScope: SessionScope.Resolver = _ => SessionScope.Superuser

  private def stubBackend: QuackBackend = StubQuackBackend.noop()

  /** Supervisor over a seeded in-memory store: tenant `acme` with one tenant-db `acme_default`, so
    * the handlers' gate (tenant resolve -> scope check -> tenant-db lookup) admits the fixture
    * coordinates. Kind checks go through the injectable `kindOf`, not the store row.
    */
  private def supervisor(): (PoolSupervisor, InMemoryControlPlaneStore) =
    val store = new InMemoryControlPlaneStore()
    store.upsertTenant(Tenant(id = "acme", displayName = "acme", authProvider = "db"))
    store.upsertTenantDb(
      TenantDb(
        id = "td-default01",
        tenantId = "acme",
        name = "acme_default",
        kind = TenantDbKind.InMemory,
        metastore = Map.empty,
        dataPath = ""
      )
    )
    val sup = new PoolSupervisor(stubBackend, new NodeLoadTracker, store)
    sup.restore()
    (sup, store)

  // Stub reader the handler talks to; the resolveReader function lets us
  // control per-tenant routing without spinning up Hikari.
  trait Stubs:
    val schemas  = List(CatalogSchemaEntry("main", 0), CatalogSchemaEntry("tpch1", 1))
    val region   = CatalogTableEntry("tpch1", "region", 5L, 1, Some("s3://lake/tpch1/region/"))
    val column   = CatalogColumnEntry(0, "r_regionkey", "INTEGER", false, false)
    val file     = CatalogDataFileEntry("s3://lake/tpch1/region.parquet", 2048L, 5L, 1L)
    val snapshot = CatalogSnapshotEntry(
      snapshotId = 3L,
      committedAt = "2026-07-07T00:00:00Z",
      schemaVersion = 1L,
      changes = "inserted_into_table:1",
      rowsAdded = 5L,
      filesAdded = 1,
      filesRemoved = 0,
      affectedTables = List(CatalogTableRef("tpch1", "region"))
    )
    var seenAsOf: Option[Long]              = None
    var seenLimit: Option[Int]              = None
    var seenBefore: Option[Long]            = None
    var seenTable: Option[(String, String)] = None

    // Subclass `DuckLakeCatalogReader` for the stub. The base class wants
    // a HikariDataSource - we pass null since none of the methods we
    // override touch it.
    val reader: DuckLakeCatalogReader = new DuckLakeCatalogReader(null):
      override def listSchemas(): List[CatalogSchemaEntry]             = schemas
      override def listTables(schema: String): List[CatalogTableEntry] =
        if schema == "tpch1" then List(region) else Nil
      override def listSnapshots(
          limit: Int = 200,
          before: Option[Long] = None,
          table: Option[(String, String)] = None
      ): List[CatalogSnapshotEntry] =
        seenLimit = Some(limit)
        seenBefore = before
        seenTable = table
        List(snapshot)
      override def getTable(schema: String, table: String, asOf: Option[Long] = None) =
        seenAsOf = asOf
        if schema == "tpch1" && table == "region" then
          Some(CatalogTableDetailResponse(region, List(column), List(file)))
        else None
      override def snapshotExists(id: Long): Boolean                       = id == 3L
      override def maxSnapshotId(): Option[Long]                           = Some(3L)
      override def snapshotAtOrBefore(ts: java.time.Instant): Option[Long] = Some(3L)

    val (sup, store) = supervisor()
    val handlers     = new CatalogHandlers((_, _) => reader, sup, store)

    def getTable(table: String, asOf: Option[Long] = None) =
      handlers.getTable("acme", "acme_default", "tpch1", table, asOf, None, None, NoKey)(
        SuperuserScope
      )

  "listSchemas" should "return what the reader returns" in new Stubs:
    handlers.listSchemas("acme", "acme_default", NoKey)(SuperuserScope) shouldBe Right(schemas)

  "listSchemas" should "404 an unknown tenant" in new Stubs:
    val out = handlers.listSchemas("nope", "acme_default", NoKey)(SuperuserScope)
    out.left.toOption.get._1 shouldBe StatusCode.NotFound

  "listSchemas" should "404 an unknown tenant-db" in new Stubs:
    val out = handlers.listSchemas("acme", "ghost_db", NoKey)(SuperuserScope)
    out.left.toOption.get._1 shouldBe StatusCode.NotFound

  "listTables" should "filter by schema" in new Stubs:
    handlers.listTables("acme", "acme_default", "tpch1", NoKey)(SuperuserScope) shouldBe
      Right(List(region))
    handlers.listTables("acme", "acme_default", "main", NoKey)(SuperuserScope) shouldBe Right(Nil)

  "getTable" should "return the detail when present" in new Stubs:
    val detail = getTable("region").toOption.get
    detail.columns shouldBe List(column)
    detail.dataFiles shouldBe List(file)

  "getTable" should "404 when missing" in new Stubs:
    getTable("ghost").left.toOption.get._1 shouldBe StatusCode.NotFound

  "listSnapshots" should "return what the reader returns" in new Stubs:
    handlers.listSnapshots("acme", "acme_default", None, None, None, NoKey)(SuperuserScope) shouldBe
      Right(List(snapshot))

  "listSnapshots" should "return Nil for non-DuckLake tenant-dbs" in new Stubs:
    val gated =
      new CatalogHandlers((_, _) => reader, sup, store, (_, _) => Some(TenantDbKind.InMemory))
    gated.listSnapshots("acme", "acme_default", None, None, None, NoKey)(
      SuperuserScope
    ) shouldBe Right(Nil)

  "listSnapshots" should "default limit to 200 when None" in new Stubs:
    handlers.listSnapshots("acme", "acme_default", None, None, None, NoKey)(SuperuserScope)
    seenLimit shouldBe Some(200)
    seenBefore shouldBe None

  "listSnapshots" should "clamp limit 5000 to 1000" in new Stubs:
    handlers.listSnapshots("acme", "acme_default", Some(5000), None, None, NoKey)(SuperuserScope)
    seenLimit shouldBe Some(1000)

  "listSnapshots" should "clamp limit 0 to 1" in new Stubs:
    handlers.listSnapshots("acme", "acme_default", Some(0), None, None, NoKey)(SuperuserScope)
    seenLimit shouldBe Some(1)

  "listSnapshots" should "pass before through unchanged" in new Stubs:
    handlers.listSnapshots("acme", "acme_default", Some(10), Some(42L), None, NoKey)(SuperuserScope)
    seenLimit shouldBe Some(10)
    seenBefore shouldBe Some(42L)

  "getTable" should "pass asOf through to the reader" in new Stubs:
    getTable("region", asOf = Some(3L))
    seenAsOf shouldBe Some(3L)

  "listSnapshots" should "parse and pass valid schema.table through" in new Stubs:
    handlers.listSnapshots("acme", "acme_default", None, None, Some("tpch1.region"), NoKey)(
      SuperuserScope
    )
    seenTable shouldBe Some(("tpch1", "region"))

  "listSnapshots" should "read a nested and a quoted schema in the table filter" in new Stubs:
    def filtered(table: String) =
      handlers.listSnapshots("acme", "acme_default", None, None, Some(table), NoKey)(SuperuserScope)
      seenTable
    filtered("a.main.t") shouldBe Some(("a.main", "t"))
    filtered("\"a.main\".t") shouldBe Some(("\"a.main\"", "t"))
    filtered("main.\"t.1\"") shouldBe Some(("main", "t.1"))

  "listSnapshots" should "400 a table filter that names no schema and table" in new Stubs:
    List("nodot", ".suffix", "prefix.", "a..t", "\"a.t", "").foreach { bad =>
      withClue(s"[$bad] ") {
        val out = handlers
          .listSnapshots("acme", "acme_default", None, None, Some(bad), NoKey)(SuperuserScope)
        out.left.toOption.map(e => (e._1, e._2.error)) shouldBe
          Some((StatusCode.BadRequest, "invalid_filter"))
      }
    }
    seenLimit shouldBe None

  /** Records which node-catalog reads the handler delegated; `failWith` makes every read fail. */
  trait NodeStubs extends Stubs:
    var nodeCalls: List[String]              = Nil
    var failWith: Option[NodeCatalogFailure] = None
    val orders                               = CatalogTableEntry("sales", "orders", 2L, 0, None)
    val node: NodeCatalog                    = new NodeCatalog:
      private def answer[T](call: String)(v: T) =
        nodeCalls = nodeCalls :+ call
        failWith.toLeft(v)
      def listSchemas(tenant: String, tenantDb: String) =
        answer(s"schemas $tenant/$tenantDb")(List(CatalogSchemaEntry("sales", 1)))
      def listTables(tenant: String, tenantDb: String, schema: String) =
        answer(s"tables $schema")(if schema == "sales" then List(orders) else Nil)
      def getTable(tenant: String, tenantDb: String, schema: String, table: String) =
        answer(s"table $schema.$table")(
          Option.when(table == "orders")(
            CatalogTableDetailResponse(
              orders,
              List(CatalogColumnEntry(1, "id", "INTEGER", false, true)),
              Nil
            )
          )
        )
    val fileHandlers = new CatalogHandlers(
      (_, _) => reader,
      sup,
      store,
      (_, _) => Some(TenantDbKind.DuckDbFile),
      nodeCatalog = Some(node)
    )
    def fileTable(table: String, asOf: Option[Long] = None) =
      fileHandlers.getTable("acme", "acme_default", "sales", table, asOf, None, None, NoKey)(
        SuperuserScope
      )

  "a duckdb-file tenant-db" should "list schemas and tables from the node catalog" in new NodeStubs:
    fileHandlers.listSchemas("acme", "acme_default", NoKey)(SuperuserScope) shouldBe
      Right(List(CatalogSchemaEntry("sales", 1)))
    fileHandlers.listTables("acme", "acme_default", "sales", NoKey)(SuperuserScope) shouldBe
      Right(List(orders))
    nodeCalls shouldBe List("schemas acme/acme_default", "tables sales")

  it should "return the table detail from the node catalog and 404 a missing table" in new NodeStubs:
    fileTable("orders").toOption.get.columns.map(_.name) shouldBe List("id")
    fileTable("ghost").left.toOption.get._1 shouldBe StatusCode.NotFound

  it should "400 a time-travel selector without asking the node" in new NodeStubs:
    val out = fileTable("orders", asOf = Some(3L))
    out.left.toOption.get._1 shouldBe StatusCode.BadRequest
    out.left.toOption.get._2.error shouldBe "invalid_selector"
    nodeCalls shouldBe Nil

  it should "404 no_pool when the database has no pool" in new NodeStubs:
    failWith = Some(NodeCatalogFailure.NoPool)
    val out = fileHandlers.listSchemas("acme", "acme_default", NoKey)(SuperuserScope)
    out.left.toOption.get._1 shouldBe StatusCode.NotFound
    out.left.toOption.get._2.error shouldBe "no_pool"

  it should "502 catalog_unavailable on a node failure or timeout" in new NodeStubs:
    failWith = Some(NodeCatalogFailure.Failed("boom"))
    val out = fileHandlers.listTables("acme", "acme_default", "sales", NoKey)(SuperuserScope)
    out.left.toOption.get._1 shouldBe StatusCode.BadGateway
    out.left.toOption.get._2.error shouldBe "catalog_unavailable"
    failWith = Some(NodeCatalogFailure.TimedOut)
    fileTable("orders").left.toOption.get._2.error shouldBe "catalog_unavailable"

  it should "keep snapshots empty and never touch the DuckLake reader" in new NodeStubs:
    fileHandlers.listSnapshots("acme", "acme_default", None, None, None, NoKey)(
      SuperuserScope
    ) shouldBe Right(Nil)
    seenLimit shouldBe None

  it should "stay empty when no node catalog is wired" in new Stubs:
    val bare =
      new CatalogHandlers((_, _) => reader, sup, store, (_, _) => Some(TenantDbKind.DuckDbFile))
    bare.listSchemas("acme", "acme_default", NoKey)(SuperuserScope) shouldBe Right(Nil)
    bare.listTables("acme", "acme_default", "sales", NoKey)(SuperuserScope) shouldBe Right(Nil)

  // ---------- Managed storage: the real bucket is a superuser's to see ----------

  /** The [[Stubs]] reader's tables live in the managed bucket here. */
  trait ManagedStubs extends Stubs:
    override val region =
      CatalogTableEntry("tpch1", "region", 5L, 1, Some("s3://qod-managed/acme_default-0/region/"))
    override val file = CatalogDataFileEntry(
      "http://127.0.0.1:19000/qod-managed/acme_default-0/region/f.parquet",
      2048L,
      5L,
      1L
    )
    val managedSup: PoolSupervisor =
      val st = new InMemoryControlPlaneStore()
      st.upsertTenant(Tenant(id = "acme", displayName = "acme", authProvider = "db"))
      st.upsertTenantDb(
        TenantDb(
          id = "td-default01",
          tenantId = "acme",
          name = "acme_default",
          kind = TenantDbKind.DuckLake,
          metastore = Map.empty,
          dataPath = ""
        )
      )
      val s = new PoolSupervisor(
        stubBackend,
        new NodeLoadTracker,
        st,
        managedStore = Some(
          ai.starlake.quack.ManagedObjectStoreConfig(
            enabled = true,
            endpoint = "http://127.0.0.1:19000",
            bucket = "qod-managed"
          )
        )
      )
      s.restore()
      s
    val managed = new CatalogHandlers((_, _) => reader, managedSup, store)
    val TenantAdmin: SessionScope.Resolver =
      _ => SessionScope(superuser = false, manageableTenants = Set("acme"))

  "listTables and getTable (managed storage)" should "show a tenant the display bucket" in new ManagedStubs:
    val tables = managed.listTables("acme", "acme_default", "tpch1", NoKey)(TenantAdmin)
    tables.toOption.get.map(_.folder) shouldBe
      List(Some("s3://managed-storage/acme_default-0/region/"))
    val detail = managed
      .getTable("acme", "acme_default", "tpch1", "region", None, None, None, NoKey)(TenantAdmin)
      .toOption
      .get
    detail.table.folder shouldBe Some("s3://managed-storage/acme_default-0/region/")
    detail.dataFiles.map(_.path) shouldBe
      List("s3://managed-storage/acme_default-0/region/f.parquet")

  it should "show a superuser the real paths" in new ManagedStubs:
    managed.listTables("acme", "acme_default", "tpch1", NoKey)(SuperuserScope) shouldBe
      Right(List(region))
    managed
      .getTable("acme", "acme_default", "tpch1", "region", None, None, None, NoKey)(SuperuserScope)
      .toOption
      .get
      .dataFiles shouldBe List(file)

  // ---------- Schema paths (#363) ----------

  "a schema path" should "reach the reader in its one spelling, and 400 when it is none" in new Stubs:
    var asked: List[String]                    = Nil
    override val reader: DuckLakeCatalogReader = new DuckLakeCatalogReader(null):
      override def listTables(schema: String): List[CatalogTableEntry] =
        asked = asked :+ schema
        Nil
      override def getTable(schema: String, table: String, asOf: Option[Long] = None) =
        asked = asked :+ schema
        None
    override val handlers      = new CatalogHandlers((_, _) => reader, sup, store)
    def tables(schema: String) =
      handlers.listTables("acme", "acme_default", schema, NoKey)(SuperuserScope)
    def detail(schema: String) =
      handlers.getTable("acme", "acme_default", schema, "t", None, None, None, NoKey)(
        SuperuserScope
      )
    tables("a.main")
    tables("\"a\".main")
    detail("\"a.main\"")
    asked shouldBe List("a.main", "a.main", "\"a.main\"")
    List("a..main", "\"a", "").foreach { bad =>
      tables(bad).left.toOption.map(_._1) shouldBe Some(StatusCode.BadRequest)
      detail(bad).left.toOption.map(_._2.error) shouldBe Some("invalid_schema")
    }
    asked should have size 3

  it should "be quoted on a node-held catalog too, which has no nested schema to read" in new Stubs:
    var asked: List[String] = Nil
    val dotted              = CatalogTableEntry("a.main", "t", 1L, 0, None)
    val node: NodeCatalog   = new NodeCatalog:
      def listSchemas(t: String, d: String) = Right(List(CatalogSchemaEntry("a.main", 1)))
      def listTables(t: String, d: String, schema: String) =
        asked = asked :+ schema
        Right(List(dotted))
      def getTable(t: String, d: String, schema: String, table: String) =
        asked = asked :+ schema
        Right(Some(CatalogTableDetailResponse(dotted, Nil, Nil)))
    val held = new CatalogHandlers(
      (_, _) => reader,
      sup,
      store,
      (_, _) => Some(TenantDbKind.DuckDbFile),
      nodeCatalog = Some(node)
    )
    held
      .listSchemas("acme", "acme_default", NoKey)(SuperuserScope)
      .map(_.map(_.name)) shouldBe Right(List("\"a.main\""))
    held
      .listTables("acme", "acme_default", "\"a.main\"", NoKey)(SuperuserScope)
      .map(_.map(_.schema)) shouldBe Right(List("\"a.main\""))
    held
      .getTable("acme", "acme_default", "\"a.main\"", "t", None, None, None, NoKey)(SuperuserScope)
      .map(_.table.schema) shouldBe Right("\"a.main\"")
    asked shouldBe List("a.main", "a.main")
    held
      .listTables("acme", "acme_default", "a.main", NoKey)(SuperuserScope)
      .left
      .toOption
      .map(_._2.error) shouldBe Some("nested_schema_unsupported")
    asked should have size 2
