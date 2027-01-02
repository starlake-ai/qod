package ai.starlake.quack.security

import ai.starlake.quack.edge.FlightSqlRouter
import ai.starlake.quack.edge.adapter.*
import ai.starlake.quack.edge.authz.*
import ai.starlake.quack.edge.authz.location.{LocationRules, LocationRulesSource}
import ai.starlake.quack.edge.cls.ColumnCatalog
import ai.starlake.quack.edge.config.OpaConfig
import ai.starlake.quack.edge.meta.MetadataFilterRewriter
import ai.starlake.quack.edge.opa.{OpaAuthorizer, OpaClient, OpaDecisionCache}
import ai.starlake.quack.edge.policy.ProtectedWriteGuard
import ai.starlake.quack.model.{PoolKey, Tenant}
import ai.starlake.quack.observability.metrics.{AuthzInstruments, OpaInstruments}
import ai.starlake.quack.ondemand.runtime.{LiveQodNode, QodNodeTestBinary}
import ai.starlake.quack.ondemand.state.{RoleColumnPolicy, RoleRowPolicy}
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import cats.syntax.all.*
import com.sun.net.httpserver.HttpServer
import org.apache.arrow.flight.{FlightCallHeaders, HeaderCallOption}
import org.apache.arrow.flight.sql.FlightSqlClient
import org.apache.arrow.vector.{VarBinaryVector, VarCharVector}
import org.apache.arrow.vector.ipc.ReadChannel
import org.apache.arrow.vector.ipc.message.MessageSerializer
import org.apache.arrow.vector.types.pojo.Schema
import org.http4s.{Header, Headers, Method, Request, Uri}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.typelevel.ci.CIString

import java.io.ByteArrayInputStream
import java.net.InetSocketAddress
import java.nio.channels.Channels
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.util.Base64
import java.util.concurrent.ConcurrentLinkedQueue
import scala.jdk.CollectionConverters.*

/** `GetTables` with `include_schema` (JDBC's `getColumns`) over the real path: a Flight SQL client,
  * the edge, the router, the session handle, a qod-node and the decision route. Each table's schema
  * is the one its own `SELECT * ... LIMIT 0` gives the same caller, for a superuser and for alice,
  * whose role denies a column of `closed.secret`, masks one of `main.people` and filters the rows
  * of `main.docs`. Cancelled without a qod-node build.
  */
class GetTablesSchemaLiveSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  private val Pool = PoolKey(
    SecurityFixtures.TenantId,
    SecurityFixtures.TenantDbName,
    SecurityFixtures.PoolName
  )
  private var dir: Path                    = null
  private var live: LiveQodNode            = null
  private var server: HttpServer           = null
  private var h: FlightEdgeHarness.Harness = null
  private val handle                       = new ThreadLocal[String]
  private val client                       = new QuackHttpClient(TestArrow.sharedAllocator)
  // What the node received, without the router's USE prelude.
  private val received = new ConcurrentLinkedQueue[String]()
  private def path     = h.supervisor.get(Pool).flatMap(FlightSqlRouter.usePath).getOrElse("")

  /** A column of each type a memory table can hold. */
  private val Types = List(
    "b BOOLEAN",
    "i16 HUGEINT",
    "u8 UBIGINT",
    "d DECIMAL(38,10)",
    "s VARCHAR",
    "bl BLOB",
    "tmtz TIMETZ",
    "tsns TIMESTAMP_NS",
    "tstz TIMESTAMPTZ",
    "iv INTERVAL",
    "id UUID",
    "js JSON",
    "en mood",
    "li INTEGER[]",
    "ar VARCHAR[2]",
    "st STRUCT(x INTEGER, \"y.z\" mood)",
    "mp MAP(VARCHAR, INTEGER)",
    "un UNION(n INTEGER, t VARCHAR)",
    "bn BIGNUM",
    "va VARIANT",
    "\"MiXed\" INTEGER"
  )

  override def beforeAll(): Unit =
    if QodNodeTestBinary.path.nonEmpty then
      val minted = new MintedHandles(maxEntries = 100000L)
      server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
      val keys = new NodeKeys(
        NodeKeys.randomSecret(),
        s"http://127.0.0.1:${server.getAddress.getPort}",
        minted = Some(minted),
        paths = _ => path,
        readOnlyCatalogs = ReadOnlyCatalogs.none,
        versions = PolicyVersions.zero
      )
      val fix  = SecurityFixtures.freshStore()
      val role = SecurityFixtures.AdminRoleId
      fix.store.insertRowPolicy(
        RoleRowPolicy("rp-docs", role, "*", "main", "docs", "owner = 'alice'")
      )
      fix.store.insertColumnPolicy(
        RoleColumnPolicy("cp-secret", role, "*", "closed", "secret", "ssn", "deny", None)
      )
      fix.store.insertColumnPolicy(
        RoleColumnPolicy("cp-people", role, "*", "main", "people", "name", "mask", Some("'***'"))
      )
      h = FlightEdgeHarness.boot(
        fix.store,
        wiring = FlightEdgeHarness.RouterWiring(
          onAuthorize = handle.set(_),
          nodeQuery = sql =>
            received.add(sql.replaceFirst("^USE [^;]*; *", ""))
            val prelude = handle.get
            scala.concurrent.blocking(
              client.query(live.endpoint, live.token, sql, None, () => prelude).unsafeRunSync()
            )
          ,
          recordAccess = _ => true,
          spawnNodes = true,
          metadataFilterRewriter =
            new MetadataFilterRewriter(enabled = true, opaTenant = _ => false),
          protectedWriteGuard = new ProtectedWriteGuard(
            new ColumnCatalog.MapCatalog(),
            clsEnabled = true,
            rlsEnabled = true
          ),
          keys = keys
        )
      )
      dir = Files.createTempDirectory("qod-get-columns").toRealPath()
      val rules   = LocationRules(Nil, Nil, Nil, Some(s"$dir/"))
      val decider = new AuthzDecider(
        tenantOf = t => Option.when(t == Pool.tenant)(Tenant(t)),
        tenantCatalogs = _ => Set(Pool.tenantDb),
        poolCatalog = key =>
          h.supervisor.get(key).flatMap(s => AuthzDecider.attachedCatalog(s.kindWire, s.metastore)),
        parentPoolsOf = _ => Nil,
        tenantPolicies = _ => TenantPolicies(Nil, Nil),
        locations = new LocationRulesSource:
          def rulesFor(tenantId: String, userId: String): Either[String, LocationRules] =
            Right(rules)
        ,
        opa = new OpaAuthorizer(
          OpaConfig.default,
          new OpaClient(500, (_, _, _) => Left("no OPA in this spec")),
          new OpaDecisionCache(0),
          OpaInstruments.noop
        ),
        opaCfg = OpaConfig.default
      )
      val app = (new DecideRoute(
        keys,
        minted,
        decider,
        new DryRunResults(),
        _ => path,
        AuthzInstruments.noop
      ).routes <+> new PolicyRoute(keys).routes).orNotFound
      server.setExecutor(java.util.concurrent.Executors.newFixedThreadPool(16))
      server.createContext(
        "/",
        exchange =>
          try
            val body    = exchange.getRequestBody.readAllBytes()
            val headers = exchange.getRequestHeaders.asScala.toList.flatMap((n, vs) =>
              vs.asScala.map(v => Header.Raw(CIString(n), v))
            )
            val request = Request[IO](
              Method.fromString(exchange.getRequestMethod).toOption.get,
              Uri.unsafeFromString(exchange.getRequestURI.toString),
              headers = Headers(headers)
            ).withBodyStream(fs2.Stream.emits(body.toSeq))
            val response = app.run(request).unsafeRunSync()
            val bytes    = response.body.compile.to(Array).unsafeRunSync()
            exchange.sendResponseHeaders(response.status.code, bytes.length.toLong)
            exchange.getResponseBody.write(bytes)
          finally exchange.close()
      )
      server.start()
      val types = Types.mkString(", ")
      live = LiveQodNode.start(
        dir,
        s"""CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');
           |CREATE TABLE memory.main.all_types($types);
           |CREATE VIEW memory.main.v_all AS SELECT * FROM memory.main.all_types;
           |CREATE TABLE memory.main.people(id INTEGER, name VARCHAR, salary DECIMAL(9,2));
           |CREATE TABLE memory.main.docs(id INTEGER, owner VARCHAR, day DATE);
           |CREATE SCHEMA memory.odd;
           |CREATE TABLE memory.odd."we.ird""name"("a.b" INTEGER, "c""d" VARCHAR);
           |CREATE TABLE memory.odd.plain(a INTEGER);
           |CREATE SCHEMA memory.closed;
           |CREATE TABLE memory.closed.open_a(a INTEGER);
           |CREATE TABLE memory.closed.secret(id INTEGER, ssn VARCHAR);
           |CREATE TABLE memory.closed.open_b(b mood);
           |CREATE SCHEMA memory.wide;
           |""".stripMargin + (0 until 200)
          .map(i =>
            s"CREATE TABLE memory.wide.t$i(a INTEGER, b VARCHAR, c DOUBLE, d DATE, " +
              "e DECIMAL(18,3), f BIGINT, g TIMESTAMP, h BOOLEAN, i INTEGER[], " +
              "j STRUCT(x INTEGER, y VARCHAR));"
          )
          .mkString("\n"),
        nodeId = h.supervisor.get(Pool).get.nodes.head.nodeId,
        keys = keys
      )

  override def afterAll(): Unit =
    if live != null then live.stop()
    if h != null then h.shutdown()
    if server != null then server.stop(0)

  private def ready(): Unit = assume(live != null, "no qod-node binary")

  private final case class Caller(user: String, password: String, superuser: Boolean):
    def options: HeaderCallOption =
      val hdrs = new FlightCallHeaders()
      hdrs.insert("tenant", SecurityFixtures.TenantName)
      hdrs.insert("pool", SecurityFixtures.PoolName)
      if superuser then hdrs.insert("superuser", "true")
      val secret = s"$user:$password"
      hdrs.insert(
        "authorization",
        s"Basic ${Base64.getEncoder.encodeToString(secret.getBytes(StandardCharsets.UTF_8))}"
      )
      new HeaderCallOption(hdrs)

  private val root =
    Caller(SecurityFixtures.RootUsername, SecurityFixtures.RootPassword, superuser = true)
  private val alice =
    Caller(SecurityFixtures.AliceUsername, SecurityFixtures.AlicePassword, superuser = false)

  /** Each table of `schema` with the schema `GetTables` gives it, None for empty bytes. */
  private def listed(caller: Caller, schema: String): List[(String, Option[Schema])] =
    val flight = h.newClient()
    try
      val sql    = new FlightSqlClient(flight)
      val info   = sql.getTables("memory", schema, null, null, true, caller.options)
      val stream = flight.getStream(info.getEndpoints.get(0).getTicket, caller.options)
      try
        val out = List.newBuilder[(String, Option[Schema])]
        while stream.next() do
          val root  = stream.getRoot
          val names = root.getVector("table_name").asInstanceOf[VarCharVector]
          val bytes = root.getVector("table_schema").asInstanceOf[VarBinaryVector]
          (0 until root.getRowCount).foreach { i =>
            val raw = bytes.get(i)
            out += (new String(names.get(i), StandardCharsets.UTF_8) -> Option.when(
              raw.nonEmpty
            )(
              MessageSerializer.deserializeSchema(
                new ReadChannel(Channels.newChannel(new ByteArrayInputStream(raw)))
              )
            ))
          }
        out.result()
      finally stream.close()
    finally flight.close()

  /** The schema the caller is shown for the table's own `SELECT * ... LIMIT 0`, or None. */
  private def own(caller: Caller, schema: String, table: String): Option[Schema] =
    val flight = h.newClient()
    try
      val sql   = new FlightSqlClient(flight)
      val quote = (s: String) => "\"" + s.replace("\"", "\"\"") + "\""
      scala.util.Try {
        val info = sql.execute(
          s"SELECT * FROM ${quote("memory")}.${quote(schema)}.${quote(table)} LIMIT 0",
          caller.options
        )
        val stream = flight.getStream(info.getEndpoints.get(0).getTicket, caller.options)
        try stream.getSchema
        finally stream.close()
      }.toOption
    finally flight.close()

  private def batches(): Int =
    received.asScala.count(_.contains("_qod_row_"))

  private def probes(): Int =
    received.asScala.count(s => s.startsWith("SELECT * FROM \"memory\"") && s.endsWith("LIMIT 0"))

  private def sameAsOwn(caller: Caller, schema: String): List[(String, Option[Schema])] =
    val rows = listed(caller, schema)
    rows.foreach { (table, shown) =>
      withClue(s"$schema.$table: ")(shown shouldBe own(caller, schema, table))
    }
    rows

  "GetTables with include_schema" should "give a superuser each table's own schema" in {
    ready()
    received.clear()
    val rows = sameAsOwn(root, "main")
    rows.map(_._1) shouldBe List("all_types", "docs", "people", "v_all")
    rows.forall(_._2.nonEmpty) shouldBe true
    sameAsOwn(root, "odd").forall(_._2.nonEmpty) shouldBe true
  }

  it should "read them in one statement for a principal with policies" in {
    ready()
    received.clear()
    listed(alice, "main").map(_._1) should have size 4
    batches() shouldBe 1
    probes() shouldBe 0
  }

  it should "give that principal each table's own schema, a masked column keeping its type" in {
    ready()
    val rows = sameAsOwn(alice, "main").toMap
    rows.values.forall(_.nonEmpty) shouldBe true
    rows("people") shouldBe listed(root, "main").toMap.apply("people")
    val enums = rows("all_types").get.getFields.asScala
      .filter(_.getMetadata.asScala.get("ARROW:FLIGHT:SQL:TYPE_NAME").contains("ENUM"))
    enums.map(_.getName) shouldBe List("en")
  }

  it should "give a table with a denied column no schema, and the others theirs" in {
    ready()
    val start = java.time.Instant.now()
    val rows  = listed(alice, "closed")
    val probe = """SELECT * FROM "memory"."closed"."secret" LIMIT 0"""
    // The refusal is recorded once, as the table's own probe; nothing else of the listing is.
    h.router.history
      .snapshot(10000)
      .filter(r => r.ts.isAfter(start) && r.sql.contains("LIMIT 0"))
      .map(r => (r.sql, r.status)) shouldBe List((probe, "denied"))
    rows.map(_._1) shouldBe List("open_a", "open_b", "secret")
    rows.toMap.apply("secret") shouldBe None
    sameAsOwn(alice, "closed").toMap.apply("secret") shouldBe None
  }

  it should "give that principal what its own probe gives for a name holding a dot" in {
    ready()
    val start = java.time.Instant.now()
    val rows  = sameAsOwn(alice, "odd").toMap
    val why   = h.router.history
      .snapshot(10000)
      .filter(_.ts.isAfter(start))
      .map(r => (r.sql, r.status, r.error))
    withClue(why.mkString("\n"))(rows("plain") should not be None)
  }

  it should "read 200 tables in a few statements" in {
    ready()
    for caller <- List(root, alice) do
      received.clear()
      val rows = listed(caller, "wide")
      rows should have size 200
      rows.forall(_._2.nonEmpty) shouldBe true
      batches() shouldBe 4
      probes() shouldBe 0
  }
