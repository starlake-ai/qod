package ai.starlake.quack.security

import ai.starlake.quack.edge.{BoundStatement, FlightSqlRouter}
import ai.starlake.quack.edge.BoundStatement.Value
import ai.starlake.quack.edge.adapter.*
import ai.starlake.quack.edge.authz.*
import ai.starlake.quack.edge.authz.location.{LocationRules, LocationRulesSource}
import ai.starlake.quack.edge.config.OpaConfig
import ai.starlake.quack.edge.meta.MetadataFilterRewriter
import ai.starlake.quack.edge.opa.{OpaAuthorizer, OpaClient, OpaDecisionCache}
import ai.starlake.quack.model.{PoolKey, Tenant}
import ai.starlake.quack.observability.metrics.{AuthzInstruments, OpaInstruments}
import ai.starlake.quack.ondemand.runtime.{LiveQodNode, QodNodeTestBinary}
import ai.starlake.quack.ondemand.state.RoleRowPolicy
import ai.starlake.quack.ondemand.telemetry.EventJournal
import ai.starlake.quack.ondemand.telemetry.testkit.RecordingTelemetryStore
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import cats.syntax.all.*
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.classic.{Level, Logger}
import ch.qos.logback.core.read.ListAppender
import com.sun.net.httpserver.HttpServer
import org.apache.arrow.flight.auth2.{ClientBearerHeaderHandler, ClientIncomingAuthHeaderMiddleware}
import org.apache.arrow.flight.sql.FlightSqlClient
import org.apache.arrow.flight.{
  CallOption,
  FlightCallHeaders,
  FlightClient,
  HeaderCallOption,
  Location
}
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.complex.ListVector
import org.apache.arrow.vector.types.pojo.{ArrowType, FieldType}
import org.apache.arrow.vector.{FieldVector, VarCharVector, VectorSchemaRoot}
import org.http4s.{Header, Headers, Method, Request, Uri}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.slf4j.LoggerFactory
import org.typelevel.ci.CIString

import java.net.InetSocketAddress
import java.nio.file.{Files, Path}
import java.sql.DriverManager
import java.util.{Base64, Properties}
import scala.jdk.CollectionConverters.*

/** Bound parameters over the real path: a Flight SQL client, the edge, the router, a session
  * handle, a qod-node and the decision route. alice may read every table and sees only her own rows
  * of `docs`. Cancelled without a qod-node build.
  */
class BoundParametersLiveSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  private val Pool = PoolKey(
    SecurityFixtures.TenantId,
    SecurityFixtures.TenantDbName,
    SecurityFixtures.PoolName
  )
  private var dir: Path                    = null
  private var files: Path                  = null
  private var live: LiveQodNode            = null
  private var server: HttpServer           = null
  private var h: FlightEdgeHarness.Harness = null
  private val handle                       = new ThreadLocal[String]
  private val client                       = new QuackHttpClient(TestArrow.sharedAllocator)
  private val telemetry                    = new RecordingTelemetryStore
  private val journal                      = new EventJournal(telemetry)
  private def statements                   =
    telemetry.searchStatements(ai.starlake.quack.ondemand.telemetry.StatementQuery(limit = 100))
  // All the manager writes, whatever the level.
  private val logs    = new ListAppender[ILoggingEvent]
  private def ourLogs = LoggerFactory.getLogger("ai.starlake").asInstanceOf[Logger]
  private def path    = h.supervisor.get(Pool).flatMap(FlightSqlRouter.usePath).getOrElse("")

  override def beforeAll(): Unit =
    if QodNodeTestBinary.path.nonEmpty then
      val minted = new MintedHandles(maxEntries = 1000L)
      server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
      val keys = new NodeKeys(
        NodeKeys.randomSecret(),
        s"http://127.0.0.1:${server.getAddress.getPort}",
        minted = Some(minted),
        paths = _ => path,
        readOnlyCatalogs = ReadOnlyCatalogs.none,
        versions = PolicyVersions.zero
      )
      val fix = SecurityFixtures.freshStore()
      fix.store.insertRowPolicy(
        RoleRowPolicy(
          "rp-docs",
          SecurityFixtures.AdminRoleId,
          "*",
          "main",
          "docs",
          "owner = 'alice'"
        )
      )
      h = FlightEdgeHarness.boot(
        fix.store,
        wiring = FlightEdgeHarness.RouterWiring(
          onAuthorize = handle.set(_),
          nodeQuery = sql =>
            val prelude = handle.get
            client.query(live.endpoint, live.token, sql, None, () => prelude).unsafeRunSync()
          ,
          journal = journal,
          recordAccess = _ => true,
          spawnNodes = true,
          metadataFilterRewriter =
            new MetadataFilterRewriter(enabled = true, opaTenant = _ => false),
          protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled,
          keys = keys
        )
      )
      dir = Files.createTempDirectory("qod-bound").toRealPath()
      files = Files.createDirectory(dir.resolve("files"))
      Files.writeString(files.resolve("ok.csv"), "a\nallowed\n")
      val rules   = LocationRules(Nil, List(s"$files/"), Nil, Some(s"$dir/"))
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
      live = LiveQodNode.start(
        dir,
        """CREATE TABLE memory.main.docs(id INTEGER, owner VARCHAR, day DATE);
          |INSERT INTO memory.main.docs VALUES
          |  (1,'alice','2026-01-01'), (2,'bob','2026-01-02'), (3,'alice','2026-01-03');
          |""".stripMargin,
        nodeId = h.supervisor.get(Pool).get.nodes.head.nodeId,
        keys = keys
      )
      logs.start()
      ourLogs.addAppender(logs)
      ourLogs.setLevel(Level.TRACE)
      ourLogs.setAdditive(false)

  override def afterAll(): Unit =
    if live != null then
      ourLogs.detachAppender(logs)
      ourLogs.setLevel(null)
      ourLogs.setAdditive(true)
      live.stop()
    if h != null then h.shutdown()
    if server != null then server.stop(0)

  private def ready(): Unit = assume(live != null, "no qod-node binary")

  /** The rows of `sql` with `values` set as text, as alice over JDBC, or the error. */
  private def jdbc(sql: String, values: String*): Either[String, List[String]] =
    ready()
    Class.forName("org.apache.arrow.driver.jdbc.ArrowFlightJdbcDriver")
    val props = new Properties()
    props.setProperty("user", SecurityFixtures.AliceUsername)
    props.setProperty("password", SecurityFixtures.AlicePassword)
    val c = DriverManager.getConnection(
      s"jdbc:arrow-flight-sql://${h.host}:${h.port}/?useEncryption=false" +
        s"&tenant=${Pool.tenant}&pool=${Pool.pool}",
      props
    )
    try
      val s = c.prepareStatement(sql)
      try
        values.zipWithIndex.foreach((v, i) => s.setString(i + 1, v))
        val rs  = s.executeQuery()
        val out = List.newBuilder[String]
        while rs.next() do out += String.valueOf(rs.getObject(1))
        Right(out.result())
      finally s.close()
    catch
      case e: Exception =>
        Left(
          Iterator
            .iterate[Throwable](e)(_.getCause)
            .takeWhile(_ != null)
            .map(_.getMessage)
            .mkString(" <- ")
        )
    finally c.close()

  "A bound statement" should "be held to the row policy" in {
    jdbc("SELECT id FROM docs WHERE owner = ? ORDER BY id", "alice") shouldBe Right(List("1", "3"))
    jdbc("SELECT id FROM docs WHERE owner = ?", "bob") shouldBe Right(Nil)
    jdbc("SELECT id FROM docs WHERE day >= ? AND id IN (?)", "2026-01-02", "3") shouldBe
      Right(List("3"))
  }

  it should "run when DuckDB cannot read it with a NULL in place of the value" in {
    jdbc("SELECT contains('abc', ?)", "b") shouldBe Right(List("true"))
    jdbc("SELECT id FROM docs WHERE contains(owner, ?) ORDER BY id", "li") shouldBe
      Right(List("1", "3"))
  }

  it should "be refused at Prepare when no value could make it run" in {
    def atPrepare(sql: String): String =
      val why = jdbc(sql, "alice").left.getOrElse(fail("ran"))
      why should include("while preparing SQL")
      why
    atPrepare("SELECT id FORM docs WHERE owner = ?") should include("syntax error")
    atPrepare("SELECT id FROM docs WHERE owner = ? GROUP") should include("syntax error")
    atPrepare("SELECT id FROM nosuch WHERE owner = ?") should include("nosuch")
    atPrepare("SELECT nosuch FROM docs WHERE owner = ?") should include("nosuch")
    atPrepare("SELECT secret FROM docs WHERE owner = ? AND read_text('/etc/hosts') = 'x'")
  }

  it should "take a value in a joined subquery, a time zone and ifnull" in {
    jdbc(
      "SELECT d.id FROM docs d JOIN (SELECT id FROM docs WHERE owner = ?) b ON d.id = b.id " +
        "ORDER BY 1",
      "alice"
    ) shouldBe Right(List("1", "3"))
    jdbc("SELECT (TIMESTAMP '2026-01-01' AT TIME ZONE ?) IS NULL", "UTC") shouldBe
      Right(List("false"))
    jdbc("SELECT ifnull(NULL, ?)", "x") shouldBe Right(List("x"))
    jdbc("SELECT id FROM docs QUALIFY (row_number() OVER (ORDER BY id) = CAST(? AS INTEGER))", "2")
      .shouldBe(Right(List("3")))
  }

  /** The first column of `sql` with a list bound to each `?`, as alice over Flight SQL. */
  private def lists(sql: String, values: List[String]*): List[String] =
    ready()
    val allocator = new RootAllocator()
    val auth      = new ClientIncomingAuthHeaderMiddleware.Factory(new ClientBearerHeaderHandler())
    val client    = FlightClient
      .builder(allocator, Location.forGrpcInsecure(h.host, h.port))
      .intercept(auth)
      .build()
    try
      val headers = new FlightCallHeaders()
      headers.insert("tenant", Pool.tenant)
      headers.insert("pool", Pool.pool)
      val basic = s"${SecurityFixtures.AliceUsername}:${SecurityFixtures.AlicePassword}"
      headers.insert(
        "authorization",
        "Basic " + Base64.getEncoder.encodeToString(basic.getBytes("UTF-8"))
      )
      client.handshake(new HeaderCallOption(headers))
      val options = Array[CallOption](auth.getCredentialCallOption)
      val flight  = new FlightSqlClient(client)
      val ps      = flight.prepare(sql, options*)
      val columns = values.map { items =>
        val list = ListVector.empty("p", allocator)
        list.addOrGetVector[VarCharVector](FieldType.nullable(ArrowType.Utf8.INSTANCE))
        list.allocateNew()
        val data = list.getDataVector.asInstanceOf[VarCharVector]
        list.startNewValue(0)
        items.zipWithIndex.foreach((v, i) => data.setSafe(i, v.getBytes("UTF-8")))
        list.endValue(0, items.size)
        list.setValueCount(1)
        list: FieldVector
      }
      val root = new VectorSchemaRoot(columns.asJava)
      root.setRowCount(1)
      try
        ps.setParameters(root)
        val stream = flight.getStream(ps.execute(options*).getEndpoints.get(0).getTicket, options*)
        try
          val out = List.newBuilder[String]
          while stream.next() do
            val c = stream.getRoot.getVector(0)
            (0 until stream.getRoot.getRowCount).foreach(i => out += String.valueOf(c.getObject(i)))
          out.result()
        finally stream.close()
      finally
        root.close()
        ps.close(options*)
    finally
      client.close()
      allocator.close()

  "A bound list" should "work outside IN, held to the row policy" in {
    val picked = "SELECT id FROM docs WHERE len(?) = 0 OR list_contains(?, owner) ORDER BY id"
    lists(picked, Nil, Nil) shouldBe List("1", "3")
    lists(picked, List("alice", "bob"), List("alice", "bob")) shouldBe List("1", "3")
    lists(picked, List("bob"), List("bob")) shouldBe Nil
    lists("SELECT unnest(?) ORDER BY 1", List("b", "a")) shouldBe List("a", "b")
    lists("SELECT count(*) FROM docs WHERE owner IN (SELECT unnest(?))", List("bob")) shouldBe
      List("0")
    lists("SELECT unnest([upper(x) FOR x IN ?])", List("a")) shouldBe List("A")
    val byCase = "SELECT id FROM docs WHERE list_contains(" +
      "CASE 'owner' WHEN 'owner' THEN ? ELSE ? END, owner) ORDER BY id"
    lists(byCase, List("alice"), Nil) shouldBe List("1", "3")
    for any <- List("ANY (?)", "ANY ?") do
      lists(s"SELECT id FROM docs WHERE owner = $any ORDER BY id", List("alice", "bob")) shouldBe
        List("1", "3")
    for in <- List("IN ?", "IN (?)") do
      withClue(in) {
        lists(s"SELECT id FROM docs WHERE owner $in", Nil) shouldBe Nil
        lists(s"SELECT id FROM docs WHERE owner NOT $in ORDER BY id", Nil) shouldBe List("1", "3")
      }
    lists(
      "SELECT schema_name FROM information_schema.schemata WHERE schema_name IN ?",
      Nil
    ) shouldBe
      Nil
  }

  /** Each log line, with the messages of what it was logged for. */
  private def logged: List[String] =
    logs.list.asScala.toList.map(e =>
      Iterator
        .iterate(e.getThrowableProxy)(_.getCause)
        .takeWhile(_ != null)
        .map(_.getMessage)
        .mkString(e.getFormattedMessage, " <- ", "")
    )

  private def kept: List[String] =
    journal.drainNow()
    (statements.map(_.toString) ++ telemetry.events.map(_.toString)).toList ++
      h.router.history.snapshot(100).map(_.toString)

  it should "record which file was read, and that values were bound" in {
    val sql = s"SELECT * FROM read_csv('$files/ok.csv') WHERE a = ?"
    jdbc(sql, "allowed") shouldBe Right(List("allowed"))
    journal.drainNow()
    val row = h.router.history.snapshot(1).head
    row.sql shouldBe sql
    val access = statements.flatMap(_.event.accessDecision).mkString
    access should include(s"$files/ok.csv")
    access should include("\"boundValues\":true")
  }

  it should "keep a bound value out of history and the audit when the query fails on it" in {
    jdbc("SELECT id FROM docs WHERE id = CAST(? AS INTEGER)", "s3cret-value").left
      .getOrElse(fail("ran")) should include("s3cret-value")
    h.router.history.snapshot(1).head.error.getOrElse("") should include("details hidden")
    kept.filter(_.contains("s3cret-value")) shouldBe empty
    logged.filter(_.contains("s3cret-value")) shouldBe empty
    logged.filter(_.contains("native query failed: Conversion Error")) should not be empty
  }

  it should "say in history why Prepare refused, when no value is bound yet" in {
    def refusedAs(sql: String): String =
      jdbc(sql, "s3cret-value").isLeft shouldBe true
      val row = h.router.history.snapshot(1).head
      row.status shouldBe "denied"
      row.error.getOrElse("")
    refusedAs("SELECT count(*) FROM duckdb_secrets() WHERE name = ?") should
      include("duckdb_secrets")
    refusedAs("SELECT * FROM read_csv('/elsewhere/x.csv') WHERE a = ?") should
      include("/elsewhere/x.csv is outside the tenant's authorized locations")
    kept.filter(_.contains("s3cret-value")) shouldBe empty
  }

  it should "refuse a value that would choose the file, and say why" in {
    jdbc("SELECT * FROM read_csv(?)", s"$files/ok.csv").left.getOrElse(fail("read")) should include(
      "a value cannot choose what a statement reads"
    )
  }

  "A written value" should "come back unchanged from the node" in {
    ready()
    val texts = List(
      "",
      "'",
      "''",
      "' OR 1=1 --",
      "\\",
      "\\'",
      "a\\",
      "/* x */",
      "--",
      "?",
      "$$",
      "$q$x$q$",
      ";DROP TABLE docs;",
      "\n\r\t",
      "\u00a0",
      "\u200b\ufeff",
      "\u0001\u001b",
      "\ud83d\ude00",
      "\u00e9",
      "x" * 100000
    )
    for text <- texts do
      val sql = BoundStatement
        .bind("SELECT ? AS v, 'it''s ?' AS q /* don't ? */ -- ?\n", List(Value.Text(text)))
        .fold(why => fail(why), identity)
      withClue(text.take(20)) {
        LiveQodNode
          .rows(
            client.query(live.endpoint, live.token, sql, None, live.authorize()).unsafeRunSync()
          )
          .map(_.map(String.valueOf)) shouldBe List(List(text, "it's ?"))
      }
  }
