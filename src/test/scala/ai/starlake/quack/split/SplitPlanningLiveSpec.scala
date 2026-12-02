package ai.starlake.quack.split

import ai.starlake.quack.edge.adapter.*
import ai.starlake.quack.edge.authz.{
  NodeKeys,
  NodePrincipal,
  NodeTask,
  PolicyVersions,
  ReadOnlyCatalogs
}
import ai.starlake.quack.ondemand.runtime.{LiveQodNode, QodNodeTestBinary, StubDecideServer}
import cats.effect.unsafe.IORuntime
import io.circe.Json
import io.circe.parser.parse
import org.apache.arrow.memory.RootAllocator
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Path}
import scala.concurrent.duration.DurationInt

/** The split planning call and writer end to end on a real qod-node, through the manager's own
  * handle mint and native client (plan D of the distributed-queries work): a tenant user's
  * statement under a `plan` handle answers its analysis instead of its rows; the system principal's
  * `qod_split_write` writes the fragments and the combine; the fragments, run as the user into a
  * temp `qod_partials`, and the combine over it answer what the statement answers on one node.
  * Cancelled without a qod-node build.
  */
class SplitPlanningLiveSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  private val allocator         = new RootAllocator()
  private var dir: Path         = null
  private var live: LiveQodNode = null
  private val Alice             =
    NodePrincipal("u-1", "alice", Some("acme"), superuser = false, system = false)

  private val secret = NodeKeys.randomSecret()
  private val decide = StubDecideServer.start(secret)
  private val keys   = new NodeKeys(
    secret,
    decide.url,
    readOnlyCatalogs = ReadOnlyCatalogs.none,
    versions = PolicyVersions.zero
  )

  private val Statement =
    "SELECT g, sum(v) AS s, count(*) AS c, max(k) AS m, avg(k) AS a FROM t WHERE k < 2800 GROUP BY g ORDER BY g"

  override def beforeAll(): Unit =
    if QodNodeTestBinary.path.nonEmpty then
      dir = Files.createTempDirectory("qod-split-planning")
      live = LiveQodNode.start(
        dir,
        """CREATE TABLE t AS SELECT range::INTEGER AS k, (range % 50)::INTEGER AS g, range * 0.5 AS v
          |FROM range(3000);
          |CREATE TABLE typed AS SELECT range::INTEGER AS i, range::BIGINT * 1000000000 AS b,
          |  (range * 1.25)::DECIMAL(12,2) AS m, DATE '2020-01-01' + range::INTEGER AS d,
          |  TIMESTAMP '2020-01-01 10:00:00' + INTERVAL (range) HOUR AS ts,
          |  TIMESTAMPTZ '2020-01-01 08:00:00+00' + INTERVAL (range) HOUR AS tz
          |FROM range(1000);
          |INSERT INTO typed VALUES (NULL, NULL, NULL, NULL, NULL, NULL);
          |""".stripMargin,
        keys = keys
      )

  override def afterAll(): Unit =
    try
      try if live != null then live.stop()
      finally decide.stop()
      allocator.close()
    finally
      if dir != null then
        val tree = Files.walk(dir)
        try tree.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.delete(p))
        catch
          case e: Exception =>
            System.err.println(s"[SplitPlanningLiveSpec] afterAll: could not fully delete $dir: $e")
        finally tree.close()

  private def node: LiveQodNode =
    assume(live != null, "no qod-node binary (QOD_NODE_BIN or a local build)")
    live

  /** A node connection of the manager's own native client, kept across statements. */
  private def withConnection[A](f: Connection => A): A =
    given IORuntime = IORuntime.global
    val protocol    = new QuackProtocol(
      new QuackProtocol.JdkHttpTransport(java.net.http.HttpClient.newHttpClient()),
      allocator
    )
    val conn = protocol.open(node.endpoint, node.token).unsafeRunSync()
    try f(conn)
    finally conn.close().unsafeRunSync()

  /** Every row of `sql` on `conn`, each cell as text (NULL as ""), or the node's error. */
  private def rows(conn: Connection, sql: String): Either[String, List[List[String]]] =
    given IORuntime = IORuntime.global
    try
      val reader = conn.execute(sql).unsafeRunSync()
      try
        val root = reader.getVectorSchemaRoot
        val out  = List.newBuilder[List[String]]
        while reader.loadNextBatch() do
          for r <- 0 until root.getRowCount do
            out += (0 until root.getFieldVectors.size).toList.map { c =>
              Option(root.getVector(c).getObject(r)).map(_.toString).getOrElse("")
            }
        Right(out.result())
      finally reader.close(false)
    catch case e: QuackWireError => Left(e.getMessage)

  /** `sql` on `conn` after a fresh handle of `principal` for `task`. */
  private def as(
      conn: Connection,
      principal: NodePrincipal,
      sql: String,
      task: NodeTask = NodeTask.Statement
  ): Either[String, List[List[String]]] =
    rows(conn, keys.prelude(node.node, principal, task)) shouldBe Right(List(List("true")))
    rows(conn, sql)

  private def json(text: String): Json =
    parse(text).fold(e => fail(s"not JSON: $text ($e)"), identity)

  /** Cells agree: the same text, or two numbers within 1e-9 of each other, relatively. */
  private def close(a: String, b: String): Boolean =
    a == b || ((a.toDoubleOption, b.toDoubleOption) match
      case (Some(x), Some(y)) =>
        math.abs(x - y) <= 1e-9 * math.max(1.0, math.max(math.abs(x), math.abs(y)))
      case _ => false)

  "a planning call" should "answer the statement's analysis instead of its rows" in {
    val answer = withConnection(conn => as(conn, Alice, Statement, NodeTask.Plan))
    val plan   =
      json(answer.toOption.flatMap(_.headOption).flatMap(_.headOption).getOrElse(fail(s"$answer")))
    plan.hcursor.get[Int]("v") shouldBe Right(1)
    plan.hcursor.get[String]("refusal") shouldBe Right("")
    plan.hcursor.get[String]("aggregate") shouldBe Right("decomposable")
    plan.hcursor.get[Boolean]("orderBy") shouldBe Right(true)
    plan.hcursor
      .downField("schema")
      .as[List[Json]]
      .map(_.flatMap(_.hcursor.get[String]("name").toOption)) shouldBe
      Right(List("g", "s", "c", "m", "a"))
    val table = plan.hcursor.downField("tables").downArray
    table.get[String]("table") shouldBe Right("t")
    table.get[List[String]]("keys") shouldBe Right(List("g", "k"))
    table.downField("filters").downArray.get[String]("value") shouldBe Right("2800")
  }

  // A verdict is cached by the plan's description, which names no constant: this case runs a statement
  // whose description no earlier case had (another aggregate), so the endpoint is asked.
  it should "be refused when the statement is" in {
    decide.decide =
      (_, d) => if d.noSpaces.contains("\"name\":\"t\"") then Left("no grant on t") else Right(())
    try
      withConnection(conn =>
        as(conn, Alice, "SELECT g, min(v) AS mn FROM t GROUP BY g", NodeTask.Plan)
      ).left.toOption.get should include(
        "QoD: no grant on t"
      )
    finally decide.decide = (_, _) => Right(())
  }

  "the adapter's planning call" should "answer the analysis after the pool's USE, each under its own handle" in {
    given IORuntime = IORuntime.global
    val adapter = new QuackHttpAdapter(new QuackHttpClient(allocator), new NodeLoadTracker, keys)
    adapter
      .planningCall(node.node, Some("USE memory.main"), Statement, Alice, 10.seconds, _ => ())
      .unsafeRunSync() match
      case PlanningAnswer.Answered(text) =>
        val plan = json(text)
        plan.hcursor.get[String]("refusal") shouldBe Right("")
        plan.hcursor.downField("tables").downArray.get[String]("table") shouldBe Right("t")
      case other => fail(s"no analysis: $other")
  }

  "the writer" should "write fragments and a combine that answer what one node answers" in {
    val plan = json(
      withConnection(conn => as(conn, Alice, Statement, NodeTask.Plan)).toOption.get.head.head
    )
    val schema = plan.hcursor.downField("schema").as[Json].toOption.get
    val ranges = Json.arr(
      Json.obj("lo" -> Json.Null, "hi" -> Json.fromString("1000"), "nulls" -> Json.True),
      Json.obj(
        "lo"    -> Json.fromString("1000"),
        "hi"    -> Json.fromString("2000"),
        "nulls" -> Json.False
      ),
      Json.obj("lo" -> Json.fromString("2000"), "hi" -> Json.Null, "nulls" -> Json.False)
    )
    val spec = Json.obj(
      "v"         -> Json.fromInt(WriterSpec.Version),
      "sql"       -> Json.fromString(Statement),
      "snapshot"  -> Json.Null,
      "fragments" -> Json.fromInt(3),
      "combine"   -> Json.fromString("reaggregate"),
      "schema"    -> schema,
      "cuts"      -> Json.arr(
        Json.obj(
          "ref"    -> Json.fromInt(0),
          "column" -> Json.fromString("k"),
          "type"   -> Json.fromString("INTEGER"),
          "ranges" -> ranges
        )
      )
    )
    val literal = spec.noSpaces.replace("'", "''")
    val written = json(
      withConnection(conn =>
        as(conn, NodePrincipal.System, s"FROM system.main.qod_split_write('$literal')")
      ).fold(e => fail(e), _.head.head)
    )
    val fragments = written.hcursor.get[List[String]]("fragments").toOption.get
    val combine   = written.hcursor.get[String]("combine").toOption.get
    fragments should have size 3

    withConnection { conn =>
      as(
        conn,
        Alice,
        "CREATE TEMP TABLE qod_partials AS " + fragments.map(f => s"($f)").mkString(" UNION ALL ")
      ).isRight shouldBe true
      val combined = as(conn, Alice, combine).fold(e => fail(e), identity)
      val single   = as(conn, Alice, Statement).fold(e => fail(e), identity)
      combined should have size single.size.toLong
      combined.zip(single).foreach { (a, b) =>
        withClue(s"$a against $b: ") {
          a.zip(b).forall(close.tupled) shouldBe true
        }
      }
    }
  }

  it should "be refused to anyone but the system principal" in {
    withConnection(conn =>
      as(conn, LiveQodNode.Superuser, "FROM system.main.qod_split_write('{}')")
    ).left.toOption.get should include("qod_split_write")
    withConnection(conn =>
      as(conn, Alice, "FROM system.main.qod_split_write('{}')")
    ).left.toOption.get should
      include("qod_split_write")
  }

  // Bounds as DuckLake writes its statistics, at rows 300 and 700 of `typed`.
  private val TypedBounds = List(
    ("i", "INTEGER", "300", "700"),
    ("b", "BIGINT", "300000000000", "700000000000"),
    ("m", "DECIMAL(12,2)", "375.00", "875.00"),
    ("d", "DATE", "2020-10-27", "2021-12-01"),
    ("ts", "TIMESTAMP", "2020-01-13 22:00:00", "2020-01-30 14:00:00"),
    ("tz", "TIMESTAMPTZ", "2020-01-13 20:00:00+00", "2020-01-30 12:00:00+00"),
    ("tz", "TIMESTAMPTZ", "2020-01-13 22:00:00+02", "2020-01-30 12:00:00+00")
  )

  "the writer" should "take the planner's spec, with DuckLake's bounds of every candidate type" in {
    val sql      = "SELECT count(*) AS c FROM typed"
    val analysis = SplitAnalysis
      .parse(
        withConnection(conn => as(conn, Alice, sql, NodeTask.Plan)).fold(e => fail(e), _.head.head)
      )
      .fold(e => fail(e), identity)
    analysis.refused shouldBe false
    analysis.tables.map(_.table) shouldBe List("typed")
    TypedBounds.foreach { (column, typeName, first, second) =>
      withClue(s"$column $first $second: ") {
        val spec = WriterSpec(
          sql,
          None,
          3,
          "reaggregate",
          analysis.schema,
          List(
            WriterCut(
              0,
              column,
              typeName,
              analysis.tables.head.columns,
              Cutting.ranges(Vector(Bound(BigDecimal(1), first), Bound(BigDecimal(2), second)))
            )
          )
        )
        val written = json(
          withConnection(conn => as(conn, NodePrincipal.System, spec.call))
            .fold(e => fail(e), _.head.head)
        )
        val fragments = written.hcursor
          .get[List[String]]("fragments")
          .fold(e => fail(s"no fragments in $written: ${e.getMessage}"), identity)
        val counts = withConnection(conn =>
          fragments.map(f => as(conn, Alice, f).fold(e => fail(e), _.head.head))
        )
        counts shouldBe List("301", "400", "300")
      }
    }
  }

  "a live node" should "hold the internal catalog, closed to every principal but the system one" in {
    val Internal = "QoD: catalog __qod_split is internal"
    withConnection(conn =>
      as(conn, NodePrincipal.System, "CREATE TABLE __qod_split.main.live_probe (v INTEGER)")
    ).isRight shouldBe true
    withConnection(conn =>
      as(conn, Alice, "SELECT * FROM __qod_split.main.live_probe")
    ).left.toOption.get should
      include(Internal)
    withConnection(conn =>
      as(conn, LiveQodNode.Superuser, "SELECT * FROM __qod_split.main.live_probe")
    ).left.toOption.get should include(Internal)
    withConnection(conn =>
      as(conn, NodePrincipal.System, "DROP TABLE __qod_split.main.live_probe")
    ).isRight shouldBe
      true
  }
