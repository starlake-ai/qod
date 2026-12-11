package ai.starlake.quack.split.engine

import ai.starlake.quack.edge.adapter.*
import ai.starlake.quack.edge.authz.{
  ExchangeCompression,
  NodeKeys,
  NodePrincipal,
  PolicyVersions,
  ReadOnlyCatalogs,
  StageClock
}
import ai.starlake.quack.edge.quack.QuackEngineNodes
import ai.starlake.quack.model.SqlLiterals
import ai.starlake.quack.ondemand.runtime.{LiveQodNode, QodNodeTestBinary, StubDecideServer}
import ai.starlake.quack.split.{SplitDecider, SplitRun}
import cats.effect.unsafe.implicits.global
import io.circe.Json
import io.circe.parser.parse
import org.apache.arrow.memory.RootAllocator
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Path}
import scala.concurrent.duration.*

/** In-stage learning on two real qod-nodes that exchange (design: in-stage learning, D1 to D9): a
  * run whose every directive measures its task, each node's close answering the reports of the
  * tasks it ran, read as the runner reads them ([[TaskReports.parse]]) and turned into figures
  * ([[InStage.measure]]). The join inside the producer stage teaches what it produced over all its
  * tasks, which equals the join's count on one node. Cancelled without a qod-node build that serves
  * the exchange.
  */
class InStageLiveSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  private val allocator = new RootAllocator()
  private var dir: Path = null
  private var nodes     = Vector.empty[LiveQodNode]
  private var exchange  = Vector.empty[Int]
  private val Alice     =
    NodePrincipal("u-1", "alice", Some("acme"), superuser = false, system = false)

  private val secret = NodeKeys.randomSecret()
  private val decide = StubDecideServer.start(secret)
  private val keys   = new NodeKeys(
    secret,
    decide.url,
    readOnlyCatalogs = ReadOnlyCatalogs.none,
    versions = PolicyVersions.zero
  )

  /** A fact table and a dimension whose join keys take the same range of values: DuckDB's
    * statistics pass derives no key range from the join's statistics, whichever plan a task runs.
    */
  private val Init =
    """CREATE TABLE t AS SELECT range::BIGINT AS k, (range % 50)::BIGINT AS g, range * 0.5 AS v
      |FROM range(30000);
      |CREATE TABLE d AS SELECT range::BIGINT AS g, (range * 7 % 50)::BIGINT AS x FROM range(50);
      |""".stripMargin

  private val Join      = "FROM t JOIN d ON t.g = d.g WHERE d.x < 25"
  private val Statement =
    s"SELECT d.x, sum(t.v) AS s, count(*) AS c $Join GROUP BY d.x ORDER BY d.x"

  override def beforeAll(): Unit =
    if QodNodeTestBinary.path.nonEmpty && LiveQodNode.servesExchange then
      dir = Files.createTempDirectory("qod-in-stage")
      exchange = Vector.fill(2)(LiveQodNode.freePort())
      nodes = exchange.zipWithIndex.map((port, i) =>
        LiveQodNode.start(
          dir,
          Init,
          nodeId = s"quack--test--test-db--test--$i",
          keys = keys,
          exchangePort = Some(port)
        )
      )

  override def afterAll(): Unit =
    try
      try nodes.foreach(_.stop())
      finally decide.stop()
      allocator.close()
    finally
      if dir != null then
        val tree = Files.walk(dir)
        try tree.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.delete(p))
        catch case e: Exception => System.err.println(s"[InStageLiveSpec] $dir: $e")
        finally tree.close()

  private def live: Vector[LiveQodNode] =
    assume(nodes.nonEmpty, "no qod-node build that serves the exchange")
    nodes

  private lazy val client  = new QuackHttpClient(allocator)
  private lazy val adapter = new QuackHttpAdapter(client, new NodeLoadTracker, keys)
  private lazy val engine  = new QuackEngineNodes(
    new NodeLoadTracker,
    (n, p) => adapter.authorizer(n, p),
    adapter.systemRows,
    QuackTransport.deferred(
      new QuackProtocol.JdkHttpTransport(
        java.net.http.HttpClient
          .newBuilder()
          .version(java.net.http.HttpClient.Version.HTTP_1_1)
          .build()
      )
    ),
    _ => true,
    30,
    allocator,
    SplitDecider.FailureLog.default
  )

  /** The facts as the planner reads a DuckLake table's: each get a DuckLake one, its estimate as if
    * at a hundred times the rows, so the stand-in catalog's sizes and the facts agree.
    */
  private def asDuckLake(text: String): Either[String, FactsAnswer] =
    val doc    = parse(text).fold(e => throw e, identity)
    val scaled = doc.hcursor
      .downField("operators")
      .withFocus(_.mapArray(_.map { op =>
        val c = op.hcursor
        val e = c.get[Long]("estimate").fold(e => throw e, identity)
        val o = op.deepMerge(Json.obj("estimate" -> Json.fromLong(e * 100L)))
        if c.get[String]("type").toOption.contains("get") then
          o.deepMerge(Json.obj("kind" -> Json.fromString("ducklake")))
        else o
      }))
      .top
      .get
    PlanFacts.read(scaled)

  private val Catalog = new FakeCatalog(
    List(
      FakeCatalog.Table(
        "t",
        3000000L,
        8,
        256L * 1024 * 1024,
        List("k" -> "int64", "g" -> "int64", "v" -> "decimal(18,1)"),
        Some("k"),
        30000L
      ),
      FakeCatalog.Table(
        "d",
        5000L,
        1,
        64L * 1024,
        List("g" -> "int64", "x" -> "int64"),
        None,
        50L
      )
    )
  )

  "a measured run on two nodes" should "teach its producer join the rows one node counts" in {
    val coordinator = live.head
    val text        = adapter
      .factsCall(coordinator.node, Some("USE memory.main"), Statement, Alice, 30.seconds, _ => ())
      .unsafeRunSync() match
      case PlanningAnswer.Answered(t) => t
      case other                      => fail(s"no facts: $other")
    val facts = PlanFacts.read(text) match
      case Right(FactsAnswer.Described(f)) => f
      case other                           => fail(s"facts: $other")
    val graph = EnginePlanner
      .plan(asDuckLake(text), Catalog, "memory", 1L, 2, EngineSettings.Default, CostModel(2.5))
      .outcome
      .fold(r => fail(s"no plan: $r"), _.graph)
    // The statement's one join runs inside a producer stage.
    val join = facts.operators.indices
      .find(i =>
        facts.op(i).body match
          case OpBody.Join(t, _, _, _) => t.equalsIgnoreCase("inner")
          case _                       => false
      )
      .getOrElse(fail("no inner join in the facts"))
    val producer = graph.stages
      .find(s => s.id != graph.finalStage && s.ops.exists(_.op == join))
      .getOrElse(fail(s"the join is in no producer stage: $graph"))
    val run   = SplitRun.newRunId()
    val spec  = PlanWrite.spec(Statement, None, facts, graph, run).get
    val tasks = engine
      .system(coordinator.node, Some("USE memory.main"), spec.call, 30.seconds)
      .unsafeRunSync() match
      case SystemRows.Answered(rows) => PlanWrite.tasks(rows, graph).fold(e => fail(e), identity)
      case other                     => fail(s"writer: $other")
    val schedule = Schedule(graph, 2)
    val runNodes =
      live.zip(exchange).map((n, p) => RunNode(n.nodeId, RunNode.address("127.0.0.1", p)))
    val clock      = facts.clock.get
    val directives = new Directives(
      schedule,
      runNodes,
      run,
      StageClock(clock.start, clock.timeZone, clock.calendar),
      System.currentTimeMillis() + 300000L,
      ExchangeSigner.of(keys),
      ExchangeCompression.Lz4,
      measure = true
    )
    directives.receiving.foreach { n =>
      val sql = "SELECT * FROM system.main.qod_exchange_open(" +
        SqlLiterals.duckdbLiteral(directives.open(n).get) + ")"
      engine.system(live(n).node, None, sql, 30.seconds).unsafeRunSync() shouldBe a[
        SystemRows.Answered
      ]
    }
    // Every producer task, the two nodes asked in turn, then the final stage on the coordinator.
    var state = RunState.start(schedule)
    var turn  = 0
    while state.remaining > 0 do
      val (s, t, n) = (0 until 2).iterator
        .map(i => (turn + i) % 2)
        .flatMap(n => state.next(n).map((s, t) => (s, t, n)))
        .nextOption()
        .getOrElse(fail("nothing ready"))
      turn += 1
      val directive = directives.task(s, t, n, state.start(s, t, n))
      engine.task(live(n).node, Alice.forStage(directive), tasks(s)(t)).unsafeRunSync() match
        case TaskAnswer.Sent(rows) =>
          state = state.start(s, t, n).finish(s, t, n, rows).fold(e => fail(e), identity)
        case other => fail(s"stage $s task $t on node $n: $other")
    val last   = graph.finalStage
    val answer = coordinator.query(
      client,
      tasks(last)(0),
      Alice.forStage(directives.task(last, 0, 0, state))
    )
    answer shouldBe coordinator.query(client, Statement, Alice)
    answer.map(_.size) shouldBe Right(25)
    // Each node's close answers the reports of the tasks it ran, read as the runner reads them.
    val entries = live.toList.flatMap { n =>
      engine
        .system(
          n.node,
          None,
          s"SELECT * FROM system.main.qod_exchange_close(${SqlLiterals.duckdbLiteral(run)})",
          30.seconds
        )
        .unsafeRunSync() match
        case SystemRows.Answered(rows) =>
          rows.headOption.flatMap(_.lift(2)) match
            case Some(EngineCell.Text(t)) => TaskReports.parse(t).fold(e => fail(e), identity)
            case _                        => Nil
        case other => fail(s"close: $other")
    }
    val ran = graph.stages.flatMap(s => (0 until s.tasks).map(s.id -> _))
    entries.collect { case e: TaskEntry.Unreported => e } shouldBe Nil
    entries.collect { case TaskEntry.Reported(r) => r.stage -> r.task }.sorted shouldBe ran.sorted
    // The join's figure is the sum of what each producer task's join produced, each task reading
    // its range of the fact table: the join's rows on one node.
    producer.tasks should be > 1
    val count = coordinator.query(client, s"SELECT count(*) $Join", Alice) match
      case Right(List(c)) => c.toDouble
      case other          => fail(s"count: $other")
    InStage.measure(facts, graph, entries).rows.get(join) shouldBe Some(count)
    // The nodes hold nothing of the run once it is closed.
    live.foreach { n =>
      adapter.authzStats(n.node).unsafeRunSync().map(_.exchangeRuns) shouldBe Some(0L)
    }
  }
