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
import ai.starlake.quack.model.{PoolKey, SqlLiterals}
import ai.starlake.quack.ondemand.runtime.{LiveQodNode, QodNodeTestBinary, StubDecideServer}
import ai.starlake.quack.split.{ShapeFingerprint, SplitDecider, SplitRun}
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
  * tasks, which equals the join's count on one node; taught to the shape ([[LearnedSizes]]), it is
  * what the shape's next plan prices the join at. A run whose directives do not measure (a policy
  * holder's) answers no report. Cancelled without a qod-node build that serves the exchange.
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

  /** The statement's pool and shape, under which a run teaches and the next plan reads. */
  private val Pool  = PoolKey("acme", "test-db", "test")
  private val Shape = ShapeFingerprint.of(Statement).get

  /** The planner's two steps as the decider runs them (`SplitDecider`'s `measure`): the first over
    * the facts as a DuckLake catalog's ([[asDuckLake]]), handed what `store` learned of the shape
    * (`Prepared.corrections`), then the second at the same snapshot on the same two nodes. The
    * stand-in catalog's tables are no DuckLake ones a key range read could reach, so the second
    * step runs with no key range, as the decider's does when its read finds none.
    */
  private def planned(text: String, store: LearnedSizes.Store): (Prepared, EnginePlanning) =
    EnginePlanner.prepare(
      asDuckLake(text),
      Catalog,
      "memory",
      1L,
      2,
      EngineSettings.Default,
      CostModel(2.5)
    ) match
      case EngineStep.Measured(step, read) =>
        read shouldBe None
        val p = step.copy(corrections = store.of(Pool, Shape, step.facts))
        (p, EnginePlanner.finish(p, Map.empty))
      case EngineStep.Done(planning) => fail(s"not measured: $planning")

  /** One run of the statement on the two nodes: the facts call's text, the facts as the node
    * described them, the planner's facts (`Prepared.facts`, what the runner measures and teaches
    * against), the plan, the runs each node held before its close, each node's close, and each
    * node's second close of the same run.
    */
  private final case class Ran(
      text: String,
      facts: PlanFacts,
      lake: PlanFacts,
      plan: EnginePlan,
      heldBeforeClose: List[Option[Long]],
      closes: List[List[EngineCell]],
      closedAgain: List[List[EngineCell]]
  ):

    /** The statement's one inner join. */
    def join: Int = facts.operators.indices
      .find(i =>
        facts.op(i).body match
          case OpBody.Join(t, _, _, _) => t.equalsIgnoreCase("inner")
          case _                       => false
      )
      .getOrElse(fail("no inner join in the facts"))

    /** Each node's reports, read as the runner reads them. */
    def entries: List[TaskEntry] = closes.flatMap { row =>
      row.lift(2) match
        case Some(EngineCell.Text(t)) => TaskReports.parse(t).fold(e => fail(e), identity)
        case _                        => Nil
    }

  /** The statement planned with nothing learned and run on the two nodes, every directive measuring
    * its task when `measure` holds (as the runner builds them for a run whose shape is shown) and
    * none otherwise (a policy holder's), its answer checked against one node's, then each node's
    * run closed, twice.
    */
  private def run(measure: Boolean): Ran =
    val coordinator = live.head
    val text        = adapter
      .factsCall(coordinator.node, Some("USE memory.main"), Statement, Alice, 30.seconds, _ => ())
      .unsafeRunSync() match
      case PlanningAnswer.Answered(t) => t
      case other                      => fail(s"no facts: $other")
    val facts = PlanFacts.read(text) match
      case Right(FactsAnswer.Described(f)) => f
      case other                           => fail(s"facts: $other")
    val (prepared, planning) = planned(text, new LearnedSizes)
    val plan                 = planning.outcome.fold(r => fail(s"no plan: $r"), identity)
    val graph                = plan.graph
    val run                  = SplitRun.newRunId()
    val spec                 = PlanWrite.spec(Statement, None, facts, graph, run).get
    val tasks                = engine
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
      measure = measure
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
    val held = live.toList.map(n => adapter.authzStats(n.node).unsafeRunSync().map(_.exchangeRuns))
    def closeAll() = live.toList.map { n =>
      engine
        .system(
          n.node,
          None,
          s"SELECT * FROM system.main.qod_exchange_close(${SqlLiterals.duckdbLiteral(run)})",
          30.seconds
        )
        .unsafeRunSync() match
        case SystemRows.Answered(List(row)) => row
        case other                          => fail(s"close: $other")
    }
    val closes = closeAll()
    Ran(text, facts, prepared.facts, plan, held, closes, closeAll())

  /** The join's rows on one node. */
  private def joinCount: Double =
    live.head.query(client, s"SELECT count(*) $Join", Alice) match
      case Right(List(c)) => c.toDouble
      case other          => fail(s"count: $other")

  private lazy val measured: Ran = run(measure = true)

  "a measured run on two nodes" should "teach its producer join the rows one node counts" in {
    val ran     = measured
    val graph   = ran.plan.graph
    val join    = ran.join
    val entries = ran.entries
    // The statement's one join runs inside a producer stage.
    val producer = graph.stages
      .find(s => s.id != graph.finalStage && s.ops.exists(_.op == join))
      .getOrElse(fail(s"the join is in no producer stage: $graph"))
    // Each node's close answers the reports of the tasks it ran, read as the runner reads them.
    val tasks = graph.stages.flatMap(s => (0 until s.tasks).map(s.id -> _))
    entries.collect { case e: TaskEntry.Unreported => e } shouldBe Nil
    entries.collect { case TaskEntry.Reported(r) => r.stage -> r.task }.sorted shouldBe tasks.sorted
    // The join's figure is the sum of what each producer task's join produced, each task reading
    // its range of the fact table: the join's rows on one node.
    producer.tasks should be > 1
    InStage.measure(ran.facts, graph, entries).rows.get(join) shouldBe Some(joinCount)
    // The nodes hold nothing of the run once it is closed, and held it before: a second close of
    // the run answers no report, so no node kept one past the first.
    ran.heldBeforeClose.foreach(_.exists(_ > 0) shouldBe true)
    live.foreach { n =>
      adapter.authzStats(n.node).unsafeRunSync().map(_.exchangeRuns) shouldBe Some(0L)
    }
    ran.closedAgain.foreach(row => row.lift(2) shouldBe Some(EngineCell.Null))
  }

  it should "have the shape's next plan price the producer join at those rows" in {
    val ran   = measured
    val join  = ran.join
    val count = joinCount
    // As the runner measures and teaches (`EngineRunner`'s `teachClosed`): the planner's facts,
    // the sizes the plan assumed and the in-stage figures. The runner also teaches an answered
    // run's exchange observations beside them; none here (Nil), so the join is priced from its
    // tasks' figure alone.
    val found = InStage.measure(ran.lake, ran.plan.graph, ran.entries)
    found.rows.get(join) shouldBe Some(count)
    val first  = ran.plan.sizes.getOrElse(fail("the plan records no sizes"))
    val taught = Measured.corrections(ran.lake, first, Nil, found.rows)
    val store  = new LearnedSizes
    store.learn(Pool, Shape, ran.lake, taught)
    // The next statement of the shape: the decider hands the planner's first step what the store
    // gives back, and its second step prices every operator through those corrections.
    val (next, again) = planned(ran.text, store)
    next.corrections should not be empty
    next.corrections.get(join) shouldBe taught.get(join)
    // The next plan's recorded sizes; were it to answer one node, the sizes its second step priced
    // it with ([[EnginePlanner.sizesOver]], as `finish` prices): nothing here is asserted of the
    // plan itself, only what it assumes.
    val nextSizes = again.outcome match
      case Right(p) => p.sizes.getOrElse(fail("the next plan records no sizes"))
      case Left(_)  =>
        EnginePlanner.sizesOver(next, EnginePlanner.narrowedLeaves(next, Map.empty), Map.empty)
    // The first plan assumed DuckDB's estimate of the join (the stand-in's, at a hundred times its
    // rows, as [[asDuckLake]] makes it), which is not what the run measured.
    val estimate = ran.lake.op(join).estimate.toDouble
    info(
      f"join op $join: DuckDB's estimate ${ran.facts.op(join).estimate}%d (planner's facts " +
        f"$estimate%.0f), first plan ${first.rows(join)}%.1f, measured $count%.0f, next plan " +
        f"${nextSizes.rows(join)}%.1f (${again.outcome.fold(r => s"one node, $r", _ => "split")})" +
        f"; figures ${found.rows.toList.sorted
            .map((id, r) =>
              s"op $id ${ran.lake.op(id).body.toString.takeWhile(_ != '(')}: estimate " +
                s"${ran.lake.op(id).estimate}, first ${first.rows(id)}, measured $r, " +
                s"next ${nextSizes.rows(id)}"
            )
            .mkString("; ")}"
    )
    first.rows(join) shouldBe estimate
    estimate should not be (count +- count * 1e-9)
    // D9: the join is taught as its rows over its base, the rows the sizes assume from its inputs
    // with every in-stage figure known; the inputs are taught likewise, so the next plan rebuilds
    // the same base and assumes back the measured rows, as it does every figure the run taught.
    nextSizes.rows(join) shouldBe count +- count * 1e-9
    found.rows.foreach((id, rows) =>
      withClue(s"op $id: ")(nextSizes.rows(id) shouldBe rows +- rows * 1e-9)
    )
  }

  "a run on two nodes whose directives measure nothing" should "answer no report at either close" in {
    // The runner builds a policy holder's directives with `measure = false` (`shapeShown`). Only
    // the directives are a policy holder's here: the stub decide server signs no policy, so the
    // tasks run as the same user.
    val ran = run(measure = false)
    ran.closes.foreach(row => row.lift(2) shouldBe Some(EngineCell.Null))
    ran.entries shouldBe Nil
    InStage.measure(ran.lake, ran.plan.graph, ran.entries) shouldBe InStage.Empty
    // The nodes held the run until its close, and hold nothing of it after: a second close of the
    // run answers no report either.
    ran.heldBeforeClose.foreach(_.exists(_ > 0) shouldBe true)
    live.foreach { n =>
      adapter.authzStats(n.node).unsafeRunSync().map(_.exchangeRuns) shouldBe Some(0L)
    }
    ran.closedAgain.foreach(row => row.lift(2) shouldBe Some(EngineCell.Null))
  }
