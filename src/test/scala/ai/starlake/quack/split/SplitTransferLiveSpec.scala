package ai.starlake.quack.split

import ai.starlake.quack.edge.adapter.*
import ai.starlake.quack.edge.authz.{
  NodeKeys,
  NodePrincipal,
  NodeTask,
  PolicyVersions,
  ReadOnlyCatalogs
}
import ai.starlake.quack.SplitConfig
import ai.starlake.quack.edge.quack.{QuackSplitNodes, RelayBudget}
import ai.starlake.quack.model.RunningNode
import ai.starlake.quack.observability.metrics.SplitInstruments
import ai.starlake.quack.ondemand.runtime.{LiveQodNode, QodNodeTestBinary, StubDecideServer}
import ai.starlake.quack.ondemand.state.InMemorySplitPinStore
import ai.starlake.quack.ondemand.telemetry.StatementTask
import ai.starlake.quack.route.PoolSnapshot
import cats.effect.IO
import cats.effect.unsafe.IORuntime
import cats.effect.unsafe.implicits.global
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.apache.arrow.memory.RootAllocator
import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.Eventually.*
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Seconds, Span}

import java.nio.file.{Files, Path}
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.jdk.OptionConverters.*

/** A split scan's moves on two real qod-nodes holding the same table, through the manager's own
  * links (plan E): the worker runs each fragment as the caller, the coordinator loads its partial
  * into `__qod_split` as the system principal, and the combine there answers what one node answers.
  * On a third node serving a DuckLake catalog: the writer binds the caller's statement only after
  * the pool's USE, answers within the default `QOD_SPLIT_PLAN_TIMEOUT_MS`, and types the partials
  * as the run's snapshot does after a column's type changed. Then [[SplitRunner]] on the two nodes:
  * a run that completes, a run killed while its fragments run (the nodes stop working), a frozen
  * worker (its heartbeat goes unanswered, the run fails), and a worker killed before its fragment
  * opens (frozen with SIGSTOP before the run starts, then SIGKILLed 2 s in, so its open is never
  * answered), each leaving nothing in `__qod_split`. The killed node is the worker: that case runs
  * last. Cancelled without a qod-node build.
  */
class SplitTransferLiveSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  private val allocator           = new RootAllocator()
  private var dir: Path           = null
  private var worker: LiveQodNode = null
  private var coord: LiveQodNode  = null
  private var lake: LiveQodNode   = null
  private val Alice               =
    NodePrincipal("u-1", "alice", Some("acme"), superuser = false, system = false)
  private val RunId     = "0123456789abcdef0123456789abcdef"
  private val LakeRunId = "fedcba9876543210fedcba9876543210"

  private val secret = NodeKeys.randomSecret()
  private val decide = StubDecideServer.start(secret)
  private val keys   = new NodeKeys(
    secret,
    decide.url,
    readOnlyCatalogs = ReadOnlyCatalogs.none,
    versions = PolicyVersions.zero
  )

  private val Init =
    """CREATE TABLE t AS SELECT range::INTEGER AS k, (range % 50)::INTEGER AS g, range * 0.5 AS v
      |FROM range(3000);
      |INSERT INTO t VALUES (NULL, 7, 1.0);
      |CREATE TABLE u1 AS SELECT range::INTEGER AS k FROM range(3000);
      |CREATE TABLE u2 AS SELECT range::INTEGER AS k FROM range(3000);
      |CREATE TABLE u3 AS SELECT range::INTEGER AS k FROM range(3000);
      |""".stripMargin

  private val Statement =
    "SELECT g, sum(v) AS s, count(*) AS c, max(k) AS m, avg(k) AS a FROM t GROUP BY g ORDER BY g"

  /** A fragment that keeps every thread of its node busy until it is cancelled: a four-way cross
    * product of `t` (cut on its first side) with three other tables, under a filter the optimizer
    * cannot settle. A table may not repeat in a split statement (`table_repeated`), so the other
    * sides are tables of their own; a plain `a.k + b.k + c.k + d.k = -1` is no good: statistics
    * bound every `k` to [0, 2999], so DuckDB plans it as an empty result and answers at once; a
    * hash of the sum it cannot bound.
    */
  private val Slow =
    "SELECT count(*) AS n FROM t a, u1 b, u2 c, u3 d WHERE hash(a.k + b.k + c.k + d.k) = 0"

  /** A DuckLake table whose `v` is retyped after the run's snapshot (the case's own steps). */
  private def lakeInit(at: Path): String =
    s"""INSTALL ducklake;
       |LOAD ducklake;
       |ATTACH 'ducklake:$at/meta.ducklake' AS lake (DATA_PATH '$at/data');
       |CREATE TABLE lake.main.retyped AS
       |  SELECT range::INTEGER AS k, (range % 7)::INTEGER AS g, range::INTEGER AS v FROM range(2000);
       |""".stripMargin

  /** What the lake case asks: `max(v)` answers `v`'s own type, so a retype shows. */
  private val Retyped = "SELECT g, max(v) AS m, count(*) AS c FROM retyped GROUP BY g ORDER BY g"

  override def beforeAll(): Unit =
    if QodNodeTestBinary.path.nonEmpty then
      dir = Files.createTempDirectory("qod-split-transfer")
      worker = LiveQodNode.start(
        Files.createDirectories(dir.resolve("worker")),
        Init,
        nodeId = "quack-test-split-worker",
        keys = keys
      )
      coord = LiveQodNode.start(
        Files.createDirectories(dir.resolve("coord")),
        Init,
        nodeId = "quack-test-split-coord",
        keys = keys
      )
      lake = LiveQodNode.start(
        Files.createDirectories(dir.resolve("lake")),
        lakeInit(Files.createDirectories(dir.resolve("lake-catalog"))),
        nodeId = "quack-test-split-lake",
        keys = keys
      )

  override def afterAll(): Unit =
    try
      try
        if worker != null then worker.stop()
        if coord != null then coord.stop()
        if lake != null then lake.stop()
      finally decide.stop()
      allocator.close()
    finally
      if dir != null then
        val tree = Files.walk(dir)
        try tree.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.delete(p))
        catch
          case e: Exception =>
            System.err.println(s"[SplitTransferLiveSpec] afterAll: could not fully delete $dir: $e")
        finally tree.close()

  private def both: (LiveQodNode, LiveQodNode) =
    assume(worker != null && coord != null, "no qod-node binary (QOD_NODE_BIN or a local build)")
    (worker, coord)

  private def live(n: RunningNode): LiveQodNode =
    List(worker, coord, lake)
      .find(l => l != null && l.nodeId == n.nodeId)
      .getOrElse(fail(s"no node ${n.nodeId}"))

  /** A node connection of the manager's own native client to `n`, kept across statements. */
  private def withConnection[A](n: LiveQodNode)(f: Connection => A): A =
    given IORuntime = IORuntime.global
    val protocol    = new QuackProtocol(
      new QuackProtocol.JdkHttpTransport(java.net.http.HttpClient.newHttpClient()),
      allocator
    )
    val conn = protocol.open(n.endpoint, n.token).unsafeRunSync()
    try f(conn)
    finally conn.close().unsafeRunSync()

  /** Every row of `sql` on `conn` after a fresh handle of `principal`, each cell as text (NULL as
    * ""), or the node's error.
    */
  private def as(
      conn: Connection,
      n: LiveQodNode,
      principal: NodePrincipal,
      sql: String,
      task: NodeTask = NodeTask.Statement
  ): Either[String, List[List[String]]] =
    def rows(text: String): Either[String, List[List[String]]] =
      given IORuntime = IORuntime.global
      try
        val reader = conn.execute(text).unsafeRunSync()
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
    rows(keys.prelude(n.node, principal, task)) shouldBe Right(List(List("true")))
    rows(sql)

  private val tracker = new NodeLoadTracker

  /** The adapter's `systemCell` over this spec's connections: `use`, then `sql`, on one connection,
    * each after a system handle, its first cell read, bounded by `within`.
    */
  private def systemCell(
      n: RunningNode,
      use: Option[String],
      sql: String,
      within: FiniteDuration,
      onFailure: Throwable => Unit
  ): IO[SystemAnswer] =
    IO.blocking(withConnection(live(n)) { conn =>
      use
        .fold[Either[String, List[List[String]]]](Right(Nil))(u =>
          as(conn, live(n), NodePrincipal.System, u)
        )
        .flatMap(_ => as(conn, live(n), NodePrincipal.System, sql))
    }).map {
      case Right(rows) => SystemAnswer.Answered(rows.headOption.flatMap(_.headOption))
      case Left(e)     => SystemAnswer.Refused(e)
    }.handleError { e => onFailure(e); SystemAnswer.Failed }
      .timeoutTo(within, IO.pure(SystemAnswer.TimedOut))

  /** The node side with a lease of `leaseSec`: the links heartbeat every third of it, and a
    * heartbeat it does not see answered fails the move.
    */
  private def nodesWith(leaseSec: Int): QuackSplitNodes =
    new QuackSplitNodes(
      tracker,
      (n, p) => live(n).authorize(p),
      systemCell,
      new QuackProtocol.JdkHttpTransport(
        java.net.http.HttpClient
          .newBuilder()
          .version(java.net.http.HttpClient.Version.HTTP_1_1)
          .build()
      ),
      _ => true,
      leaseSec,
      RelayBudget.default,
      SplitDecider.FailureLog.run
    )

  private lazy val nodes = nodesWith(30)

  /** Cells agree: the same text, or two numbers within 1e-9 of each other, relatively. */
  private def close(a: String, b: String): Boolean =
    a == b || ((a.toDoubleOption, b.toDoubleOption) match
      case (Some(x), Some(y)) =>
        math.abs(x - y) <= 1e-9 * math.max(1.0, math.max(math.abs(x), math.abs(y)))
      case _ => false)

  private def internalTables(n: LiveQodNode): String =
    withConnection(n)(conn =>
      as(
        conn,
        n,
        NodePrincipal.System,
        "SELECT count(*) FROM duckdb_tables() WHERE database_name = '__qod_split'"
      )
    ).fold(e => fail(e), _.head.head)

  "a split scan's moves" should "load each fragment's partial into the coordinator, where the combine answers what one node answers" in {
    val (w, c)   = both
    val analysis = SplitAnalysis
      .parse(
        withConnection(w)(conn => as(conn, w, Alice, Statement, NodeTask.Plan))
          .fold(e => fail(e), _.head.head)
      )
      .fold(e => fail(e), identity)
    val spec = WriterSpec(
      Statement,
      None,
      2,
      "reaggregate",
      analysis.schema,
      List(
        WriterCut(
          0,
          "k",
          "INTEGER",
          analysis.tables.head.columns,
          Cutting.ranges(Vector(Bound(BigDecimal(1500), "1500")))
        )
      ),
      run = Some(RunId),
      cap = Some(1000000L)
    )
    val text = nodes.system(c.node, None, spec.call, 30.seconds).unsafeRunSync() match
      case SystemAnswer.Answered(Some(t)) => t
      case other                          => fail(s"the writer answered $other")
    val written =
      WriterAnswer.parse(text, spec).getOrElse(fail(s"an answer the spec does not hold: $text"))
    written.fragments.indices.foreach { f =>
      val from = if f == 0 then w.node else c.node
      withClue(s"fragment $f: ") {
        nodes
          .transfer(
            Transfer(
              from,
              c.node,
              Alice,
              None,
              written.fragments(f),
              written.create(f),
              written.load(f),
              SplitRun.streamOf(RunId, f)
            )
          )
          .unsafeRunSync() shouldBe TransferResult.Moved
      }
    }
    written.over.foreach(check =>
      withConnection(c)(conn => as(conn, c, NodePrincipal.System, check)) shouldBe
        Right(List(List("false")))
    )
    val combined =
      withConnection(c)(conn => as(conn, c, NodePrincipal.System, written.combine))
        .fold(e => fail(e), identity)
    val single =
      withConnection(w)(conn => as(conn, w, Alice, Statement)).fold(e => fail(e), identity)
    combined should have size single.size.toLong
    combined.zip(single).foreach { (a, b) =>
      withClue(s"$a against $b: ")(a.zip(b).forall(close.tupled) shouldBe true)
    }
    written.drop.foreach(d =>
      withConnection(c)(conn => as(conn, c, NodePrincipal.System, d)).isRight shouldBe true
    )
    internalTables(c) shouldBe "0"
  }

  it should "answer refused when the node refuses the caller's fragment, and load nothing" in {
    val (w, c) = both
    decide.decide =
      (_, d) => if d.noSpaces.contains("\"name\":\"t\"") then Left("no grant on t") else Right(())
    try
      nodes
        .transfer(
          Transfer(
            w.node,
            c.node,
            Alice,
            None,
            "SELECT max(v) AS x FROM t WHERE k BETWEEN 3 AND 9",
            "CREATE TABLE __qod_split.main.p_refused_0 (col0 DOUBLE)",
            "INSERT INTO __qod_split.main.p_refused_0 SELECT * FROM " +
              "scan_data_from_quack_client('p_refused_0', NULL::STRUCT(col0 DOUBLE), ordered := false)",
            "p_refused_0"
          )
        )
        .unsafeRunSync() shouldBe TransferResult.Refused
    finally decide.decide = (_, _) => Right(())
    internalTables(c) shouldBe "0"
  }

  it should "answer failed when the load fails" in {
    val (w, c) = both
    nodes
      .transfer(
        Transfer(
          w.node,
          c.node,
          Alice,
          None,
          "SELECT k FROM t WHERE k < 10",
          "CREATE TABLE __qod_split.main.p_failed_0 (col0 INTEGER)",
          "INSERT INTO __qod_split.main.missing SELECT * FROM " +
            "scan_data_from_quack_client('p_failed_0', NULL::STRUCT(col0 INTEGER), ordered := false)",
          "p_failed_0"
        )
      )
      .unsafeRunSync() shouldBe TransferResult.Failed
    withConnection(c)(conn =>
      as(conn, c, NodePrincipal.System, "DROP TABLE IF EXISTS __qod_split.main.p_failed_0")
    ).isRight shouldBe true
  }

  it should "write on the session's path within the default bound, and type the partials at the run's snapshot" in {
    assume(lake != null, "no qod-node binary (QOD_NODE_BIN or a local build)")
    val l = lake
    // The run's snapshot and the planning call's columns, then a retype and a row past them.
    val s = withConnection(l)(conn =>
      as(conn, l, NodePrincipal.System, "SELECT max(snapshot_id) FROM lake.snapshots()")
    ).fold(e => fail(e), _.head.head.toLong)
    val analysis = SplitAnalysis
      .parse(
        withConnection(l) { conn =>
          as(conn, l, Alice, "USE lake.main").isRight shouldBe true
          as(conn, l, Alice, Retyped, NodeTask.Plan)
        }.fold(e => fail(e), _.head.head)
      )
      .fold(e => fail(e), identity)
    withConnection(l) { conn =>
      as(
        conn,
        l,
        NodePrincipal.System,
        "ALTER TABLE lake.main.retyped ALTER v SET DATA TYPE BIGINT"
      ).isRight shouldBe true
      as(
        conn,
        l,
        NodePrincipal.System,
        "INSERT INTO lake.main.retyped VALUES (5000, 3, 9000000000)"
      ).isRight shouldBe true
    }
    val spec = WriterSpec(
      Retyped,
      Some(s),
      2,
      "reaggregate",
      analysis.schema,
      List(
        WriterCut(
          0,
          "k",
          "INTEGER",
          analysis.tables.head.columns,
          Cutting.ranges(Vector(Bound(BigDecimal(1000), "1000")))
        )
      ),
      run = Some(LakeRunId),
      cap = Some(1000000L)
    )
    val within = SplitConfig().planTimeoutMs.millis
    // A quack connection starts in memory.main: without the pool's USE the caller's names do not bind.
    nodes.system(l.node, None, spec.call, within).unsafeRunSync() shouldBe a[SystemAnswer.Refused]
    val t0     = System.nanoTime()
    val answer = nodes.system(l.node, Some("USE lake.main"), spec.call, within).unsafeRunSync()
    val ms     = (System.nanoTime() - t0) / 1000000L
    System.err.println(
      s"[SplitTransferLiveSpec] writer answered in $ms ms (bound ${within.toMillis} ms)"
    )
    val text = answer match
      case SystemAnswer.Answered(Some(t)) => t
      case other                          => fail(s"the writer answered $other in $ms ms")
    ms should be < within.toMillis
    val written =
      WriterAnswer.parse(text, spec).getOrElse(fail(s"an answer the spec does not hold: $text"))
    written.fragments.indices.foreach { f =>
      withClue(s"fragment $f: ") {
        nodes
          .transfer(
            Transfer(
              l.node,
              l.node,
              Alice,
              Some("USE lake.main"),
              written.fragments(f),
              written.create(f),
              written.load(f),
              SplitRun.streamOf(LakeRunId, f)
            )
          )
          .unsafeRunSync() shouldBe TransferResult.Moved
      }
    }
    val combined =
      withConnection(l)(conn => as(conn, l, NodePrincipal.System, written.combine))
        .fold(e => fail(e), identity)
    val pinned = withConnection(l) { conn =>
      as(conn, l, Alice, "USE lake.main").isRight shouldBe true
      as(
        conn,
        l,
        Alice,
        s"SELECT g, max(v) AS m, count(*) AS c FROM retyped AT (VERSION => $s) GROUP BY g ORDER BY g"
      )
    }.fold(e => fail(e), identity)
    combined shouldBe pinned
    written.drop.foreach(d =>
      withConnection(l)(conn => as(conn, l, NodePrincipal.System, d)).isRight shouldBe true
    )
    internalTables(l) shouldBe "0"
  }

  // ---- SplitRunner on the two nodes: the coordinator is `coord`, the other fragment `worker`'s.

  private given PatienceConfig = PatienceConfig(Span(20, Seconds), Span(1, Seconds) / 10)

  private def plan(w: LiveQodNode, statement: String): ScanPlan =
    val answer = withConnection(w)(conn => as(conn, w, Alice, statement, NodeTask.Plan))
      .fold(e => fail(e), _.head.head)
    val analysis = SplitAnalysis.parse(answer).fold(e => fail(e), identity)
    withClue(s"the planning answer: $answer\n")(analysis.tables should not be empty)
    val cutTable = analysis.tables.find(_.table == "t").getOrElse(fail(s"no t in $answer"))
    ScanPlan(
      WriterSpec(
        statement,
        None,
        2,
        "reaggregate",
        analysis.schema,
        List(
          WriterCut(
            cutTable.ref,
            "k",
            "INTEGER",
            cutTable.columns,
            Cutting.ranges(Vector(Bound(BigDecimal(1500), "1500")))
          )
        )
      ),
      cutTable,
      CutChoice(
        CatalogColumn(1, "k", "int32"),
        SplitType.of("int32").get,
        Nil,
        Vector(Bound(BigDecimal(1500), "1500")),
        1.0,
        "test"
      ),
      Vector(1L << 20, 1L << 20),
      0L
    )

  /** One run of `statement` as Alice with `coord` preferred, holding the statement's slot there as
    * the router does (and giving it back after the run, as the router's bracket does), killed when
    * `killed` completes; the combine's rows as text, as the system principal on the coordinator.
    */
  private def runOnce(
      w: LiveQodNode,
      c: LiveQodNode,
      statement: String = Statement,
      nodes: SplitNodes = this.nodes,
      killed: IO[Unit] = IO.never,
      planned: Option[ScanPlan] = None
  ): IO[SplitRunResult[List[List[String]]]] =
    val p      = planned.getOrElse(plan(w, statement))
    val runner = new SplitRunner(
      cfg = SplitConfig(planTimeoutMs = 10000),
      nodes = nodes,
      callers = new SplitCallers,
      pins = new InMemorySplitPinStore(),
      feedback = new SplitFeedback(new ShapeStats(), SplitConfig()),
      instruments = new SplitInstruments(new SimpleMeterRegistry)
    )
    val slot = tracker.tryReserve(c.node.nodeId).getOrElse(fail("no slot on the coordinator"))
    runner
      .run(
        SplitRunRequest(
          LiveQodNode.Pool,
          PoolSnapshot(LiveQodNode.Pool, List(c.node, w.node), Map.empty),
          c.node,
          slot,
          Alice,
          "alice",
          None,
          Some("live-shape"),
          SplitDecision(
            SplitDecision.Split,
            SplitDecision.WouldSplit,
            Some("default_rate"),
            Some(2L << 20),
            Some(p),
            pipelineBreaker = true
          ),
          p,
          _ => None,
          killed
        ),
        (n, sql) =>
          IO.blocking(withConnection(live(n))(conn => as(conn, live(n), NodePrincipal.System, sql)))
            .map {
              case Right(rows) => NodeOutcome.Ok(rows, 1L, () => ())
              case Left(e)     => NodeOutcome.Permanent(e, 1L)
            }
      )
      .guarantee(IO(slot.abort()))

  /** The pid of the qod-node serving `n`'s port: a child of this JVM. */
  private def pidOf(n: LiveQodNode): Long =
    ProcessHandle
      .current()
      .children()
      .iterator()
      .asScala
      .find(h =>
        h.info()
          .arguments()
          .orElse(Array.empty[String])
          .toList
          .sliding(2)
          .contains(List("--port", n.port.toString))
      )
      .map(_.pid())
      .getOrElse(fail(s"no child process serves port ${n.port}"))

  /** The CPU time `pid` spent over the next second, where the platform reports it. */
  private def cpuOverASecond(pid: Long): Option[Long] =
    def cpu =
      ProcessHandle.of(pid).toScala.flatMap(_.info().totalCpuDuration().toScala).map(_.toMillis)
    val before = cpu
    Thread.sleep(1000)
    for b <- before; a <- cpu yield a - b

  private def signal(name: String, pid: Long): Unit =
    new ProcessBuilder("kill", s"-$name", pid.toString).start().waitFor() shouldBe 0

  "SplitRunner on real nodes" should "answer what one node answers, then drop every partial" in {
    val (w, c) = both
    runOnce(w, c).unsafeRunSync() match
      case SplitRunResult.Answered(rows, done, coordinator, _, record) =>
        coordinator.nodeId shouldBe c.nodeId
        record.fragments shouldBe 2
        record.tasks.map(_.status).distinct shouldBe List("ok")
        val single =
          withConnection(w)(conn => as(conn, w, Alice, Statement)).fold(e => fail(e), identity)
        rows should have size single.size.toLong
        rows.zip(single).foreach((a, b) => a.zip(b).forall(close.tupled) shouldBe true)
        done()
        eventually(internalTables(c) shouldBe "0")
      case other => fail(s"not answered: $other")
  }

  it should "stop its nodes' work when the statement is killed while the fragments run" in {
    val (w, c) = both
    val t0     = System.nanoTime()
    // The worker's CPU in the second before the kill: a fragment still computing then, so the kill
    // reaches a running statement (a plan the optimizer settled would prove nothing).
    val busy = new java.util.concurrent.atomic.AtomicReference[Option[Long]](None)
    val kill = IO.sleep(1.second) *> IO.blocking(busy.set(cpuOverASecond(pidOf(w))))
    runOnce(w, c, statement = Slow, killed = kill).timeout(15.seconds).unsafeRunSync() match
      case SplitRunResult.Killed(record) =>
        record.tasks.filter(_.mode == StatementTask.Fragment).map(_.status).distinct shouldBe List(
          "cancelled"
        )
      case other => fail(s"not killed: $other")
    busy.get.foreach(ms =>
      withClue("the worker's CPU in the second before the kill: ")(ms should be > 200L)
    )
    System.err.println(
      s"[SplitTransferLiveSpec] killed run ended in ${(System.nanoTime() - t0) / 1000000L} ms"
    )
    eventually(internalTables(c) shouldBe "0")
    // The CANCEL_REQUEST each link sent before its DISCONNECT aborted the fragment on its node: a
    // cross product still running would spend every thread's second.
    for n <- List(w, c) do
      eventually(
        cpuOverASecond(pidOf(n)).foreach(ms => withClue(s"${n.nodeId}: ")(ms should be < 500L))
      )
  }

  it should "end with task_failed when a worker stops answering its heartbeats" in {
    val (w, c) = both
    val pid    = pidOf(w)
    // The worker's CPU in the second before the freeze: its fragment still computing then.
    val busy = new java.util.concurrent.atomic.AtomicReference[Option[Long]](None)
    try
      val freeze = IO.sleep(500.millis) *> IO.blocking(busy.set(cpuOverASecond(pid))) *>
        IO.blocking(signal("STOP", pid))
      val frozen = freeze.background.surround(runOnce(w, c, statement = Slow, nodes = nodesWith(3)))
      frozen.timeout(20.seconds).unsafeRunSync() match
        case SplitRunResult.Rerun(reason, record) =>
          reason shouldBe SplitRun.TaskFailed
          record.tasks.exists(t => t.node == w.nodeId && t.status == "failed") shouldBe true
        case other => fail(s"not a rerun: $other")
      busy.get.foreach(ms =>
        withClue("the worker's CPU in the second before the freeze: ")(ms should be > 200L)
      )
    finally signal("CONT", pid)
    eventually(internalTables(c) shouldBe "0")
  }

  it should "end with task_failed when a fragment's node is killed before its open" in {
    val (w, c) = both
    val pid    = pidOf(w)
    // Planned before the freeze: the planning call itself runs on the worker.
    val planned = plan(w, Statement)
    signal("STOP", pid)
    val killed =
      (IO.sleep(2.seconds) *> IO.blocking(w.stop())).background
        .surround(runOnce(w, c, planned = Some(planned)))
    killed.timeout(60.seconds).unsafeRunSync() match
      case SplitRunResult.Rerun(reason, record) =>
        reason shouldBe SplitRun.TaskFailed
        record.tasks.exists(t => t.node == w.nodeId && t.status == "failed") shouldBe true
      case other => fail(s"not a rerun: $other")
    eventually(internalTables(c) shouldBe "0")
  }
