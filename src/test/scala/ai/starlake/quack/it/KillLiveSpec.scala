package ai.starlake.quack.it

import ai.starlake.quack.edge.*
import ai.starlake.quack.edge.adapter.*
import ai.starlake.quack.edge.authz.{MintedHandles, NodeKeys, PolicyVersions, ReadOnlyCatalogs}
import ai.starlake.quack.edge.meta.MetadataFilterRewriter
import ai.starlake.quack.model.*
import ai.starlake.quack.ondemand.PoolSupervisor
import ai.starlake.quack.ondemand.api.{
  ActiveStatementHandlers,
  KillStatementRequest,
  KillStatementResponse
}
import ai.starlake.quack.ondemand.auth.SessionScope
import ai.starlake.quack.ondemand.rbac.EffectiveSet
import ai.starlake.quack.ondemand.runtime.{LiveQodNode, QodNodeTestBinary, QuackBackend}
import ai.starlake.quack.ondemand.state.{InMemoryControlPlaneStore, RbacUser}
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Path}
import java.time.Instant
import scala.collection.concurrent.TrieMap
import scala.concurrent.Await
import scala.concurrent.duration.*

/** GHSA-5px6-7m8w-p99q on a real qod-node: a kill (the handler behind `POST /api/statement/kill`)
  * and a statement time limit (the deadline sweep `Main` runs) stop a cross join on the node, which
  * the node's own CPU time shows: busy before, idle after. A DISCONNECT alone left the node running
  * the statement. Cancelled without a qod-node build.
  */
class KillLiveSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  private val nodeReady = QodNodeTestBinary.path.nonEmpty
  private val poolKey   = PoolKey("acme", "acme_mem", "bi")
  private val root      =
    EffectiveSet(RbacUser("u-root", None, "root", "admin"), Nil, Nil, Nil, Nil)

  /** About 1e14 rows: hours on one core, so only an interrupt ends it in this spec. */
  private val CountSql =
    "SELECT count(*) FROM range(10000000) a CROSS JOIN range(10000000) b"
  private val RowsSql =
    "SELECT a.range + b.range AS s FROM range(10000000) a CROSS JOIN range(10000000) b"

  private var dir: Path                 = null
  private var live: LiveQodNode         = null
  private var sup: PoolSupervisor       = null
  private var tracker: NodeLoadTracker  = null
  private var adapter: QuackHttpAdapter = null
  private val routers                   = scala.collection.mutable.ListBuffer.empty[FlightSqlRouter]

  override def beforeAll(): Unit =
    if nodeReady then
      dir = Files.createTempDirectory("qod-kill-live")
      // Superuser and system statements never ask the replica for a verdict: no decide server.
      val keys = new NodeKeys(
        NodeKeys.randomSecret(),
        "http://127.0.0.1:9",
        minted = Some(new MintedHandles(maxEntries = 10_000L)),
        paths = key =>
          Option(sup).flatMap(_.get(key)).flatMap(FlightSqlRouter.usePath).getOrElse(""),
        readOnlyCatalogs = ReadOnlyCatalogs.none,
        versions = PolicyVersions.zero
      )
      val backend = new QuackBackend:
        def allowsLocalFiles   = true
        private val n          = TrieMap.empty[String, RunningNode]
        def start(s: NodeSpec) = IO {
          live = LiveQodNode.start(dir, "", nodeId = s.nodeId, keys = keys)
          val r = RunningNode(
            s.nodeId,
            s.poolKey,
            s.role,
            "127.0.0.1",
            live.port,
            live.token,
            Some(1L),
            None,
            Instant.EPOCH,
            maxConcurrent = s.maxConcurrent
          )
          n.put(s.nodeId, r); r
        }
        def stop(key: PoolKey, id: String) = IO { n.remove(id); () }
        def isAlive(id: String)            = n.contains(id)
        def discoverExisting()             = IO.pure(n.values.toList)
        def cleanup()                      = IO(n.clear())
      tracker = new NodeLoadTracker(unchecked = NodeLoadTracker.Unchecked.Routed)
      sup = new PoolSupervisor(backend, tracker, new InMemoryControlPlaneStore())
      sup.createTenant(Tenant(poolKey.tenant)).unsafeRunSync()
      sup
        .createTenantDb(
          poolKey.tenant,
          poolKey.tenantDb,
          TenantDbKind.InMemory,
          Map.empty,
          "",
          writerTrusted = true
        )
        .unsafeRunSync()
      sup.createPool(poolKey, RoleDistribution(0, 0, 1)).unsafeRunSync()
      val client = new QuackHttpClient(new org.apache.arrow.memory.RootAllocator())
      adapter = new QuackHttpAdapter(client, tracker, keys)

  override def afterAll(): Unit =
    try if live != null then live.stop()
    finally
      if dir != null then
        Thread.sleep(200)
        scala.util.Try(
          Files
            .walk(dir)
            .sorted(java.util.Comparator.reverseOrder())
            .forEach(p => Files.delete(p))
        )

  private def router(limit: Option[FiniteDuration] = None): FlightSqlRouter =
    val r = new FlightSqlRouter(
      sup,
      new SessionRegistry,
      tracker,
      adapter,
      metadataFilterRewriter = new MetadataFilterRewriter(enabled = false, opaTenant = _ => false),
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled,
      statementTimeout = limit
    )
    routers += r
    r

  private def handlers(r: FlightSqlRouter) =
    new ActiveStatementHandlers(
      r.registry,
      new StatementHistoryStore(),
      new InMemoryControlPlaneStore(),
      haEnabled = false
    )

  private var connections                          = 0
  private def run(r: FlightSqlRouter, sql: String) =
    connections += 1
    r.execute(s"c-$connections", "root", poolKey, sql, Some(root), recordAs = None)

  /** The node process's CPU time, in nanoseconds, -1 when it cannot be read. The JDK reports it on
    * Linux; on macOS it answers none for another process, so `ps` gives it there
    * (`[[dd-]hh:]mm:ss[.cc]`).
    */
  private def cpuNanos(): Long =
    ProcessHandle
      .of(live.pid)
      .flatMap(_.info().totalCpuDuration())
      .map(_.toNanos)
      .orElse(psCpuNanos())

  private def psCpuNanos(): Long =
    scala.util
      .Try {
        val out =
          scala.sys.process.Process(Seq("ps", "-o", "time=", "-p", live.pid.toString)).!!.trim
        val (days, rest) = out.split('-') match
          case Array(d, r) => (d.toLong, r)
          case _           => (0L, out)
        val seconds = rest.split(':').map(BigDecimal(_)).foldLeft(BigDecimal(0))(_ * 60 + _)
        ((seconds + days * 86400) * 1_000_000_000L).toLong
      }
      .getOrElse(-1L)

  /** The cores the node kept busy over `window`. */
  private def cores(window: FiniteDuration = 1.second): Double =
    val c0 = cpuNanos()
    val t0 = System.nanoTime()
    Thread.sleep(window.toMillis)
    val c1 = cpuNanos()
    assume(c0 >= 0 && c1 >= 0, "this platform does not report a process's CPU time")
    (c1 - c0).toDouble / (System.nanoTime() - t0)

  /** Polls `cond` until it holds or `within` passes; whether it held. */
  private def eventually(within: FiniteDuration)(cond: => Boolean): Boolean =
    val deadline = System.nanoTime() + within.toNanos
    var ok       = cond
    while !ok && System.nanoTime() < deadline do
      Thread.sleep(200)
      ok = cond
    ok

  private def busyThenIdle(label: String)(stop: => Unit): (Double, Double) =
    var before = 0.0
    eventually(20.seconds) { before = cores(); before > 0.5 } shouldBe true
    stop
    var after = before
    // The node answers the interrupt within a vector or two; idle is under a tenth of a core.
    eventually(15.seconds) { after = cores(); after < 0.1 }
    info(f"$label: node busy at $before%.2f cores before, $after%.2f after")
    (before, after)

  private def stillServes(r: FlightSqlRouter): Unit =
    val out = run(r, "SELECT 42").unsafeRunSync()
    out.isRight shouldBe true
    out.foreach(_.close())

  "an administrator's kill" should "stop a cross join running on the node" in {
    assume(nodeReady, "no qod-node binary (QOD_NODE_BIN or a local build)")
    val r       = router()
    val h       = handlers(r)
    val running = run(r, CountSql).unsafeToFuture()
    eventually(20.seconds)(r.registry.list().exists(_.sql == CountSql)) shouldBe true
    val (_, after) = busyThenIdle("kill while it runs") {
      val id = r.registry.list().find(_.sql == CountSql).get.id
      h.kill(KillStatementRequest(id), None)(_ => SessionScope.Superuser)
        .unsafeRunSync() shouldBe Right(KillStatementResponse("accepted"))
    }
    after should be < 0.1
    val out = Await.result(running, 30.seconds)
    out.left.map(_.reason) shouldBe Left(FlightSqlRouter.KilledReason)
    r.registry.list() shouldBe Nil
    stillServes(r)
  }

  it should "stop a cross join whose rows are being read" in {
    assume(nodeReady, "no qod-node binary (QOD_NODE_BIN or a local build)")
    val r      = router()
    val h      = handlers(r)
    val result = run(r, RowsSql).unsafeRunSync().fold(f => fail(f.reason), identity)
    // A reader on another thread, as a Flight stream reads while the kill comes from REST.
    @volatile var rows = 0L
    @volatile var end  = Option.empty[Throwable]
    val reading        = IO
      .blocking {
        try while result.rows.loadNextBatch() do rows += result.rows.getVectorSchemaRoot.getRowCount
        catch case t: Throwable => end = Some(t)
        finally result.close()
      }
      .unsafeToFuture()
    val id = r.registry.list().find(_.sql == RowsSql).map(_.id)
    try
      val during = (1 to 4).map(_ => (cores(), rows))
      info(s"while rows stream: ${during.map((c, n) => f"$c%.2f cores at $n rows").mkString(", ")}")
    finally
      id.foreach(i =>
        h.kill(KillStatementRequest(i), None)(_ => SessionScope.Superuser).unsafeRunSync()
      )
    val after = (1 to 3).map(_ => cores())
    Await.result(reading, 30.seconds)
    info(
      s"after the kill: ${after.map(c => f"$c%.2f").mkString(", ")} cores; reader read $rows rows, " +
        s"ended with ${end.map(_.toString.take(200))}"
    )
    rows should be > 0L
    after.last should be < 0.1
    // A killed stream ends with the kill, never as if every row had been read.
    end.collect { case s: StatementStopped => s.failure } shouldBe
      Some(RouterFailure.AccessDenied(FlightSqlRouter.KilledReason))
    r.registry.list() shouldBe Nil
    stillServes(r)
  }

  "a statement time limit" should "stop a cross join running on the node" in {
    assume(nodeReady, "no qod-node binary (QOD_NODE_BIN or a local build)")
    val r     = router(limit = Some(3.seconds))
    val h     = handlers(r)
    val sweep = (IO.sleep(1.second) *> IO.blocking(h.expireOverdue())).foreverM.start
      .unsafeRunSync()
    try
      val t0      = System.nanoTime()
      val running = run(r, CountSql).unsafeToFuture()
      var before  = 0.0
      eventually(3.seconds) { before = cores(500.millis); before > 0.5 } shouldBe true
      val out  = Await.result(running, 30.seconds)
      val took = (System.nanoTime() - t0).nanos.toMillis
      out.left.toOption.collect { case f: RouterFailure.TimedOut => f.reason } match
        case Some(reason) => reason should include("statement timed out")
        case None         => fail(s"not timed out: $out")
      var after = before
      eventually(15.seconds) { after = cores(); after < 0.1 } shouldBe true
      info(
        f"time limit 3 s: answered after $took ms; node busy at $before%.2f cores, $after%.2f after"
      )
      took should be < 10000L
      stillServes(r)
    finally sweep.cancel.unsafeRunSync()
  }

  it should "end a stream being read with a timeout, never as complete" in {
    assume(nodeReady, "no qod-node binary (QOD_NODE_BIN or a local build)")
    val r     = router(limit = Some(3.seconds))
    val h     = handlers(r)
    val sweep = (IO.sleep(1.second) *> IO.blocking(h.expireOverdue())).foreverM.start
      .unsafeRunSync()
    try
      val result = run(r, RowsSql).unsafeRunSync().fold(f => fail(f.reason), identity)
      var rows   = 0L
      val end    =
        try
          while result.rows.loadNextBatch() do rows += result.rows.getVectorSchemaRoot.getRowCount
          None
        catch case t: Throwable => Some(t)
        finally result.close()
      info(
        s"time limit 3 s on a stream: read $rows rows, ended with ${end.map(_.toString.take(200))}"
      )
      rows should be > 0L
      end.collect { case s: StatementStopped => s.failure } match
        case Some(RouterFailure.TimedOut(reason)) => reason should include("statement timed out")
        case other                                => fail(s"not timed out: $other")
      eventually(15.seconds)(cores() < 0.1) shouldBe true
      r.registry.list() shouldBe Nil
      stillServes(r)
    finally sweep.cancel.unsafeRunSync()
  }
