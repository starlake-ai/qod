package ai.starlake.quack.edge

import ai.starlake.quack.edge.adapter._
import ai.starlake.quack.edge.meta.MetadataFilterRewriter
import ai.starlake.quack.model.{
  NodeSpec,
  PoolKey,
  RoleDistribution,
  RunningNode,
  Tenant,
  TenantDbKind
}
import ai.starlake.quack.ondemand.PoolSupervisor
import ai.starlake.quack.ondemand.runtime.QuackBackend
import ai.starlake.quack.ondemand.state.InMemoryControlPlaneStore
import ai.starlake.quack.ondemand.telemetry.{
  EventJournal,
  StatementEvent,
  StatementQuery,
  StatementTask
}
import ai.starlake.quack.ondemand.telemetry.testkit.RecordingTelemetryStore
import ai.starlake.quack.split.*
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.apache.arrow.vector.ipc.ArrowReader
import org.apache.arrow.vector.types.pojo.Schema
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import java.util.concurrent.ConcurrentLinkedQueue
import scala.collection.concurrent.TrieMap
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** A statement the decision splits, on the router's live path (plan E): answered by the run's
  * combine, rerun on the picked node as written, or run there with the run's reason; recorded and
  * taught accordingly, and killable while it runs. A statement the decision is asked of holds its
  * slot on its node from the pick (decision 24).
  */
class FlightSqlRouterSplitRunSpec extends AnyFlatSpec with Matchers {

  private val poolKey: PoolKey = PoolKey("acme", "acme_default", "sales")
  private val Sql              = "SELECT k, sum(v) AS s FROM t GROUP BY k"
  private val Combine          = "SELECT * FROM qod_combined"

  private val Plan = ScanPlan(
    WriterSpec(Sql, Some(7L), 2, "reaggregate", Nil, Nil),
    TableFacts(0, "lake", "main", "t", "ducklake", Nil, Nil, Nil, Nil),
    CutChoice(
      CatalogColumn(1, "k", "int64"),
      SplitType.of("int64").get,
      Nil,
      Vector(Bound(BigDecimal(5), "5")),
      1.0,
      "test"
    ),
    Vector(1L << 30, 1L << 30),
    0L
  )
  private val Decision = SplitDecision(
    SplitDecision.Split,
    SplitDecision.WouldSplit,
    Some("default_rate"),
    Some(2L << 30),
    Some(Plan),
    pipelineBreaker = true
  )
  private val Record = SplitRecord(
    2,
    List(
      StatementTask("n1", StatementTask.Fragment, 40L, StatementTask.Ok),
      StatementTask("n2", StatementTask.Fragment, 60L, StatementTask.Failed)
    )
  )

  private class StubDecisions(answer: Option[SplitDecision]) extends SplitDecisions {
    val learned = new ConcurrentLinkedQueue[(Option[String], String, SplitDecision)]()
    val asked   = new ConcurrentLinkedQueue[SplitRequest]()
    def wants(key: PoolKey): Boolean                             = true
    def decide(request: SplitRequest): IO[Option[SplitDecision]] =
      IO(asked.add(request)).as(answer)
    def learn(
        key: PoolKey,
        shape: Option[String],
        status: String,
        durationMs: Long,
        decision: SplitDecision
    ): Unit = learned.add((shape, status, decision)): Unit
  }

  /** A run that sends `Combine` and answers with it, or answers `result`. */
  private final class StubRunner(
      result: SplitRunRequest => IO[SplitRunResult[Nothing]],
      combines: Boolean = false
  ) extends SplitRunning {
    val requests = new ConcurrentLinkedQueue[SplitRunRequest]()
    def run[A](
        request: SplitRunRequest,
        combine: (RunningNode, String) => IO[NodeOutcome[A]]
    ): IO[SplitRunResult[A]] =
      IO(requests.add(request)) *> {
        if combines then
          combine(request.preferred, Combine).map {
            case NodeOutcome.Ok(value, latency, close) =>
              SplitRunResult.Answered(value, close, request.preferred, latency, Record)
            case _ => SplitRunResult.Rerun(SplitRun.TaskFailed, Record)
          }
        else result(request)
      }
  }

  private def buildSupervisor(tracker: NodeLoadTracker, nodes: Int): PoolSupervisor = {
    val backend = new QuackBackend {
      def allowsLocalFiles = true

      private val n          = TrieMap.empty[String, RunningNode]
      def start(s: NodeSpec) = IO {
        val r = RunningNode(
          s.nodeId,
          s.poolKey,
          s.role,
          "127.0.0.1",
          21500 + n.size,
          "tok",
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
    }
    // The router's tracker: the pick reads the loads the router's slots write.
    val sup = new PoolSupervisor(backend, tracker, new InMemoryControlPlaneStore())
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
    sup.createPool(poolKey, RoleDistribution(0, 0, nodes)).unsafeRunSync()
    sup
  }

  private final case class Setup(
      router: FlightSqlRouter,
      journal: EventJournal,
      store: RecordingTelemetryStore,
      sup: PoolSupervisor,
      sent: ConcurrentLinkedQueue[String],
      tracker: NodeLoadTracker
  )

  private def setup(
      decisions: SplitDecisions,
      runner: SplitRunning,
      nodes: Int = 1,
      answer: () => QuackResponse = () => TestArrow.okResponse()
  ): Setup = {
    val tracker = new NodeLoadTracker
    val sup     = buildSupervisor(tracker, nodes)
    val store   = new RecordingTelemetryStore
    val journal = new EventJournal(store)
    val sent    = new ConcurrentLinkedQueue[String]()
    val client  = new QuackHttpClient(TestArrow.sharedAllocator) {
      override def query(
          endpoint: String,
          token: String,
          sql: String,
          session: Option[String],
          authorize: () => String
      ) = IO(sent.add(sql)) *> IO.pure(answer())
    }
    val adapter =
      new QuackHttpAdapter(client, tracker, ai.starlake.quack.edge.authz.NodeKeys.ephemeral())
    val router = new FlightSqlRouter(
      sup,
      new SessionRegistry,
      tracker,
      adapter,
      journal = journal,
      metadataFilterRewriter = new MetadataFilterRewriter(enabled = true),
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled,
      splitDecisions = decisions,
      splitRunner = runner
    )
    Setup(router, journal, store, sup, sent, tracker)
  }

  private def onlyRow(s: Setup): StatementEvent = {
    s.journal.drainNow()
    val rows = s.store.searchStatements(StatementQuery())
    rows should have size 1
    rows.head.event
  }

  "FlightSqlRouter's split run" should
    "answer a split statement with the run's combine, recorded as a split scan" in {
      val decisions = new StubDecisions(Some(Decision))
      val runner    = new StubRunner(_ => IO.never, combines = true)
      val s         = setup(decisions, runner)
      val routed    = s.router.execute("run-1", "alice", poolKey, Sql).unsafeRunSync()
      routed.isRight shouldBe true
      s.sent.asScala.toList shouldBe List(Combine)
      s.router.registry.list() should have size 1
      routed.toOption.get.close()
      s.router.registry.list() shouldBe empty
      val e = onlyRow(s)
      e.status shouldBe "ok"
      e.runMode shouldBe SplitRun.RunMode
      e.fragments shouldBe Some(2)
      e.tasks shouldBe Record.tasks
      e.computeMs shouldBe Some(100L)
      e.splitReason shouldBe None
      e.bytesRead shouldBe Some(2L << 30)
      e.nodeId shouldBe routed.toOption.get.nodeId
      decisions.learned shouldBe empty
    }

  it should "rerun the statement as written on the picked node after a run that ended before its first byte" in {
    val decisions = new StubDecisions(Some(Decision))
    val runner    = new StubRunner(_ => IO.pure(SplitRunResult.Rerun(SplitRun.TaskFailed, Record)))
    val s         = setup(decisions, runner)
    s.router.execute("run-2", "alice", poolKey, Sql).unsafeRunSync().isRight shouldBe true
    s.sent.asScala.toList should have size 1
    s.sent.asScala.head should include(Sql)
    s.sent.asScala.head should not include Combine
    val e = onlyRow(s)
    e.status shouldBe "ok"
    e.runMode shouldBe SplitRun.RerunMode
    e.splitReason shouldBe Some(SplitRun.TaskFailed)
    e.fragments shouldBe Some(2)
    e.tasks shouldBe Record.tasks
    e.computeMs shouldBe Some(100L + e.durationMs)
    decisions.learned.asScala.toList.map(l => (l._2, l._3.reason)) shouldBe
      List(("ok", SplitRun.TaskFailed))
  }

  it should "run the statement on the picked node with the run's reason when no fragment launched" in {
    val decisions = new StubDecisions(Some(Decision))
    val runner    = new StubRunner(_ => IO.pure(SplitRunResult.NotStarted(SplitDecider.NodesBusy)))
    val s         = setup(decisions, runner)
    s.router.execute("run-3", "alice", poolKey, Sql).unsafeRunSync().isRight shouldBe true
    val e = onlyRow(s)
    e.runMode shouldBe "one_node"
    e.splitReason shouldBe Some(SplitDecider.NodesBusy)
    e.tasks shouldBe Nil
    e.computeMs shouldBe None
  }

  it should "run on one node under the decision's own reason when no runner is wired" in {
    val s = setup(new StubDecisions(Some(Decision)), SplitRunning.Off)
    s.router.execute("run-4", "alice", poolKey, Sql).unsafeRunSync().isRight shouldBe true
    val e = onlyRow(s)
    e.runMode shouldBe "one_node"
    e.splitReason shouldBe Some(SplitDecision.WouldSplit)
  }

  it should "hand the run the caller, the pool's USE, the statement's shape and the decision" in {
    val runner = new StubRunner(_ => IO.pure(SplitRunResult.NotStarted(SplitDecider.NodesBusy)))
    val s      = setup(new StubDecisions(Some(Decision)), runner)
    s.router.execute("run-5", "alice", poolKey, Sql).unsafeRunSync().isRight shouldBe true
    val r = runner.requests.asScala.toList match
      case List(one) => one
      case other     => fail(s"asked ${other.size} times")
    r.user shouldBe "alice"
    r.principal.system shouldBe false
    r.poolKey shouldBe poolKey
    r.preferred.poolKey shouldBe poolKey
    r.use shouldBe s.sup.get(poolKey).flatMap(FlightSqlRouter.usePath).map(p => s"USE $p")
    r.shape shouldBe ShapeFingerprint.of(Sql)
    r.decision shouldBe Decision
    r.plan shouldBe Plan
    r.guard("SELECT 1") shouldBe None
    r.slot.nodeId shouldBe r.preferred.nodeId
    // Given back by the send that answered the statement on its node, the run having not started.
    r.slot.open shouldBe false
  }

  it should "stop the run when the statement is killed, and answer it killed" in {
    val runner   = new StubRunner(r => r.killed.as(SplitRunResult.Killed(Record)))
    val s        = setup(new StubDecisions(Some(Decision)), runner)
    val fiber    = s.router.execute("run-6", "alice", poolKey, Sql).start.unsafeRunSync()
    val deadline = System.nanoTime() + 5_000_000_000L
    // The run's own entry, not the one the statement held while it was decided.
    while runner.requests.isEmpty && System.nanoTime() < deadline do Thread.sleep(10)
    val running = s.router.registry.list()
    running should have size 1
    s.router.registry.kill(running.head.id).isDefined shouldBe true
    fiber.joinWithNever.unsafeRunSync() shouldBe
      Left(RouterFailure.AccessDenied(FlightSqlRouter.KilledReason))
    s.sent.isEmpty shouldBe true
    val e = onlyRow(s)
    e.status shouldBe "permanent"
    e.runMode shouldBe SplitRun.RunMode
    val id = s.sup.snapshot(poolKey).get.nodes.head.nodeId
    s.tracker.snapshot(id).inFlight shouldBe 0
  }

  it should "hold the statement's slot on its node from the pick, so a statement picked while it is decided goes to another" in {
    val gate      = cats.effect.Deferred.unsafe[IO, Unit]
    val decisions = new StubDecisions(None) {
      override def decide(request: SplitRequest): IO[Option[SplitDecision]] =
        IO.defer {
          asked.add(request)
          if asked.size == 1 then gate.get.as(Option.empty[SplitDecision])
          else IO.pure(Option.empty[SplitDecision])
        }
    }
    val s        = setup(decisions, SplitRunning.Off, nodes = 2)
    val first    = s.router.execute("slot-1", "alice", poolKey, Sql).start.unsafeRunSync()
    val deadline = System.nanoTime() + 5_000_000_000L
    while decisions.asked.isEmpty && System.nanoTime() < deadline do Thread.sleep(10)
    val picked = decisions.asked.peek().node.nodeId
    // The decision reads the pick's snapshot, taken before the slot: its node counts idle there.
    decisions.asked.peek().snapshot.loadOf(picked).idle shouldBe true
    s.tracker.snapshot(picked).inFlight shouldBe 1
    val second = s.router.execute("slot-2", "alice", poolKey, Sql).unsafeRunSync().toOption.get
    second.nodeId should not be picked
    second.close()
    gate.complete(()).unsafeRunSync()
    val answered = first.joinWithNever.unsafeRunSync().toOption.get
    answered.nodeId shouldBe picked
    answered.close()
    val ids = s.sup.snapshot(poolKey).get.nodes.map(_.nodeId)
    ids.map(id => s.tracker.snapshot(id).inFlight) shouldBe List(0, 0)
    ids.map(id => s.tracker.snapshot(id).totalServed).sum shouldBe 2L
  }

  it should "list the statement while it is decided, and end it there as killed when an admin kills it" in {
    val gate      = cats.effect.Deferred.unsafe[IO, Unit]
    val decisions = new StubDecisions(Some(Decision)) {
      override def decide(request: SplitRequest): IO[Option[SplitDecision]] =
        IO(asked.add(request)) *> gate.get.as(Some(Decision))
    }
    val runner   = new StubRunner(_ => IO.never, combines = true)
    val s        = setup(decisions, runner)
    val fiber    = s.router.execute("decide-1", "alice", poolKey, Sql).start.unsafeRunSync()
    val deadline = System.nanoTime() + 5_000_000_000L
    while decisions.asked.isEmpty && System.nanoTime() < deadline do Thread.sleep(10)
    val deciding = s.router.registry.list()
    deciding should have size 1
    deciding.head.user shouldBe "alice"
    s.router.registry.kill(deciding.head.id).isDefined shouldBe true
    fiber.joinWithNever.unsafeRunSync() shouldBe
      Left(RouterFailure.AccessDenied(FlightSqlRouter.KilledReason))
    runner.requests.isEmpty shouldBe true
    s.sent.isEmpty shouldBe true
    s.router.registry.list() shouldBe empty
    val e = onlyRow(s)
    e.status shouldBe "permanent"
    e.error shouldBe Some(FlightSqlRouter.KilledReason)
    val id = s.sup.snapshot(poolKey).get.nodes.head.nodeId
    s.tracker.snapshot(id).inFlight shouldBe 0
    gate.complete(()).unsafeRunSync()
  }

  it should "give the slot back when the decision fails or the statement is cancelled while decided, and book a combine's answer on it once" in {
    def load(s: Setup): (Int, Long) = {
      val id = s.sup.snapshot(poolKey).get.nodes.head.nodeId
      (s.tracker.snapshot(id).inFlight, s.tracker.snapshot(id).totalServed)
    }
    val failing = setup(
      new StubDecisions(None) {
        override def decide(request: SplitRequest): IO[Option[SplitDecision]] =
          IO.raiseError(new RuntimeException("planning failed"))
      },
      SplitRunning.Off
    )
    failing.router.execute("slot-3", "alice", poolKey, Sql).unsafeRunSync().toOption.get.close()
    load(failing) shouldBe ((0, 1L))
    val hanging = setup(
      new StubDecisions(None) {
        override def decide(request: SplitRequest): IO[Option[SplitDecision]] = IO.never
      },
      SplitRunning.Off
    )
    hanging.router
      .execute("slot-4", "alice", poolKey, Sql)
      .timeoutTo(200.millis, IO.pure(Left(RouterFailure.Internal("cancelled"))))
      .unsafeRunSync()
    load(hanging) shouldBe ((0, 0L))
    hanging.sent.isEmpty shouldBe true
    val combined =
      setup(new StubDecisions(Some(Decision)), new StubRunner(_ => IO.never, combines = true))
    combined.router.execute("slot-5", "alice", poolKey, Sql).unsafeRunSync().toOption.get.close()
    load(combined) shouldBe ((0, 1L))
  }

  /** A reader whose first batch fails as a node's error does past the first byte, quoting
    * `message`.
    */
  private def failingReader(message: String): ArrowReader =
    new ArrowReader(TestArrow.sharedAllocator) {
      override def loadNextBatch(): Boolean          = throw QuackWireError.Permanent(message)
      override def bytesRead(): Long                 = 0L
      override protected def closeReadSource(): Unit = ()
      override protected def readSchema(): Schema    = new Schema(java.util.List.of())
    }

  it should "withhold DuckDB's excerpt of the run combine from an error past its first byte, whoever the caller" in {
    val message =
      "Invalid Input Error: overflow\nLINE 1: SELECT * FROM qod_combined\n                      ^"
    val s = setup(
      new StubDecisions(Some(Decision)),
      new StubRunner(_ => IO.never, combines = true),
      answer = () => QuackResponse.Ok(failingReader(message), 1L, () => ())
    )
    // alice holds no policy: a statement of her own keeps its excerpt; the combine's text is the writer's.
    val routed = s.router.execute("excerpt-1", "alice", poolKey, Sql).unsafeRunSync().toOption.get
    val thrown = intercept[QuackWireError.Permanent](routed.rows.loadNextBatch())
    thrown.getMessage shouldBe "Invalid Input Error: overflow"
    routed.close()
  }
}
