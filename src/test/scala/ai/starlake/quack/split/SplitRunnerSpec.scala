package ai.starlake.quack.split

import ai.starlake.quack.SplitConfig
import ai.starlake.quack.edge.adapter.{NodeHold, NodeLoadTracker, NodeOutcome, SystemAnswer}
import ai.starlake.quack.edge.authz.NodePrincipal
import ai.starlake.quack.model.{PoolKey, Role, RunningNode}
import ai.starlake.quack.observability.metrics.SplitInstruments
import ai.starlake.quack.ondemand.state.InMemorySplitPinStore
import ai.starlake.quack.ondemand.telemetry.StatementTask
import ai.starlake.quack.route.PoolSnapshot
import ch.qos.logback.classic.Logger as LogbackLogger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import cats.effect.{Deferred, IO}
import cats.effect.unsafe.implicits.global
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.slf4j.LoggerFactory

import java.time.Instant
import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** [[SplitRunner]] over fake nodes: what it claims, calls and sends, how every end gives back the
  * nodes, the caller, the pin and the partial tables, and what each end records and teaches.
  */
class SplitRunnerSpec extends AnyFlatSpec with Matchers:

  private val Key   = PoolKey("acme", "acme_lake", "bi")
  private val Sql   = "SELECT k, sum(v) AS s FROM t GROUP BY k"
  private val RunId = "0123456789abcdef0123456789abcdef"
  private val Alice = NodePrincipal("u-1", "alice", Some("acme"), superuser = false, system = false)

  private def node(i: Int, role: Role = Role.Dual): RunningNode =
    RunningNode(s"n$i", Key, role, "127.0.0.1", 21900 + i, "tok", None, None, Instant.EPOCH)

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
    Vector(3L << 30, 3L << 30),
    smallTableBytes = 64L
  )
  private val Decision = SplitDecision(
    SplitDecision.Split,
    SplitDecision.WouldSplit,
    Some("default_rate"),
    Some(4L << 30),
    Some(Plan),
    pipelineBreaker = true
  )

  /** The writer's answer for two fragments, with the cap's check. */
  private val Written =
    s"""{"v":${WriterSpec.Version},"fragments":["F0","F1"],"combine":"COMBINE","create":["C0","C1"],""" +
      """"load":["L0","L1"],"drop":["D0","D1"],"over":"OVER"}"""

  /** The writer's answer for `n` fragments, with the cap's check when `over`. */
  private def writtenFor(n: Int, over: Boolean = true): String =
    def names(p: String) = (0 until n).map(i => "\"" + p + i + "\"").mkString("[", ",", "]")
    s"""{"v":${WriterSpec.Version},"fragments":${names("F")},"combine":"COMBINE",""" +
      s""""create":${names("C")},"load":${names("L")},"drop":${names("D")}""" +
      (if over then ""","over":"OVER"}""" else "}")

  /** [[Plan]] cut in `n` fragments, combined by `combine`. */
  private def planFor(n: Int, combine: String = WriterSpec.Reaggregate): ScanPlan =
    Plan.copy(
      spec = Plan.spec.copy(fragments = n, combine = combine),
      fragmentBytes = Vector.fill(n)(3L << 30)
    )

  private final class Nodes(
      val tracker: NodeLoadTracker,
      writer: IO[SystemAnswer],
      over: IO[SystemAnswer],
      transfers: Map[Int, IO[TransferResult]],
      dropHook: String => IO[Unit] = _ => IO.unit,
      claimThrows: Set[String] = Set.empty,
      dropAnswers: Map[String, IO[SystemAnswer]] = Map.empty
  ) extends SplitNodes:
    val systemSql = new ConcurrentLinkedQueue[(String, String)]()
    val uses      = new ConcurrentLinkedQueue[(String, Option[String])]()
    val bounds    = new ConcurrentLinkedQueue[(String, FiniteDuration)]()
    val moved     = new ConcurrentLinkedQueue[Transfer]()
    def claim(nodeId: String): Option[NodeHold] =
      if claimThrows(nodeId) then throw new IllegalStateException("secret_claim_text")
      else tracker.tryClaimIdle(nodeId)
    def system(
        node: RunningNode,
        use: Option[String],
        sql: String,
        within: FiniteDuration
    ): IO[SystemAnswer] =
      IO {
        systemSql.add(node.nodeId -> sql); uses.add(node.nodeId -> use); bounds.add(sql -> within)
      } *>
        (if sql.startsWith("D") then
           dropHook(sql) *> dropAnswers.getOrElse(sql, IO.pure(SystemAnswer.Answered(None)))
         else if sql.startsWith("FROM system.main.qod_split_write(") then writer
         else if sql == "OVER" then over
         else IO.pure(SystemAnswer.Answered(None)))
    def transfer(t: Transfer): IO[TransferResult] =
      IO(moved.add(t)) *> transfers.getOrElse(t.stream.last.asDigit, IO.pure(TransferResult.Moved))
    def drops: List[String] = systemSql.asScala.toList.map(_._2).filter(_.startsWith("D"))

  private final class Harness(
      writer: IO[SystemAnswer] = IO.pure(SystemAnswer.Answered(Some(Written))),
      over: IO[SystemAnswer] = IO.pure(SystemAnswer.Answered(Some("false"))),
      transfers: Map[Int, IO[TransferResult]] = Map.empty,
      combine: IO[NodeOutcome[String]] = IO.pure(NodeOutcome.Ok("rows", 15L, () => ())),
      guard: String => Option[String] = _ => None,
      killed: IO[Unit] = IO.never,
      nodeCount: Int = 3,
      newRunId: () => String = () => RunId,
      failureLog: SplitDecider.FailureLog = SplitDecider.FailureLog.run,
      dropHook: String => IO[Unit] = _ => IO.unit,
      claimThrows: Set[String] = Set.empty,
      clock: () => Long = () => System.currentTimeMillis(),
      dropAnswers: Map[String, IO[SystemAnswer]] = Map.empty,
      cfg: SplitConfig = SplitConfig(maxPartialRows = 1000L)
  ):
    val tracker = new NodeLoadTracker
    val nodes   =
      new Nodes(tracker, writer, over, transfers, dropHook, claimThrows, dropAnswers)
    val callers     = new SplitCallers
    val pins        = new InMemorySplitPinStore()
    val stats       = new ShapeStats()
    val registry    = new SimpleMeterRegistry
    val combineSent = new ConcurrentLinkedQueue[(String, String)]()
    val guarded     = new ConcurrentLinkedQueue[String]()
    val runner      = new SplitRunner(
      cfg = cfg,
      nodes = nodes,
      callers = callers,
      pins = pins,
      feedback = new SplitFeedback(stats, SplitConfig()),
      instruments = new SplitInstruments(registry),
      clock = clock,
      newRunId = newRunId,
      failureLog = failureLog
    )
    val snapshot = PoolSnapshot(Key, (0 until nodeCount).map(node(_)).toList, Map.empty)

    /** One run, `preferred` holding the statement's slot, as the router reserves it at the pick. */
    def run(preferred: RunningNode = node(0)): SplitRunResult[String] =
      val slot = tracker.tryReserve(preferred.nodeId).getOrElse(fail("no slot"))
      runner
        .run(
          SplitRunRequest(
            Key,
            snapshot,
            preferred,
            slot,
            Alice,
            "alice",
            Some("USE lake.main"),
            Some("shape"),
            Decision,
            Plan,
            sql => { guarded.add(sql); guard(sql) },
            killed
          ),
          (n, sql) => IO(combineSent.add(n.nodeId -> sql)) *> combine
        )
        .unsafeRunSync()

    def held: Map[String, Int] =
      (0 until nodeCount).map(i => s"n$i" -> tracker.snapshot(s"n$i").held).toMap
    def allReleased: Boolean          = held.values.forall(_ == 0)
    def runs(outcome: String): Double =
      registry
        .counter(
          SplitInstruments.Runs,
          "tenant",
          "acme",
          "pool",
          "bi",
          "mode",
          "split_scan",
          "outcome",
          outcome
        )
        .count()
    def fallbacks(reason: String): Double =
      registry
        .counter(SplitInstruments.Fallbacks, "tenant", "acme", "pool", "bi", "reason", reason)
        .count()
    def dropFailures: Double =
      registry.counter(SplitInstruments.DropFailures, "tenant", "acme", "pool", "bi").count()

  "SplitRunner" should "run each fragment on its own idle node, the coordinator first, and answer the combine" in {
    val h = new Harness()
    h.run() match
      case SplitRunResult.Answered(value, close, coordinator, latency, record) =>
        value shouldBe "rows"
        coordinator.nodeId shouldBe "n0"
        latency shouldBe 15L
        h.combineSent.asScala.toList shouldBe List("n0" -> "COMBINE")
        val moved = h.nodes.moved.asScala.toList.sortBy(_.stream)
        moved.map(t =>
          (t.worker.nodeId, t.coordinator.nodeId, t.fragment, t.create, t.load, t.stream)
        ) shouldBe
          List(
            ("n0", "n0", "F0", "C0", "L0", s"p_${RunId}_0"),
            ("n1", "n0", "F1", "C1", "L1", s"p_${RunId}_1")
          )
        moved.map(_.principal).distinct shouldBe List(Alice)
        moved.map(_.use).distinct shouldBe List(Some("USE lake.main"))
        h.guarded.asScala.toList shouldBe List("F0")
        record.fragments shouldBe 2
        record.tasks.map(t => (t.node, t.mode, t.status)) shouldBe List(
          ("n0", StatementTask.Fragment, "ok"),
          ("n1", StatementTask.Fragment, "ok"),
          ("n0", StatementTask.Combine, "ok")
        )
        h.allReleased shouldBe true
        // The statement's slot on the coordinator is the router's to release, after the combine.
        h.tracker.snapshot("n0").inFlight shouldBe 1
        h.pins.runIds shouldBe empty
        h.callers.busy("acme", "alice") shouldBe true
        h.nodes.drops shouldBe empty
        close()
        // The caller at once, so its next statement does not find it busy; the drops follow.
        h.callers.busy("acme", "alice") shouldBe false
        eventually(h.nodes.drops.sorted shouldBe List("D0", "D1"))
        h.runs("completed") shouldBe 1.0
      case other => fail(s"not answered: $other")
  }

  it should "send the writer the run's id and the partial-row cap, after the pool's USE, as the system principal's call" in {
    val h = new Harness()
    h.run()
    val (onNode, call) = h.nodes.systemSql.asScala.head
    onNode shouldBe "n0"
    call should include(s""""run":"$RunId"""")
    call should include(""""cap":1000""")
    // The writer binds the caller's statement, so it runs on the session's path; the partial-row
    // check names the run's tables in full.
    val uses = h.nodes.uses.asScala.toList
    uses.head shouldBe ("n0" -> Some("USE lake.main"))
    uses.tail.map(_._2).distinct shouldBe List(None)
  }

  it should "stop at the writer's call when the statement is killed" in {
    val h = new Harness(writer = IO.never, killed = IO.sleep(50.millis))
    h.run() shouldBe SplitRunResult.Killed(SplitRecord(0, Nil))
    h.nodes.moved.isEmpty shouldBe true
    h.nodes.drops shouldBe empty
    h.pins.runIds shouldBe empty
    h.allReleased shouldBe true
    h.callers.busy("acme", "alice") shouldBe false
  }

  it should "run on one node when the router's pick runs anything besides the statement's own slot" in {
    val h = new Harness()
    h.tracker.onStart("n0")
    h.run() shouldBe SplitRunResult.NotStarted(SplitDecider.NodesBusy)
    h.allReleased shouldBe true
    h.callers.busy("acme", "alice") shouldBe false
    h.nodes.systemSql.isEmpty shouldBe true
    val held = new Harness()
    val hold = held.tracker.tryHold("n0").getOrElse(fail("refused"))
    held.run() shouldBe SplitRunResult.NotStarted(SplitDecider.NodesBusy)
    hold.release()
    held.allReleased shouldBe true
  }

  it should "start nothing for a caller already running one, or with fewer idle nodes than fragments" in {
    val busy = new Harness()
    busy.callers.acquire("acme", "alice") shouldBe true
    busy.run() shouldBe SplitRunResult.NotStarted(SplitDecider.CallerBusy)
    busy.allReleased shouldBe true
    val few = new Harness(nodeCount = 2)
    few.tracker.onStart("n1")
    few.run() shouldBe SplitRunResult.NotStarted(SplitDecider.NodesBusy)
    few.allReleased shouldBe true
    few.callers.busy("acme", "alice") shouldBe false
    few.nodes.systemSql.isEmpty shouldBe true
    few.fallbacks("nodes_busy") shouldBe 1.0
    few.stats.coolingDown(Key, "shape") shouldBe false
  }

  it should "start nothing when the writer refuses, counting the member it names and cooling the shape" in {
    val h = new Harness(writer =
      IO.pure(SystemAnswer.Refused("Invalid Input Error: QoD: qod_split_write: combine: no"))
    )
    h.run() shouldBe SplitRunResult.NotStarted(SplitDecider.PlanRefused)
    h.registry
      .counter(SplitInstruments.WriterRefusals, "tenant", "acme", "pool", "bi", "member", "combine")
      .count() shouldBe 1.0
    h.stats.coolingDown(Key, "shape") shouldBe true
    h.allReleased shouldBe true
    h.callers.busy("acme", "alice") shouldBe false
    h.nodes.moved.isEmpty shouldBe true
    new Harness(writer = IO.pure(SystemAnswer.Answered(Some("""{"v":2}""")))).run() shouldBe
      SplitRunResult.NotStarted(SplitDecider.PlanRefused)
    new Harness(writer = IO.pure(SystemAnswer.TimedOut)).run() shouldBe
      SplitRunResult.NotStarted(SplitDecider.Timeout)
    new Harness(writer = IO.pure(SystemAnswer.Failed)).run() shouldBe
      SplitRunResult.NotStarted(SplitDecider.PlanFailed)
  }

  it should "launch nothing when the gateway refuses the first fragment, and cool nothing down" in {
    val h = new Harness(guard = _ => Some(SplitRun.TimeTravelRefused))
    h.run() shouldBe SplitRunResult.NotStarted(SplitRun.TimeTravelRefused)
    h.nodes.moved.isEmpty shouldBe true
    h.pins.runIds shouldBe empty
    h.stats.coolingDown(Key, "shape") shouldBe false
    h.allReleased shouldBe true
  }

  it should "rerun when a fragment fails, cancelling the others and dropping every partial" in {
    val h = new Harness(transfers =
      Map(0 -> IO.sleep(50.millis).as(TransferResult.Failed), 1 -> IO.never)
    )
    h.run() match
      case SplitRunResult.Rerun(reason, record) =>
        reason shouldBe SplitRun.TaskFailed
        record.tasks.map(t => (t.node, t.status)).toSet shouldBe Set(
          "n0" -> "failed",
          "n1" -> "cancelled"
        )
      case other => fail(s"not a rerun: $other")
    h.nodes.drops.sorted shouldBe List("D0", "D1")
    h.combineSent.isEmpty shouldBe true
    h.pins.runIds shouldBe empty
    h.allReleased shouldBe true
    h.callers.busy("acme", "alice") shouldBe false
    h.stats.coolingDown(Key, "shape") shouldBe true
    h.runs("rerun") shouldBe 1.0
    h.fallbacks("task_failed") shouldBe 1.0
  }

  it should "rerun on a refused task without cooling the shape down" in {
    val h = new Harness(transfers = Map(1 -> IO.pure(TransferResult.Refused)))
    h.run().asInstanceOf[SplitRunResult.Rerun].reason shouldBe SplitRun.TaskRefused
    h.stats.coolingDown(Key, "shape") shouldBe false
  }

  it should "rerun past the partial-row cap or a combine that fails, sending no combine for the first" in {
    val cap = new Harness(over = IO.pure(SystemAnswer.Answered(Some("true"))))
    cap.run().asInstanceOf[SplitRunResult.Rerun].reason shouldBe SplitRun.TooManyGroups
    cap.combineSent.isEmpty shouldBe true
    cap.stats.coolingDown(Key, "shape") shouldBe true
    val combine = new Harness(combine = IO.pure(NodeOutcome.Permanent("Binder Error: x", 3L)))
    combine.run() match
      case SplitRunResult.Rerun(reason, record) =>
        reason shouldBe SplitRun.TaskFailed
        record.tasks.last.mode shouldBe StatementTask.Combine
        record.tasks.last.status shouldBe "failed"
      case other => fail(s"not a rerun: $other")
    combine.nodes.drops.sorted shouldBe List("D0", "D1")
    combine.callers.busy("acme", "alice") shouldBe false
  }

  it should "stop every task when the statement is killed" in {
    val h = new Harness(transfers = Map(0 -> IO.never, 1 -> IO.never), killed = IO.sleep(50.millis))
    h.run() shouldBe a[SplitRunResult.Killed]
    h.nodes.drops.sorted shouldBe List("D0", "D1")
    h.allReleased shouldBe true
    h.callers.busy("acme", "alice") shouldBe false
    h.pins.runIds shouldBe empty
    h.stats.coolingDown(Key, "shape") shouldBe false
  }

  it should "stop at the cap's check when the statement is killed there, sending no combine" in {
    val checking = Deferred.unsafe[IO, Unit]
    val answer   = Deferred.unsafe[IO, SystemAnswer]
    val kill     = Deferred.unsafe[IO, Unit]
    val h        = new Harness(over = checking.complete(()) *> answer.get)
    val result   = (for
      fiber <- h.runner
        .run[String](
          request(h, killed = kill.get),
          (n, sql) =>
            IO(h.combineSent.add(n.nodeId -> sql)).as(NodeOutcome.Ok("rows", 1L, () => ()))
        )
        .start
      _ <- checking.get
      _ <- kill.complete(())
      // Only a run that waits for the check past the kill needs its answer: it then goes on to
      // the combine.
      r <- fiber.joinWithNever.timeoutTo(
        2.seconds,
        answer.complete(SystemAnswer.Answered(Some("false"))) *> fiber.joinWithNever
      )
    yield r).unsafeRunSync()
    result match
      case SplitRunResult.Killed(record) =>
        record.fragments shouldBe 2
        record.tasks.map(t => (t.node, t.mode, t.status)) shouldBe List(
          ("n0", StatementTask.Fragment, "ok"),
          ("n1", StatementTask.Fragment, "ok")
        )
      case other => fail(s"not killed: $other")
    h.combineSent.isEmpty shouldBe true
    h.nodes.drops.sorted shouldBe List("D0", "D1")
    h.callers.busy("acme", "alice") shouldBe false
    h.allReleased shouldBe true
    h.pins.runIds shouldBe empty
  }

  it should "give everything back when the caller cancels" in {
    val h       = new Harness(transfers = Map(0 -> IO.never, 1 -> IO.never))
    val slot    = h.tracker.tryReserve("n0").getOrElse(fail("no slot"))
    val request = SplitRunRequest(
      Key,
      h.snapshot,
      node(0),
      slot,
      Alice,
      "alice",
      None,
      Some("shape"),
      Decision,
      Plan,
      _ => None,
      IO.never
    )
    h.runner
      .run(request, (_, _) => IO.pure(NodeOutcome.Ok("rows", 1L, () => ())))
      .timeoutTo(100.millis, IO.pure(SplitRunResult.NotStarted("cancelled")))
      .unsafeRunSync()
    h.nodes.drops.sorted shouldBe List("D0", "D1")
    h.allReleased shouldBe true
    h.callers.busy("acme", "alice") shouldBe false
    h.pins.runIds shouldBe empty
  }

  it should "pin the snapshot while the fragments run" in {
    val gate  = Deferred.unsafe[IO, Unit]
    val h     = new Harness(transfers = Map(0 -> gate.get.as(TransferResult.Moved)))
    val fiber = h.runner
      .run(
        SplitRunRequest(
          Key,
          h.snapshot,
          node(0),
          h.tracker.tryReserve("n0").getOrElse(fail("no slot")),
          Alice,
          "alice",
          None,
          None,
          Decision,
          Plan,
          _ => None,
          IO.never
        ),
        (_, _) => IO.pure(NodeOutcome.Ok("rows", 1L, () => ()))
      )
      .start
      .unsafeRunSync()
    eventually(h.pins.floor("acme", "acme_lake") shouldBe Some(7L))
    gate.complete(()).unsafeRunSync()
    fiber.joinWithNever.unsafeRunSync()
    h.pins.runIds shouldBe empty
  }

  /** A logback logger of its own, recording what it logs. */
  private def recording(name: String): (org.slf4j.Logger, ListAppender[ILoggingEvent]) =
    val logger   = LoggerFactory.getLogger(name).asInstanceOf[LogbackLogger]
    val appender = new ListAppender[ILoggingEvent]
    appender.start()
    logger.addAppender(appender)
    logger.setAdditive(false)
    (logger, appender)

  it should "log a failure it did not expect without its message, never fail, and give everything back" in {
    val (log, out) = recording("test.split.runner.failures")
    def failures   =
      new SplitDecider.FailureLog(log, () => System.currentTimeMillis(), 60000L, "split run", "x")
    // A fragment's move that throws: the run reruns, logged under step fragment.
    val thrown = new Harness(
      transfers = Map(1 -> IO.raiseError(new IllegalStateException("secret_fragment_text"))),
      failureLog = failures
    )
    thrown.run() match
      case SplitRunResult.Rerun(reason, _) => reason shouldBe "task_failed"
      case other                           => fail(s"expected a rerun, got $other")
    thrown.allReleased shouldBe true
    thrown.callers.busy("acme", "alice") shouldBe false
    thrown.nodes.drops.sorted shouldBe List("D0", "D1")
    // A run id that throws before the writer: the run ends on one node, logged under step run.
    val broken = new Harness(
      newRunId = () => throw new IllegalStateException("secret_run_text"),
      failureLog = failures
    )
    broken.run() match
      case SplitRunResult.NotStarted(reason) => reason shouldBe "plan_failed"
      case other                             => fail(s"expected no run, got $other")
    broken.allReleased shouldBe true
    broken.callers.busy("acme", "alice") shouldBe false
    broken.pins.runIds shouldBe empty
    val text = out.list.asScala.map(_.getFormattedMessage).toList
    text.exists(
      _.startsWith("split run: fragment failed with java.lang.IllegalStateException")
    ) shouldBe true
    text.exists(
      _.startsWith("split run: run failed with java.lang.IllegalStateException")
    ) shouldBe true
    text.foreach { t =>
      t should not include "secret_fragment_text"
      t should not include "secret_run_text"
    }
  }

  private def request(
      h: Harness,
      killed: IO[Unit] = IO.never,
      plan: ScanPlan = Plan
  ): SplitRunRequest =
    SplitRunRequest(
      Key,
      h.snapshot,
      node(0),
      h.tracker.tryReserve("n0").getOrElse(fail("no slot")),
      Alice,
      "alice",
      None,
      Some("shape"),
      Decision,
      plan,
      _ => None,
      killed
    )

  it should "send every drop when the caller cancels while one is still running" in {
    val entered = Deferred.unsafe[IO, Unit]
    val gate    = Deferred.unsafe[IO, Unit]
    val h       = new Harness(
      transfers = Map(0 -> IO.never, 1 -> IO.never),
      dropHook = sql => if sql == "D0" then entered.complete(()) *> gate.get else IO.unit
    )
    (for
      fiber <- h.runner
        .run[String](request(h, killed = IO.sleep(50.millis)), (_, _) => IO.never)
        .start
      _      <- entered.get
      cancel <- fiber.cancel.start
      _      <- IO.sleep(100.millis)
      _      <- gate.complete(())
      _      <- cancel.join
    yield ()).unsafeRunSync()
    h.nodes.drops.sorted shouldBe List("D0", "D1")
    h.allReleased shouldBe true
    h.callers.busy("acme", "alice") shouldBe false
  }

  it should "end a guard's arbitrary refusal as task_refused, in history and as the fallback label" in {
    val h = new Harness(guard = _ => Some("secret guard text"))
    h.run() shouldBe SplitRunResult.NotStarted(SplitRun.TaskRefused)
    h.fallbacks("task_refused") shouldBe 1.0
    h.allReleased shouldBe true
  }

  it should "rerun with the fragments' rows when the cap's check raises after launch" in {
    val h = new Harness(over = IO.raiseError(new IllegalStateException("secret_over_text")))
    h.run() match
      case SplitRunResult.Rerun(reason, record) =>
        reason shouldBe SplitRun.TaskFailed
        record.tasks.map(_.mode).distinct shouldBe List(StatementTask.Fragment)
        record.tasks.size shouldBe 2
      case other => fail(s"not a rerun: $other")
    h.runs("rerun") shouldBe 1.0
    h.nodes.drops.sorted shouldBe List("D0", "D1")
    h.allReleased shouldBe true
    h.callers.busy("acme", "alice") shouldBe false
    h.pins.runIds shouldBe empty
  }

  it should "start nothing, and give back what it took, when a claim throws" in {
    val h = new Harness(claimThrows = Set("n1"))
    h.run() shouldBe SplitRunResult.NotStarted(SplitDecider.PlanFailed)
    h.allReleased shouldBe true
    h.callers.busy("acme", "alice") shouldBe false
    h.nodes.systemSql.isEmpty shouldBe true
  }

  it should "run the door's close once" in {
    val closes = new java.util.concurrent.atomic.AtomicInteger(0)
    val h      = new Harness(combine =
      IO.pure(NodeOutcome.Ok("rows", 1L, () => { closes.incrementAndGet(); () }))
    )
    h.run() match
      case SplitRunResult.Answered(_, close, _, _, _) =>
        close()
        close()
      case other => fail(s"not answered: $other")
    closes.get shouldBe 1
  }

  it should "close a combine's answer that arrives after a kill, record its task, and count or teach nothing" in {
    val entered = Deferred.unsafe[IO, Unit]
    // Completed by the kill itself, as its last step: the race has its winner once this is seen.
    val killSeen = Deferred.unsafe[IO, Unit]
    val answer   = Deferred.unsafe[IO, Unit]
    val closes   = new java.util.concurrent.atomic.AtomicInteger(0)
    val h        = new Harness()
    val result   = (for
      fiber <- h.runner
        .run[String](
          // Every earlier race of the run cancels this at `entered.get`: only the combine's
          // race sees the kill.
          request(h, killed = entered.get *> killSeen.complete(()).void),
          // The door's call once its send went out: the node's answer cannot be cancelled away.
          (n, sql) =>
            IO.uncancelable(_ =>
              IO(h.combineSent.add(n.nodeId -> sql)) *> entered.complete(()) *> answer.get.as(
                NodeOutcome.Ok("rows", 4L, () => { closes.incrementAndGet(); () })
              )
            )
        )
        .start
      _ <- killSeen.get
      _ <- answer.complete(())
      r <- fiber.joinWithNever
    yield r).unsafeRunSync()
    result match
      case SplitRunResult.Killed(record) =>
        record.tasks.map(t => (t.node, t.mode, t.status)) shouldBe List(
          ("n0", StatementTask.Fragment, "ok"),
          ("n1", StatementTask.Fragment, "ok"),
          ("n0", StatementTask.Combine, "ok")
        )
      case other => fail(s"not killed: $other")
    closes.get shouldBe 1
    h.combineSent.asScala.toList shouldBe List("n0" -> "COMBINE")
    h.runs("completed") shouldBe 0.0
    h.registry.find(SplitInstruments.Gain).summary() shouldBe null
    h.stats.rate(Key, Some("shape"), 1.0).basis shouldBe RateBasis.Default
    h.stats.coolingDown(Key, "shape") shouldBe false
    eventually(h.nodes.drops.sorted shouldBe List("D0", "D1"))
    h.callers.busy("acme", "alice") shouldBe false
    h.allReleased shouldBe true
    h.pins.runIds shouldBe empty
  }

  it should "bound the drops and the cap's check at 10 s at least, and the writer by the plan timeout" in {
    val h = new Harness(over = IO.pure(SystemAnswer.Answered(Some("true"))))
    h.run().asInstanceOf[SplitRunResult.Rerun].reason shouldBe SplitRun.TooManyGroups
    val bounds = h.nodes.bounds.asScala.toList
    bounds
      .collect { case (sql, d) if sql.startsWith("FROM system.main.qod_split_write(") => d }
      .shouldBe(List(500.millis))
    bounds
      .collect { case (sql, d) if sql == "OVER" || sql.startsWith("D") => d }
      .distinct
      .shouldBe(List(10.seconds))
    // A plan timeout above the floor bounds them too.
    val slow = new Harness(
      over = IO.pure(SystemAnswer.Answered(Some("true"))),
      cfg = SplitConfig(maxPartialRows = 1000L, planTimeoutMs = 30000)
    )
    slow.run()
    slow.nodes.bounds.asScala.toList.map(_._2).distinct shouldBe List(30.seconds)
  }

  it should "count every drop that fails, by tenant and pool, and still send the others" in {
    val h = new Harness(
      transfers = Map(1 -> IO.pure(TransferResult.Failed)),
      dropAnswers = Map(
        "D0" -> IO.pure(SystemAnswer.TimedOut),
        "D1" -> IO.raiseError(new IllegalStateException("secret_drop_text"))
      )
    )
    h.run().asInstanceOf[SplitRunResult.Rerun].reason shouldBe SplitRun.TaskFailed
    h.nodes.drops.sorted shouldBe List("D0", "D1")
    h.registry
      .counter(SplitInstruments.DropFailures, "tenant", "acme", "pool", "bi")
      .count() shouldBe 2.0
    val refused = new Harness(
      transfers = Map(1 -> IO.pure(TransferResult.Failed)),
      dropAnswers = Map(
        "D0" -> IO.pure(SystemAnswer.Refused("Catalog Error: secret")),
        "D1" -> IO.pure(SystemAnswer.Failed)
      )
    )
    refused.run()
    refused.registry
      .counter(SplitInstruments.DropFailures, "tenant", "acme", "pool", "bi")
      .count() shouldBe 2.0
    // A drop the node answered is no failure.
    val clean = new Harness(transfers = Map(1 -> IO.pure(TransferResult.Failed)))
    clean.run()
    clean.registry.find(SplitInstruments.DropFailures).counter() shouldBe null
  }

  it should "send every drop at once, one bound covering them all, when a kill or a cancel meets a coordinator that does not answer" in {
    // Each drop meets a coordinator that takes it and does not answer: it ends at its bound, here
    // `stall`. Sent one after another, four would hold the answer for four bounds. Concurrency is
    // proved by counting the drops in flight at once, not by a clock: `maxSeen` must reach every
    // fragment. The wall-clock bound stays as a loose sanity check.
    val fragments = 4
    val stall     = 600.millis
    val drops     = (0 until fragments).map(i => s"D$i").toList
    val inFlight  = new java.util.concurrent.atomic.AtomicInteger(0)
    val maxSeen   = new java.util.concurrent.atomic.AtomicInteger(0)
    val answer    =
      IO(maxSeen.accumulateAndGet(inFlight.incrementAndGet(), math.max(_, _))) *>
        IO.sleep(stall).guarantee(IO(inFlight.decrementAndGet()).void).as(SystemAnswer.TimedOut)
    def harness(entered: Deferred[IO, Unit]) = new Harness(
      writer = IO.pure(SystemAnswer.Answered(Some(writtenFor(fragments)))),
      transfers = (0 until fragments)
        .map(i => i -> (IO.whenA(i == 0)(entered.complete(()).void) *> IO.never[TransferResult]))
        .toMap,
      nodeCount = fragments + 1,
      dropAnswers = drops.map(_ -> answer).toMap
    )
    // A kill during the fragments: the run answers Killed once every drop has ended.
    val killed  = harness(Deferred.unsafe[IO, Unit])
    val started = System.nanoTime()
    val result  = killed.runner
      .run[String](
        request(killed, killed = IO.sleep(50.millis), plan = planFor(fragments)),
        (_, _) => IO.never
      )
      .unsafeRunSync()
    val took = (System.nanoTime() - started).nanos
    result shouldBe a[SplitRunResult.Killed]
    maxSeen.get shouldBe fragments
    took should be < stall * 3
    killed.nodes.drops.sorted shouldBe drops
    killed.dropFailures shouldBe fragments.toDouble
    killed.allReleased shouldBe true
    killed.callers.busy("acme", "alice") shouldBe false
    killed.pins.runIds shouldBe empty
    // The caller's cancel during the fragments: its finalizer waits for one bound too.
    maxSeen.set(0)
    val entered   = Deferred.unsafe[IO, Unit]
    val cancelled = harness(entered)
    val waited    = (for
      fiber <- cancelled.runner
        .run[String](request(cancelled, plan = planFor(fragments)), (_, _) => IO.never)
        .start
      _  <- entered.get
      t0 <- IO.monotonic
      _  <- fiber.cancel
      t1 <- IO.monotonic
    yield t1 - t0).unsafeRunSync()
    maxSeen.get shouldBe fragments
    waited should be < stall * 3
    cancelled.nodes.drops.sorted shouldBe drops
    cancelled.dropFailures shouldBe fragments.toDouble
    cancelled.allReleased shouldBe true
    cancelled.callers.busy("acme", "alice") shouldBe false
  }

  it should "send no combine when a kill lands after the fragments and before the combine's send" in {
    // A concatenating run has no cap's check: the combine follows the fragments at once. The kill
    // fires on state, not on a count of clock reads: at the first read where every hold is given
    // back and both partials moved, which is the combine's start. The clock then gives the run's
    // race time to see it (1 s: it can only fail falsely on a slow runner).
    val kill  = new java.util.concurrent.CompletableFuture[Unit]()
    val fired = new java.util.concurrent.atomic.AtomicBoolean(false)
    val seen  = new java.util.concurrent.atomic.AtomicReference[Option[(Boolean, Int)]](None)
    val ref   = new java.util.concurrent.atomic.AtomicReference[Harness](null)
    val h     = new Harness(
      writer = IO.pure(SystemAnswer.Answered(Some(writtenFor(2, over = false)))),
      clock = () =>
        val hh = ref.get
        if hh != null && !fired.get && hh.allReleased && hh.nodes.moved.size == 2 &&
          fired.compareAndSet(false, true)
        then
          seen.set(Some((hh.allReleased, hh.nodes.moved.size)))
          kill.complete(())
          scala.concurrent.blocking(Thread.sleep(1000))
        System.currentTimeMillis()
    )
    ref.set(h)
    // Cancelable (`Some`): every earlier race of the run cancels it.
    val killed = IO.async[Unit] { cb =>
      IO {
        kill.whenComplete((_, _) => cb(Right(())))
        Some(IO.unit)
      }
    }
    val result = h.runner
      .run[String](
        request(h, killed = killed, plan = planFor(2, WriterSpec.Concatenate)),
        (n, sql) => IO(h.combineSent.add(n.nodeId -> sql)).as(NodeOutcome.Ok("rows", 1L, () => ()))
      )
      .unsafeRunSync()
    result match
      case SplitRunResult.Killed(record) =>
        // Both fragments moved, so the kill landed past them; no combine task.
        record.tasks.map(t => (t.node, t.mode, t.status)) shouldBe List(
          ("n0", StatementTask.Fragment, "ok"),
          ("n1", StatementTask.Fragment, "ok")
        )
      case other => fail(s"not killed: $other")
    // The kill fired with every hold given back and both partials moved.
    seen.get shouldBe Some((true, 2))
    h.combineSent.isEmpty shouldBe true
    h.nodes.drops.sorted shouldBe List("D0", "D1")
    h.runs("completed") shouldBe 0.0
    h.callers.busy("acme", "alice") shouldBe false
    h.allReleased shouldBe true
    h.pins.runIds shouldBe empty
  }

  private def eventually(check: => Unit): Unit =
    val deadline        = System.nanoTime() + 5.seconds.toNanos
    var last: Throwable = null
    var ok              = false
    while !ok && System.nanoTime() < deadline do
      try
        check
        ok = true
      catch
        case e: org.scalatest.exceptions.TestFailedException =>
          last = e
          Thread.sleep(20)
    if !ok then throw last
