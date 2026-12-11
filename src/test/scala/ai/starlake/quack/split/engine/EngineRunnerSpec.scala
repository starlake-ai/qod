package ai.starlake.quack.split.engine

import ai.starlake.quack.{EngineConfig, SplitConfig}
import ai.starlake.quack.edge.adapter.{
  EngineCell,
  NodeHold,
  NodeLoadTracker,
  NodeOutcome,
  SystemRows
}
import ai.starlake.quack.edge.authz.{
  ExchangeOpening,
  NodePrincipal,
  StageMeasure,
  StageReceive,
  StageSender
}
import ai.starlake.quack.model.{PoolKey, Role, RunningNode}
import ai.starlake.quack.observability.metrics.{EngineInstruments, SplitInstruments}
import ai.starlake.quack.ondemand.state.InMemorySplitPinStore
import ai.starlake.quack.ondemand.telemetry.StatementTask
import ai.starlake.quack.route.PoolSnapshot
import ai.starlake.quack.split.*
import cats.effect.{Deferred, IO, Outcome}
import cats.effect.kernel.DeferredSource
import cats.effect.unsafe.implicits.global
import ch.qos.logback.classic.Logger as LogbackLogger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.slf4j.LoggerFactory

import java.time.Instant
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.Await
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** [[EngineRunner]] over fake nodes: what it claims, the order of its calls (writer, opens, tasks,
  * final stage, closes), the directives each task runs under, and how every end gives back the
  * nodes, the caller and the pin, closes every node and records what it taught.
  */
class EngineRunnerSpec extends AnyFlatSpec with Matchers:

  private val Key   = PoolKey("acme", "acme_lake", "bi")
  private val Sql   = "SELECT l_returnflag, sum(l_quantity) FROM lineitem GROUP BY 1"
  private val RunId = "0123456789abcdef0123456789abcdef"
  private val Alice =
    NodePrincipal("u-1", "alice", Some("acme"), superuser = false, system = false)

  // q01: stage 0 (8 tasks, any node) -> hash e0 (8 partitions) -> stage 1 (8 tasks, task t on node
  // t % N) -> gather e1 -> stage 2, the final stage, on the coordinator.
  private val Graph = ScheduleSpec.golden("q01")
  private val Facts = TpchStageGraphsSpec.facts("q01")

  // q03: stage 0 (5 tasks) -> broadcast e0 -> stage 1 (8 tasks), whose root is its aggregate's
  // partial -> gather e1 -> stage 2, the aggregate's final, on the coordinator. q01's gather e1 is
  // fed by a stage run whole, which the exchange guard never judges.
  private val Partials      = ScheduleSpec.golden("q03")
  private val PartialsFacts = TpchStageGraphsSpec.facts("q03")

  private def node(i: Int): RunningNode =
    RunningNode(s"n$i", Key, Role.Dual, "127.0.0.1", 21900 + i, "tok", None, None, Instant.EPOCH)

  private val Decision = SplitDecision(
    SplitDecision.Split,
    SplitDecision.WouldSplit,
    Some("default_rate"),
    Some(4L << 30),
    None,
    pipelineBreaker = true
  )

  /** The writer's rows for `graph`: `S<stage>T<task>` for each task, in graph order. */
  private def written(graph: StageGraph): List[List[EngineCell]] =
    graph.stages.toList.flatMap(s =>
      (0 until s.tasks).map(t =>
        List(EngineCell.Num(s.id), EngineCell.Num(t), EngineCell.Text(s"S${s.id}T$t"))
      )
    )

  /** The writer's rows for [[Graph]]. */
  private val Written: List[List[EngineCell]] = written(Graph)

  /** What a task answers when it sends `rows` rows (one by default) of `bytes` bytes to every
    * partition of each exchange its directive sends to, a quarter of them on the wire, having
    * opened `collections` chunk collections for each (an earlier node's answer says nothing of
    * them).
    */
  private def sending(
      p: NodePrincipal,
      bytes: Long,
      rows: Long = 1L,
      collections: Option[Long] = None
  ): TaskAnswer =
    TaskAnswer.Sent(
      p.stage.toList
        .flatMap(_.sends)
        .flatMap(s =>
          (0 until s.partitions)
            .map(part => SentRows(s.exchange, part, rows, bytes, bytes / 4, collections))
        )
    )

  /** What a task answers by default: one row of 1 MiB to every partition of each exchange its
    * directive sends to, 256 KiB of it on the wire.
    */
  private def sentAll(p: NodePrincipal): TaskAnswer = sending(p, 1L << 20)

  /** Names each text, and keeps every expiry it was asked to sign; a credential for an exchange
    * `fails` holds throws.
    */
  private final class Signer(
      expiries: ConcurrentLinkedQueue[java.lang.Long],
      fails: Int => Boolean = _ => false
  ) extends ExchangeSigner:
    def open(node: String, run: String, exchanges: List[ExchangeOpening], expires: Long): String =
      expiries.add(expires)
      s"open:$node:${exchanges.map(_.exchange).mkString(",")}"
    def credential(
        receiver: String,
        sender: String,
        run: String,
        exchange: Int,
        partitions: List[Int],
        expires: Long
    ): String =
      if fails(exchange) then throw new IllegalStateException(s"no credential for $exchange")
      expiries.add(expires)
      s"cred:$receiver:$sender:$exchange"

  private final class Nodes(
      val tracker: NodeLoadTracker,
      writer: IO[SystemRows],
      open: String => IO[SystemRows],
      task: (String, NodePrincipal, String) => IO[TaskAnswer],
      /** Node id to the `reports` text its close answers; None: NULL, as a node that held none. */
      closeReports: String => Option[String],
      /** What a node's close waits for before it answers, by node id. */
      closeWait: String => IO[Unit],
      /** The nodes whose close throws instead of returning its call, by node id. */
      closeThrows: String => Boolean
  ) extends EngineNodes:
    val systemCalls = new ConcurrentLinkedQueue[(String, Option[String], String)]()
    val taskCalls   = new ConcurrentLinkedQueue[(String, NodePrincipal, String)]()
    def claim(nodeId: String): Option[NodeHold] = tracker.tryClaimIdle(nodeId)
    def system(
        node: RunningNode,
        use: Option[String],
        sql: String,
        within: FiniteDuration
    ): IO[SystemRows] =
      // Past `within`, timed out, as the node's own call is.
      if sql.contains("qod_exchange_close(") && closeThrows(node.nodeId) then
        throw new IllegalStateException(s"no close call for ${node.nodeId}")
      IO(systemCalls.add((node.nodeId, use, sql))) *>
        (if sql.contains("qod_plan_write(") then writer
         else if sql.contains("qod_exchange_open(") then open(node.nodeId)
         else
           closeWait(node.nodeId) *> IO.pure(
             SystemRows.Answered(
               List(
                 List(
                   EngineCell.Text(RunId),
                   EngineCell.Num(0),
                   closeReports(node.nodeId).fold(EngineCell.Null)(EngineCell.Text(_))
                 )
               )
             )
           )
        ) .timeoutTo(within, IO.pure(SystemRows.TimedOut))
    def task(node: RunningNode, principal: NodePrincipal, sql: String): IO[TaskAnswer] =
      IO(taskCalls.add((node.nodeId, principal, sql))) *> task(node.nodeId, principal, sql)
    def calls(fn: String): List[String] =
      systemCalls.asScala.toList.filter(_._3.contains(s"$fn(")).map(_._1)

  private final class Harness(
      writer: IO[SystemRows] = IO.pure(SystemRows.Answered(Written)),
      open: String => IO[SystemRows] = _ => IO.pure(SystemRows.Answered(Nil)),
      task: (String, NodePrincipal, String) => IO[TaskAnswer] = (_, p, _) => IO.pure(sentAll(p)),
      /** The final stage's answer, given the interrupt the run hands its node call. */
      finalAnswer: DeferredSource[IO, Unit] => IO[NodeOutcome[String]] = _ =>
        IO.pure(NodeOutcome.Ok("rows", 15L, () => ())),
      killed: IO[Unit] = IO.never,
      nodeCount: Int = 3,
      exchangeOf: RunningNode => Option[String] = n => Some(s"127.0.0.1:${n.port + 1}"),
      engine: EngineConfig = EngineConfig(),
      snapshot: Option[Long] = Some(7L),
      plannedNodes: Option[Int] = None,
      shapeShown: Boolean = true,
      plannedBytes: Map[Int, Double] = Map.empty,
      bytesRead: Option[Long] = Some(4L << 30),
      /** The bytes the plan reads ([[EnginePlan.readBytes]]); None: the decision's `bytesRead`, as
        * a plan no key range narrowed reads.
        */
      readBytes: Option[Long] = None,
      graph: StageGraph = Graph,
      facts: PlanFacts = Facts,
      shape: Option[String] = Some("shape"),
      /** The sizes the plan was searched with ([[EnginePlan.sizes]]); None: a plan built by hand.
        */
      sizes: Option[Sizes] = None,
      replanner: Option[Replanner] = None,
      /** The run's clock, which every reading moves a second on; a task may move it further. */
      ticks: AtomicLong = new AtomicLong(0L),
      /** The run ids whose pin fails. */
      refusePin: String => Boolean = _ => false,
      /** How long each run id's pin blocks before it holds, in ms. */
      pinDelayMs: String => Long = _ => 0L,
      /** Node id to the `reports` text its close answers; None: NULL. */
      closeReports: String => Option[String] = _ => None,
      /** What a node's close waits for before it answers, by node id. */
      closeWait: String => IO[Unit] = _ => IO.unit,
      /** The nodes whose close throws instead of returning its call, by node id. */
      closeThrows: String => Boolean = _ => false,
      /** Runs at each reading of the run's clock, before it moves. */
      onClock: () => Unit = () => (),
      /** The exchanges whose credentials cannot be signed. */
      credentialFails: Int => Boolean = _ => false,
      failureLog: SplitDecider.FailureLog = SplitDecider.FailureLog.run,
      /** What the runner measures its closes' reports with ([[InStage.measure]]). */
      measure: (PlanFacts, StageGraph, List[TaskEntry]) => InStage.Result = InStage.measure,
      /** Every attempt's holder of its reports, in the order the attempts started. */
      val attempts: ConcurrentLinkedQueue[EngineRunner.HeldReports] = new ConcurrentLinkedQueue()
  ):
    val tracker     = new NodeLoadTracker
    val nodes       = new Nodes(tracker, writer, open, task, closeReports, closeWait, closeThrows)
    val callers     = new SplitCallers
    val pins        = new InMemorySplitPinStore()
    val stats       = new ShapeStats()
    val registry    = new SimpleMeterRegistry
    val rates       = new ExchangeRates()
    val learned     = new LearnedSizes
    val lessons     = new ConcurrentLinkedQueue[(String, Map[Int, Correction])]()
    val finalSent   = new ConcurrentLinkedQueue[(String, String, NodePrincipal)]()
    val pinned      = new ConcurrentLinkedQueue[String]()
    val pinsAtFinal = new java.util.concurrent.atomic.AtomicReference[Set[String]](Set.empty)
    val expiries    = new ConcurrentLinkedQueue[java.lang.Long]()

    /** Every pin and unpin, in order: `pin <run id>`, `unpin <run id>`. */
    val pinCalls       = new ConcurrentLinkedQueue[String]()
    private val runIds = new java.util.concurrent.atomic.AtomicInteger(0)
    val runner         = new EngineRunner(
      split = SplitConfig(),
      engine = engine,
      nodes = nodes,
      signer = new Signer(expiries, credentialFails),
      exchangeAddress = exchangeOf,
      callers = callers,
      pins = new ai.starlake.quack.ondemand.state.SplitPinStore:
        def pin(runId: String, tenant: String, tenantDb: String, s: Long, leaseSec: Int): Unit =
          if refusePin(runId) then throw new IllegalStateException("pin refused")
          if pinDelayMs(runId) > 0 then Thread.sleep(pinDelayMs(runId))
          pinned.add(runId); pinCalls.add(s"pin $runId")
          pins.pin(runId, tenant, tenantDb, s, leaseSec)
        def renew(runId: String, leaseSec: Int): Unit = pins.renew(runId, leaseSec)
        def unpin(runId: String): Unit                =
          pinCalls.add(s"unpin $runId"); pins.unpin(runId)
        def floor(tenant: String, tenantDb: String): Option[Long] = pins.floor(tenant, tenantDb)
        def sweep(): Int                                          = pins.sweep()
      ,
      feedback = new SplitFeedback(stats, SplitConfig()),
      rates = rates,
      instruments = new EngineInstruments(registry),
      splitInstruments = new SplitInstruments(registry),
      // Every reading a second after the last, so each task lasts a second.
      clock = () => {
        onClock(); ticks.addAndGet(1000L)
      },
      newRunId = () => {
        val i = runIds.getAndIncrement(); if i == 0 then RunId else f"$i%032x"
      },
      failureLog = failureLog,
      measure = measure,
      heldReports = () => {
        val held = new EngineRunner.HeldReports
        attempts.add(held)
        held
      },
      // `learned`, recording in `lessons` every learn the run asks, by shape, before it is kept.
      learned = new LearnedSizes.Store:
        def of(pool: PoolKey, shape: String, facts: PlanFacts): Map[Int, Correction] =
          learned.of(pool, shape, facts)
        def learn(
            pool: PoolKey,
            shape: String,
            facts: PlanFacts,
            measured: Map[Int, Correction]
        ): Unit =
          lessons.add(shape -> measured)
          learned.learn(pool, shape, facts, measured)
    )
    val pool = PoolSnapshot(Key, (0 until nodeCount).map(node).toList, Map.empty)

    def run(preferred: RunningNode = node(0)): SplitRunResult[String] =
      runIO(preferred).unsafeRunSync()

    /** The run, not yet started: a fiber of it can be cancelled. */
    def runIO(preferred: RunningNode = node(0)): IO[SplitRunResult[String]] =
      val slot = tracker.tryReserve(preferred.nodeId).getOrElse(fail("no slot"))
      runner
        .run(
          EngineRunRequest(
            Key,
            pool,
            preferred,
            slot,
            Alice,
            "alice",
            Some("USE lake.main"),
            shape,
            Sql,
            Decision.copy(bytesRead = bytesRead),
            EnginePlanned(
              facts,
              EnginePlan(
                graph,
                1.0,
                plannedBytes,
                readBytes.orElse(bytesRead).getOrElse(0L),
                sizes
              ),
              snapshot,
              plannedNodes.getOrElse(nodeCount),
              replanner
            ),
            killed,
            shapeShown
          ),
          (n, sql, p, interrupt) =>
            IO(finalSent.add((n.nodeId, sql, p))) *> IO(pinsAtFinal.set(pins.runIds)) *>
              finalAnswer(interrupt)
        )

    def allReleased: Boolean =
      (0 until nodeCount).forall(i => tracker.snapshot(s"n$i").held == 0)
    def runs(outcome: String): Double =
      registry
        .counter(EngineInstruments.Runs, "tenant", "acme", "pool", "bi", "outcome", outcome)
        .count()
    def tasks(outcome: String): Double =
      registry
        .counter(EngineInstruments.Tasks, "tenant", "acme", "pool", "bi", "outcome", outcome)
        .count()
    def cooled: Boolean = stats.coolingDown(Key, "shape")

    /** Runs to an answer and closes it, then waits for every node's close: what the attempt
      * measured teaches once its answer is closed, after its closes.
      */
    def answeredAndClosed(): Unit =
      run() match
        case SplitRunResult.Answered(_, close, _, _, _) => close()
        case other                                      => fail(s"not answered: $other")
      eventually(nodes.calls("qod_exchange_close").distinct.size shouldBe nodeCount)

    /** The task reports counted `outcome` ([[EngineInstruments.TaskReports]]). */
    def reports(outcome: String): Double =
      registry
        .counter(EngineInstruments.TaskReports, "tenant", "acme", "pool", "bi", "outcome", outcome)
        .count()
    def meters(name: String): List[String] =
      registry.getMeters.asScala.toList.map(_.getId.getName).filter(_ == name)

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

  // q07: stage 0 (5 tasks, root op 11 run whole) -> broadcast e0 -> stage 1 -> gather e1 -> final.
  private val Q07      = ScheduleSpec.golden("q07")
  private val Q07Facts = TpchStageGraphsSpec.facts("q07")

  /** The WARN lines the runner logs while `body` runs. */
  private def warnings(body: => Unit): List[String] =
    val appender = new ListAppender[ILoggingEvent]
    val logger   = LoggerFactory.getLogger(classOf[EngineRunner]).asInstanceOf[LogbackLogger]
    val level    = logger.getLevel
    appender.start()
    logger.addAppender(appender)
    logger.setLevel(ch.qos.logback.classic.Level.WARN)
    try
      body
      appender.list.asScala.toList
        .filter(_.getLevel == ch.qos.logback.classic.Level.WARN)
        .map(_.getFormattedMessage)
    finally
      logger.detachAppender(appender)
      logger.setLevel(level)

  /** A replanner answering `plans` in turn (the last one again past them), keeping what each call
    * measured.
    */
  private final class Replans(plans: Replanned*):
    val measured             = new ConcurrentLinkedQueue[Map[Int, Correction]]()
    private val calls        = new java.util.concurrent.atomic.AtomicInteger(0)
    val replanner: Replanner = m =>
      IO(measured.add(m)) *> IO(plans(math.min(calls.getAndIncrement(), plans.size - 1)))

  /** The plan of `graph` over `facts`, as a replanner answers it. */
  private def replanned(graph: StageGraph, facts: PlanFacts): Replanned =
    Replanned.Planned(
      EnginePlanned(facts, EnginePlan(graph, 1.0, Map.empty, 4L << 30), Some(7L), 3)
    )

  /** A writer answering q03's tasks at its first call and `second`'s after; `writes` counts calls.
    */
  private def writerThen(writes: java.util.concurrent.atomic.AtomicInteger, second: StageGraph) =
    IO(writes.incrementAndGet()).map(i =>
      SystemRows.Answered(written(if i == 1 then Partials else second))
    )

  /** What a task answers in the attempt `writes` counts: 2 GiB from each task of stage 0 in the
    * attempts `big` holds, else one row of 1 MiB per partition.
    */
  private def overrunIn(writes: java.util.concurrent.atomic.AtomicInteger, big: Set[Int]) =
    (_: String, p: NodePrincipal, sql: String) =>
      IO.pure(
        if big(writes.get()) && sql.startsWith("S0") then sending(p, 2L << 30) else sentAll(p)
      )

  "a run whose broadcast overran" should "re-plan with what it measured and answer from a second attempt on the same nodes" in {
    val writes  = new java.util.concurrent.atomic.AtomicInteger(0)
    val replans = new Replans(replanned(Graph, Facts))
    val h       = new Harness(
      writer = writerThen(writes, Graph),
      task = overrunIn(writes, Set(1)),
      graph = Partials,
      facts = PartialsFacts,
      replanner = Some(replans.replanner)
    )
    warnings {
      h.run() match
        case SplitRunResult.Answered(_, close, _, _, record) =>
          // Both attempts' tasks: more than q01's stage tasks alone.
          record.tasks.count(_.mode == EngineRun.StageTask) should be >
            Graph.taskCount - Graph.stage(Graph.finalStage).tasks
          h.pinsAtFinal.get should not contain RunId
          close()
        case other => fail(s"not answered: $other")
    } shouldBe List(
      s"engine run $RunId: broadcast 0 received ${2L << 30} bytes, past its limit of ${1L << 30}" +
        " bytes; the statement re-plans with the measured sizes"
    )
    writes.get() shouldBe 2
    replans.measured.asScala.toList.map(_.get(2).flatMap(_.rows).isDefined) shouldBe List(true)
    h.finalSent.size shouldBe 1
    h.runs(EngineInstruments.Replanned) shouldBe 1.0
    h.runs(EngineInstruments.Completed) shouldBe 1.0
    h.runs(EngineInstruments.Rerun) shouldBe 0.0
    // Each reading of the harness's clock is a second after the last, so any answered run's gain
    // falls under QOD_SPLIT_MIN_GAIN and cools its shape: the overrun's reason, which would cool
    // it too, is read from the fallbacks instead, none of them counted.
    h.meters(SplitInstruments.Fallbacks) shouldBe empty
    h.pinned.asScala.toList.distinct.size shouldBe 2
    // The answer's pin is released after what its attempt taught once closed.
    eventually {
      h.allReleased shouldBe true
      h.pins.runIds shouldBe empty
    }
    h.learned.of(Key, "shape", PartialsFacts).get(2).flatMap(_.rows) shouldBe defined
    h.learned.of(Key, "shape", Facts) should not be empty
    // Each attempt teaches once.
    h.lessons.size shouldBe 2
  }

  it should "re-plan with the rows its closes reported" in {
    // The fake close answers stage 1's reports although stage 1 never ran: the runner trusts what
    // closes answer, so this checks the wiring; none of stage 1's operators is one the overrun's
    // exchange measures.
    // Only the first attempt's close of n0 answers them: the second attempt has none.
    val writes   = new java.util.concurrent.atomic.AtomicInteger(0)
    val replans  = new Replans(replanned(Graph, Facts))
    val answered = new java.util.concurrent.atomic.AtomicBoolean(false)
    val first    = reporting(1234L, ofStage(1), PartialsFacts, Partials)
    val h        = new Harness(
      writer = writerThen(writes, Graph),
      task = overrunIn(writes, Set(1)),
      graph = Partials,
      facts = PartialsFacts,
      replanner = Some(replans.replanner),
      closeReports = n => first(n).filter(_ => answered.compareAndSet(false, true))
    )
    warnings {
      h.run() match
        case SplitRunResult.Answered(_, close, _, _, _) => close()
        case other                                      => fail(s"not answered: $other")
    }
    val stage1   = reportedOf(ofStage(1), PartialsFacts, Partials)
    val expected = stage1.rows.keySet
    expected should not be empty
    replans.measured.asScala.head.keySet should contain allElementsOf expected
    // Each attempt counted once: the first's reports, then the second's 17 tasks, none reported.
    eventually(h.reports("unreported") shouldBe Graph.taskCount.toDouble)
    h.reports("reported") shouldBe stage1.reported.toDouble
    h.lessons.size shouldBe 2
  }

  it should "drop the first attempt's reports once it has taught, and re-plan with their figures all the same" in {
    // As above, only the first attempt's close of n0 answers stage 1's reports.
    val writes   = new java.util.concurrent.atomic.AtomicInteger(0)
    val attempts = new ConcurrentLinkedQueue[EngineRunner.HeldReports]()
    val replans  = new Replans(replanned(Graph, Facts))
    // What the first attempt held when the replanner was asked.
    val heldAtReplan =
      new java.util.concurrent.atomic.AtomicReference[Option[Option[List[TaskEntry]]]](None)
    val replanner: Replanner =
      m => IO(heldAtReplan.set(Some(attempts.peek().held))) *> replans.replanner.replan(m)
    val answered = new java.util.concurrent.atomic.AtomicBoolean(false)
    val first    = reporting(1234L, ofStage(1), PartialsFacts, Partials)
    val h        = new Harness(
      writer = writerThen(writes, Graph),
      task = overrunIn(writes, Set(1)),
      graph = Partials,
      facts = PartialsFacts,
      replanner = Some(replanner),
      closeReports = n => first(n).filter(_ => answered.compareAndSet(false, true)),
      attempts = attempts
    )
    warnings {
      h.run() match
        case SplitRunResult.Answered(_, close, _, _, _) => close()
        case other                                      => fail(s"not answered: $other")
    }
    answered.get shouldBe true
    val expected = reportedOf(ofStage(1), PartialsFacts, Partials).rows.keySet
    expected should not be empty
    // The first attempt taught and dropped its reports before it re-planned, and the re-plan had
    // their figures: the second attempt is planned with them.
    heldAtReplan.get shouldBe Some(None)
    replans.measured.size shouldBe 1
    replans.measured.asScala.head.keySet should contain allElementsOf expected
    // The second attempt drops its own once its answer is closed and it has taught.
    eventually(h.lessons.size shouldBe 2)
    eventually(attempts.asScala.toList.map(_.held) shouldBe List(None, None))
  }

  it should "rerun on one node when the re-plan repeats the move the run ended on" in {
    val writes  = new java.util.concurrent.atomic.AtomicInteger(0)
    val replans = new Replans(replanned(Partials, PartialsFacts))
    val h       = new Harness(
      writer = writerThen(writes, Partials),
      task = overrunIn(writes, Set(1, 2)),
      graph = Partials,
      facts = PartialsFacts,
      replanner = Some(replans.replanner)
    )
    warnings {
      h.run() match
        case SplitRunResult.Rerun(EngineReasons.BroadcastOverrun, _) => ()
        case other => fail(s"not a broadcast overrun: $other")
    } shouldBe List(
      s"engine run $RunId: broadcast 0 received ${2L << 30} bytes, past its limit of ${1L << 30}" +
        " bytes; the statement reruns on one node"
    )
    writes.get() shouldBe 1
    replans.measured.size shouldBe 1
    h.finalSent shouldBe empty
    // A first attempt priced with no learned size taught the shape: no cool-down.
    h.cooled shouldBe false
    h.runs(EngineInstruments.Replanned) shouldBe 0.0
    h.runs(EngineInstruments.Rerun) shouldBe 1.0
    h.allReleased shouldBe true
    h.callers.busy("acme", "alice") shouldBe false
    eventually(h.pins.runIds shouldBe empty)
  }

  it should "rerun on one node when the replanner answers one node" in {
    val writes  = new java.util.concurrent.atomic.AtomicInteger(0)
    val replans = new Replans(Replanned.OneNode(SplitDecider.NotWorthIt))
    val h       = new Harness(
      writer = writerThen(writes, Graph),
      task = overrunIn(writes, Set(1)),
      graph = Partials,
      facts = PartialsFacts,
      replanner = Some(replans.replanner)
    )
    h.run() match
      case SplitRunResult.Rerun(EngineReasons.BroadcastOverrun, _) => ()
      case other => fail(s"not a broadcast overrun: $other")
    writes.get() shouldBe 1
    // A first attempt priced with no learned size taught the shape: no cool-down.
    h.cooled shouldBe false
    h.allReleased shouldBe true
    eventually(h.pins.runIds shouldBe empty)
  }

  it should "rerun on one node when the second attempt overruns too, re-planning at most once" in {
    val writes  = new java.util.concurrent.atomic.AtomicInteger(0)
    val replans = new Replans(replanned(Q07, Q07Facts))
    val h       = new Harness(
      writer = writerThen(writes, Q07),
      task = overrunIn(writes, Set(1, 2)),
      graph = Partials,
      facts = PartialsFacts,
      replanner = Some(replans.replanner)
    )
    val lines = warnings {
      h.run() match
        case SplitRunResult.Rerun(EngineReasons.BroadcastOverrun, _) => ()
        case other => fail(s"not a broadcast overrun: $other")
    }
    lines.size shouldBe 2
    lines.head should endWith("the statement re-plans with the measured sizes")
    lines(1) should endWith("the statement reruns on one node")
    lines(1) should not startWith s"engine run $RunId"
    writes.get() shouldBe 2
    replans.measured.size shouldBe 1
    h.runs(EngineInstruments.Replanned) shouldBe 1.0
    h.runs(EngineInstruments.Rerun) shouldBe 1.0
    // The second attempt's plan priced the operator it overran on with no learned correction: the
    // overrun taught it, so the shape is decided again.
    h.cooled shouldBe false
    h.allReleased shouldBe true
    eventually(h.pins.runIds shouldBe empty)
  }

  it should "cool the shape when the second attempt overruns on an operator its plan priced from a learned correction" in {
    val writes = new java.util.concurrent.atomic.AtomicInteger(0)
    // The re-plan's plan priced the root feeding Q07's overrun exchange from a learned correction.
    val root  = Q07.stage(0).root
    val sizes = Sizes(Q07Facts, corrections = Map(root -> Correction(rows = Some(2.0))))
    val again = Replanned.Planned(
      EnginePlanned(Q07Facts, EnginePlan(Q07, 1.0, Map.empty, 4L << 30, Some(sizes)), Some(7L), 3)
    )
    val replans = new Replans(again)
    val h       = new Harness(
      writer = writerThen(writes, Q07),
      task = overrunIn(writes, Set(1, 2)),
      graph = Partials,
      facts = PartialsFacts,
      replanner = Some(replans.replanner)
    )
    warnings {
      h.run() match
        case SplitRunResult.Rerun(EngineReasons.BroadcastOverrun, _) => ()
        case other => fail(s"not a broadcast overrun: $other")
    }.size shouldBe 2
    writes.get() shouldBe 2
    // Learning did not cure that operator: its next run would overrun again.
    h.cooled shouldBe true
    h.allReleased shouldBe true
    eventually(h.pins.runIds shouldBe empty)
  }

  it should "give the second attempt only what is left of the run's time" in {
    // The first attempt's producers answer after two seconds, the second attempt's tasks never: with
    // one deadline for both the run ends at four seconds, not six.
    val writes  = new java.util.concurrent.atomic.AtomicInteger(0)
    val replans = new Replans(replanned(Graph, Facts))
    val h       = new Harness(
      writer = writerThen(writes, Graph),
      task = (_, p, sql) =>
        if writes.get() == 1 && sql.startsWith("S0") then
          IO.sleep(2.seconds).as(sending(p, 2L << 30))
        else IO.never,
      engine = EngineConfig(runTimeoutSec = 4),
      graph = Partials,
      facts = PartialsFacts,
      replanner = Some(replans.replanner)
    )
    val start = System.nanoTime()
    h.run() match
      case SplitRunResult.Rerun(EngineReasons.RunTimeout, _) => ()
      case other                                             => fail(s"not a run timeout: $other")
    (System.nanoTime() - start).nanos should be < 5500.millis
    writes.get() shouldBe 2
  }

  it should "end as killed when the statement is killed during the second attempt" in {
    val writes  = new java.util.concurrent.atomic.AtomicInteger(0)
    val replans = new Replans(replanned(Graph, Facts))
    val h       = new Harness(
      writer = writerThen(writes, Graph),
      task = (_, p, sql) =>
        if writes.get() == 1 && sql.startsWith("S0") then IO.pure(sending(p, 2L << 30))
        else IO.never,
      killed = (IO.sleep(20.millis) *> IO(writes.get())).iterateUntil(_ >= 2).void,
      graph = Partials,
      facts = PartialsFacts,
      replanner = Some(replans.replanner)
    )
    h.run() match
      case SplitRunResult.Killed(record) => record.tasks should not be empty
      case other                         => fail(s"not killed: $other")
    h.finalSent shouldBe empty
    h.cooled shouldBe false
    h.allReleased shouldBe true
    h.callers.busy("acme", "alice") shouldBe false
    eventually(h.pins.runIds shouldBe empty)
  }

  /** Checks `record` is the first attempt's, a run of [[Partials]] whose stage 0 overran: its stage
    * tasks only, one of them answered, and its profile.
    */
  private def firstAttempt(record: SplitRecord): Unit =
    record.fragments shouldBe Partials.stages.size
    record.tasks.map(_.mode).distinct shouldBe List(EngineRun.StageTask)
    record.tasks.map(_.status) should contain(StatementTask.Ok)
    record.profile.map(_.stages.map(s => (s.id, s.tasks))) shouldBe
      Some(Partials.stages.map(s => (s.id, s.tasks)))

  /** A writer answering q03's tasks at its first call, then never answering; `writes` counts calls.
    */
  private def writerThenHang(writes: java.util.concurrent.atomic.AtomicInteger) =
    IO(writes.incrementAndGet()).flatMap(i =>
      if i == 1 then IO.pure(SystemRows.Answered(written(Partials))) else IO.never
    )

  /** What a task answers when the first attempt's producers answer 2 GiB after `after`, and every
    * later task never answers.
    */
  private def lateOverrun(
      writes: java.util.concurrent.atomic.AtomicInteger,
      after: FiniteDuration
  ) =
    (_: String, p: NodePrincipal, sql: String) =>
      if writes.get() == 1 && sql.startsWith("S0") then IO.sleep(after).as(sending(p, 2L << 30))
      else IO.never[TaskAnswer]

  /** Checks every hold of `h` was given back: its nodes, its caller and, once settled, its pins. */
  private def givenBack(h: Harness): Unit =
    h.allReleased shouldBe true
    h.callers.busy("acme", "alice") shouldBe false
    eventually(h.pins.runIds shouldBe empty)

  it should "end with run_timeout by the run's deadline when the second attempt's writer outlasts what is left of it" in {
    // The run has 2 s; the first attempt's producers overrun at 1.5 s and its second attempt's
    // writer never answers: bounded by what is left of the run's time, not the writer's own floor
    // (EngineRunner.SystemFloor, 10 s).
    val writes  = new java.util.concurrent.atomic.AtomicInteger(0)
    val replans = new Replans(replanned(Graph, Facts))
    val h       = new Harness(
      writer = writerThenHang(writes),
      task = lateOverrun(writes, 1500.millis),
      engine = EngineConfig(runTimeoutSec = 2),
      graph = Partials,
      facts = PartialsFacts,
      replanner = Some(replans.replanner)
    )
    val start = System.nanoTime()
    h.run() match
      case SplitRunResult.Rerun(EngineReasons.RunTimeout, record) => firstAttempt(record)
      case other => fail(s"not a run timeout: $other")
    (System.nanoTime() - start).nanos should be < 3500.millis
    writes.get() shouldBe 2
    h.runs(EngineInstruments.Replanned) shouldBe 1.0
    h.runs(EngineInstruments.Rerun) shouldBe 1.0
    h.cooled shouldBe true
    givenBack(h)
  }

  it should "end with run_timeout by the run's deadline when the second attempt's pin outlasts what is left of it, releasing the pin once it lands" in {
    // As above, the second attempt's pin taking 3 s to hold.
    val second  = "0" * 31 + "1"
    val writes  = new java.util.concurrent.atomic.AtomicInteger(0)
    val replans = new Replans(replanned(Graph, Facts))
    val h       = new Harness(
      writer = writerThen(writes, Graph),
      task = lateOverrun(writes, 1500.millis),
      engine = EngineConfig(runTimeoutSec = 2),
      graph = Partials,
      facts = PartialsFacts,
      replanner = Some(replans.replanner),
      pinDelayMs = id => if id == second then 3000L else 0L
    )
    val start = System.nanoTime()
    h.run() match
      case SplitRunResult.Rerun(EngineReasons.RunTimeout, record) => firstAttempt(record)
      case other => fail(s"not a run timeout: $other")
    (System.nanoTime() - start).nanos should be < 3500.millis
    h.nodes.taskCalls.asScala.count(_._2.stage.exists(_.run != RunId)) shouldBe 0
    h.runs(EngineInstruments.Rerun) shouldBe 1.0
    h.allReleased shouldBe true
    h.callers.busy("acme", "alice") shouldBe false
    eventually(
      h.pinCalls.asScala.toList.takeRight(2) shouldBe List(s"pin $second", s"unpin $second")
    )
    eventually(h.pins.runIds shouldBe empty)
  }

  it should "rerun on one node with the first attempt's record when the second attempt's opens are refused" in {
    val writes = new java.util.concurrent.atomic.AtomicInteger(0)
    val h      = new Harness(
      writer = writerThen(writes, Graph),
      open = _ =>
        IO(
          if writes.get() >= 2 then SystemRows.Refused("QoD: exchange open refused: secret")
          else SystemRows.Answered(Nil)
        ),
      task = overrunIn(writes, Set(1)),
      graph = Partials,
      facts = PartialsFacts,
      replanner = Some(new Replans(replanned(Graph, Facts)).replanner)
    )
    h.run() match
      case SplitRunResult.Rerun(EngineReasons.ExchangeOpen, record) => firstAttempt(record)
      case other => fail(s"not a rerun for exchange_open_failed: $other")
    writes.get() shouldBe 2
    h.runs(EngineInstruments.Replanned) shouldBe 1.0
    h.runs(EngineInstruments.Rerun) shouldBe 1.0
    givenBack(h)
  }

  it should "end as killed when the statement is killed while it re-plans" in {
    val writes = new java.util.concurrent.atomic.AtomicInteger(0)
    val h      = new Harness(
      writer = writerThen(writes, Graph),
      task = overrunIn(writes, Set(1)),
      killed = IO.sleep(200.millis),
      graph = Partials,
      facts = PartialsFacts,
      replanner = Some(_ => IO.never)
    )
    h.run() match
      case SplitRunResult.Killed(record) => firstAttempt(record)
      case other                         => fail(s"not killed: $other")
    writes.get() shouldBe 1
    h.runs(EngineInstruments.Failed) shouldBe 1.0
    h.runs(EngineInstruments.Replanned) shouldBe 0.0
    h.cooled shouldBe false
    givenBack(h)
  }

  it should "rerun on one node when the replanner fails" in {
    val writes = new java.util.concurrent.atomic.AtomicInteger(0)
    val h      = new Harness(
      writer = writerThen(writes, Graph),
      task = overrunIn(writes, Set(1)),
      graph = Partials,
      facts = PartialsFacts,
      replanner = Some(_ => IO.raiseError(new IllegalStateException("replan")))
    )
    h.run() match
      case SplitRunResult.Rerun(EngineReasons.BroadcastOverrun, record) => firstAttempt(record)
      case other => fail(s"not a broadcast overrun: $other")
    writes.get() shouldBe 1
    h.runs(EngineInstruments.Replanned) shouldBe 0.0
    h.runs(EngineInstruments.Rerun) shouldBe 1.0
    // A first attempt priced with no learned size taught the shape: no cool-down.
    h.cooled shouldBe false
    givenBack(h)
  }

  it should "rerun on one node when the replanner outlasts what is left of the run's time" in {
    val writes = new java.util.concurrent.atomic.AtomicInteger(0)
    val h      = new Harness(
      writer = writerThen(writes, Graph),
      task = overrunIn(writes, Set(1)),
      engine = EngineConfig(runTimeoutSec = 1),
      graph = Partials,
      facts = PartialsFacts,
      replanner = Some(_ => IO.never)
    )
    val start = System.nanoTime()
    h.run() match
      case SplitRunResult.Rerun(EngineReasons.BroadcastOverrun, record) => firstAttempt(record)
      case other => fail(s"not a broadcast overrun: $other")
    (System.nanoTime() - start).nanos should be < 2500.millis
    writes.get() shouldBe 1
    h.runs(EngineInstruments.Replanned) shouldBe 0.0
    h.runs(EngineInstruments.Rerun) shouldBe 1.0
    givenBack(h)
  }

  it should "rerun on one node when the run's time is spent once the re-plan answers" in {
    // The re-plan answers well within the run's 1 s, once the kill's watch it races is inside a
    // wait it cannot leave for 1.5 s (as it is once the first attempt overran): the race ends when
    // the watch stands down, so the answer is read with the run's time spent.
    val writes   = new java.util.concurrent.atomic.AtomicInteger(0)
    val overran  = new java.util.concurrent.atomic.AtomicBoolean(false)
    val watching = new java.util.concurrent.atomic.AtomicBoolean(false)
    val calls    = new java.util.concurrent.atomic.AtomicInteger(0)
    val h        = new Harness(
      writer = writerThen(writes, Graph),
      task = (_, p, sql) =>
        if writes.get() == 1 && sql.startsWith("S0") then
          IO { overran.set(true); sending(p, 2L << 30) }
        else IO.pure(sentAll(p)),
      killed = IO(overran.get).flatMap(late =>
        if late then
          IO.uncancelable(_ => IO(watching.set(true)) *> IO.sleep(1500.millis)) *> IO.never
        else IO.never
      ),
      engine = EngineConfig(runTimeoutSec = 1),
      graph = Partials,
      facts = PartialsFacts,
      replanner = Some(_ =>
        IO(calls.incrementAndGet()) *>
          (IO.sleep(10.millis) *> IO(watching.get)).iterateUntil(identity) *>
          IO.pure(replanned(Graph, Facts))
      )
    )
    h.run() match
      case SplitRunResult.Rerun(EngineReasons.BroadcastOverrun, record) => firstAttempt(record)
      case other => fail(s"not a broadcast overrun: $other")
    calls.get() shouldBe 1
    writes.get() shouldBe 1
    h.runs(EngineInstruments.Replanned) shouldBe 0.0
    h.runs(EngineInstruments.Rerun) shouldBe 1.0
    givenBack(h)
  }

  it should "end as killed, keeping the first attempt's record, when the statement is killed during the second attempt's writer" in {
    val writes = new java.util.concurrent.atomic.AtomicInteger(0)
    val h      = new Harness(
      writer = writerThenHang(writes),
      task = overrunIn(writes, Set(1)),
      killed = (IO.sleep(20.millis) *> IO(writes.get())).iterateUntil(_ >= 2).void,
      graph = Partials,
      facts = PartialsFacts,
      replanner = Some(new Replans(replanned(Graph, Facts)).replanner)
    )
    h.run() match
      case SplitRunResult.Killed(record) => firstAttempt(record)
      case other                         => fail(s"not killed: $other")
    writes.get() shouldBe 2
    h.finalSent shouldBe empty
    h.runs(EngineInstruments.Failed) shouldBe 1.0
    h.runs(EngineInstruments.Replanned) shouldBe 1.0
    h.cooled shouldBe false
    givenBack(h)
  }

  it should "judge its gain on the second attempt alone, never cooling the shape over the first attempt's waste" in {
    // The shape's own rate predicts 200 s on one node (50 s a GiB over the 4 GiB read). The first
    // attempt's producers spend ten minutes before the overrun; the second attempt answers within a
    // minute of the run's clock: a gain past QOD_SPLIT_MIN_GAIN on its own, under one over the whole
    // run, which the gain meter and the profile still report.
    val ticks   = new AtomicLong(0L)
    val writes  = new java.util.concurrent.atomic.AtomicInteger(0)
    val replans = new Replans(replanned(Graph, Facts))
    val h       = new Harness(
      writer = writerThen(writes, Graph),
      task = (_, p, sql) =>
        if writes.get() == 1 && sql.startsWith("S0") then
          IO(ticks.addAndGet(600000L)).as(sending(p, 2L << 30))
        else IO.pure(sentAll(p)),
      graph = Partials,
      facts = PartialsFacts,
      replanner = Some(replans.replanner),
      ticks = ticks
    )
    h.stats.learn(Key, "shape", 200000L, 4L << 30)
    h.run() match
      case SplitRunResult.Answered(_, close, _, _, record) =>
        record.profile.map(_.wallMs).getOrElse(fail("no profile")) should be > 600000L
        close()
      case other => fail(s"not answered: $other")
    h.runs(EngineInstruments.Replanned) shouldBe 1.0
    h.runs(EngineInstruments.Completed) shouldBe 1.0
    h.cooled shouldBe false
    h.meters(SplitInstruments.Fallbacks) shouldBe empty
    val gains = h.registry.get(SplitInstruments.Gain).tags("tenant", "acme", "pool", "bi").summary()
    gains.count() shouldBe 1L
    gains.max() should be < 1.0
  }

  it should "rerun on one node, keeping the first attempt's tasks, when the second attempt's writer refuses" in {
    val writes  = new java.util.concurrent.atomic.AtomicInteger(0)
    val replans = new Replans(replanned(Graph, Facts))
    val h       = new Harness(
      writer = IO(writes.incrementAndGet()).map(i =>
        if i == 1 then SystemRows.Answered(written(Partials))
        else SystemRows.Refused("QoD: plan_drift: secret")
      ),
      task = overrunIn(writes, Set(1)),
      graph = Partials,
      facts = PartialsFacts,
      replanner = Some(replans.replanner)
    )
    h.run() match
      case SplitRunResult.Rerun(EngineReasons.PlanDrift, record) => firstAttempt(record)
      case other => fail(s"not a rerun for plan_drift: $other")
    writes.get() shouldBe 2
    h.runs(EngineInstruments.Replanned) shouldBe 1.0
    h.runs(EngineInstruments.Rerun) shouldBe 1.0
    h.finalSent shouldBe empty
    h.allReleased shouldBe true
    h.callers.busy("acme", "alice") shouldBe false
    eventually(h.pins.runIds shouldBe empty)
  }

  it should "rerun on one node, keeping the first attempt's tasks, when the second attempt cannot pin the snapshot" in {
    val writes  = new java.util.concurrent.atomic.AtomicInteger(0)
    val replans = new Replans(replanned(Graph, Facts))
    val h       = new Harness(
      writer = writerThen(writes, Graph),
      task = overrunIn(writes, Set(1)),
      graph = Partials,
      facts = PartialsFacts,
      replanner = Some(replans.replanner),
      refusePin = _ != RunId
    )
    h.run() match
      case SplitRunResult.Rerun(SplitDecider.PlanFailed, record) => firstAttempt(record)
      case other => fail(s"not a rerun for plan_failed: $other")
    writes.get() shouldBe 2
    h.runs(EngineInstruments.Replanned) shouldBe 1.0
    h.runs(EngineInstruments.Rerun) shouldBe 1.0
    h.pinned.asScala.toList shouldBe List(RunId)
    h.nodes.taskCalls.asScala.count(_._2.stage.exists(_.run != RunId)) shouldBe 0
    h.allReleased shouldBe true
    h.callers.busy("acme", "alice") shouldBe false
    eventually(h.pins.runIds shouldBe empty)
  }

  it should "pin the snapshot for its second attempt before the first attempt's pin is released" in {
    val writes  = new java.util.concurrent.atomic.AtomicInteger(0)
    val replans = new Replans(replanned(Graph, Facts))
    val h       = new Harness(
      writer = writerThen(writes, Graph),
      task = overrunIn(writes, Set(1)),
      graph = Partials,
      facts = PartialsFacts,
      replanner = Some(replans.replanner)
    )
    h.run() match
      case SplitRunResult.Answered(_, close, _, _, _) => close()
      case other                                      => fail(s"not answered: $other")
    val second = "0" * 31 + "1"
    eventually(
      h.pinCalls.asScala.toList shouldBe
        List(s"pin $RunId", s"pin $second", s"unpin $RunId", s"unpin $second")
    )
  }

  "EngineRunner" should "write, open, run every task as the caller, relay the final stage and close every node" in {
    val h = new Harness()
    h.run() match
      case SplitRunResult.Answered(value, close, coordinator, latency, record) =>
        value shouldBe "rows"
        coordinator.nodeId shouldBe "n0"
        latency shouldBe 15L
        // The writer on the coordinator after the pool's USE; every other call with none.
        val system = h.nodes.systemCalls.asScala.toList
        system.head._1 shouldBe "n0"
        system.head._2 shouldBe Some("USE lake.main")
        system.head._3 should startWith("SELECT stage, task, sql FROM system.main.qod_plan_write(")
        system.tail.map(_._2).distinct shouldBe List(None)
        // Every node receives e0's partitions it owns; the coordinator also receives the gather.
        h.nodes.calls("qod_exchange_open").sorted shouldBe List("n0", "n1", "n2")
        val opens = system.filter(_._3.contains("qod_exchange_open(")).map(c => c._1 -> c._3).toMap
        opens("n0") should include("'open:n0:0,1'")
        opens("n1") should include("'open:n1:0'")
        opens("n2") should include("'open:n2:0'")
        // Sixteen tasks, each once, as the caller holding its stage's directive.
        val tasks = h.nodes.taskCalls.asScala.toList
        tasks.map(_._3).sorted shouldBe
          ((0 until 8).map(t => s"S0T$t") ++ (0 until 8).map(t => s"S1T$t")).sorted
        tasks.map(_._2.copy(stage = None)).distinct shouldBe List(Alice)
        tasks.forall(_._2.stage.exists(_.run == RunId)) shouldBe true
        // Stage 1's task t runs where partition t of e0 is received, and reads what each node sent
        // there: one row per leaf task it ran, its tasks' answers added.
        val leafs = tasks.filter(_._3.startsWith("S0")).groupMapReduce(_._1)(_ => 1L)(_ + _)
        leafs.values.sum shouldBe 8L
        val leafSenders = leafs.toList.sorted.map((n, rows) => StageSender(n, rows))
        tasks.filter(_._3.startsWith("S1")).foreach { (n, p, sql) =>
          val t = sql.drop(3).toInt
          n shouldBe s"n${t % 3}"
          p.stage.get.reads shouldBe List(StageReceive(0, t, leafSenders))
        }
        h.finalSent.asScala.toList.map(f => (f._1, f._2)) shouldBe List("n0" -> "S2T0")
        h.finalSent.asScala.head._3.stage.get.reads shouldBe List(
          StageReceive(
            1,
            0,
            List(StageSender("n0", 3L), StageSender("n1", 3L), StageSender("n2", 2L))
          )
        )
        record.fragments shouldBe 3
        record.tasks.count(_.mode == EngineRun.StageTask) shouldBe 16
        record.tasks.last shouldBe StatementTask("n0", EngineRun.FinalTask, 15L, StatementTask.Ok)
        h.allReleased shouldBe true
        // The snapshot stays pinned while the final stage scans its tables and its answer is open.
        h.pinned.asScala.toList shouldBe List(RunId)
        h.pinsAtFinal.get shouldBe Set(RunId)
        h.pins.runIds shouldBe Set(RunId)
        // The workers close once the stages end; the coordinator holds the answer's rows.
        h.nodes.calls("qod_exchange_close").sorted shouldBe List("n1", "n2")
        h.callers.busy("acme", "alice") shouldBe true
        close()
        h.callers.busy("acme", "alice") shouldBe false
        eventually(h.nodes.calls("qod_exchange_close").sorted shouldBe List("n0", "n1", "n2"))
        eventually(h.pins.runIds shouldBe empty)
        h.runs(EngineInstruments.Completed) shouldBe 1.0
        h.tasks(StatementTask.Ok) shouldBe 17.0
      case other => fail(s"not answered: $other")
  }

  it should "record a profile of the run: every task under a stage of the graph, the final task last" in {
    val h = new Harness()
    h.run() match
      case SplitRunResult.Answered(_, close, _, _, record) =>
        close()
        val p = record.profile.getOrElse(fail("no profile"))
        p.stages.map(s => (s.id, s.tasks, s.isFinal)) shouldBe
          Graph.stages.map(s => (s.id, s.tasks, s.id == Graph.finalStage))
        p.tasks.size shouldBe 17
        p.tasks.map(_.stage).toSet shouldBe Set(0, 1, 2)
        p.tasks.last.stage shouldBe Graph.finalStage
        p.tasks.last.rows shouldBe None
        p.tasks.filter(_.stage != Graph.finalStage).forall(_.rows.isDefined) shouldBe true
        p.tasks.forall(t => t.startMs >= 0L && t.durationMs > 0L) shouldBe true
        p.tasks.forall(_.status == StatementTask.Ok) shouldBe true
        // Every producer sends 1 MiB to each partition it writes: e0 has 8 partitions per leaf
        // task, e1 one per stage 1 task.
        p.exchanges.map(_.bytes) shouldBe List(64L << 20, 8L << 20)
        p.exchanges.map(_.wireBytes) shouldBe List(Some(16L << 20), Some(2L << 20))
        p.wallMs should be > 0L
        RunProfile.json(p) should not include Sql
      case other => fail(s"not answered: $other")
  }

  it should "record no profile for a policy holder" in {
    val h = new Harness(shapeShown = false)
    h.run() match
      case SplitRunResult.Answered(_, close, _, _, record) =>
        close()
        record.profile shouldBe None
      case other => fail(s"not answered: $other")
  }

  it should "record the cancelled tasks of a killed run in its profile" in {
    val h = new Harness(task = (_, _, _) => IO.never, killed = IO.sleep(100.millis))
    h.run() match
      case SplitRunResult.Killed(record) =>
        val p = record.profile.getOrElse(fail("no profile"))
        p.tasks should not be empty
        p.tasks.map(_.status).distinct shouldBe List(StatementTask.Cancelled)
        p.tasks.forall(_.startMs >= 0L) shouldBe true
      case other => fail(s"not killed: $other")
  }

  it should "end with plan_drift or plan_refused when the writer refuses, logging only the codes that mean a bad spec" in {
    val appender = new ListAppender[ILoggingEvent]
    val logger   = LoggerFactory.getLogger(classOf[EngineRunner]).asInstanceOf[LogbackLogger]
    appender.start()
    logger.addAppender(appender)
    try
      val drift = new Harness(writer = IO.pure(SystemRows.Refused("QoD: plan_drift: secret")))
      drift.run() shouldBe SplitRunResult.NotStarted(EngineReasons.PlanDrift)
      val bad = new Harness(writer = IO.pure(SystemRows.Refused("QoD: bad spec: secret")))
      bad.run() shouldBe SplitRunResult.NotStarted(SplitDecider.PlanRefused)
      for h <- List(drift, bad) do
        h.nodes.calls("qod_exchange_open") shouldBe empty
        h.nodes.taskCalls shouldBe empty
        h.allReleased shouldBe true
        h.callers.busy("acme", "alice") shouldBe false
        h.pinned shouldBe empty
      val logged = appender.list.asScala.toList.map(_.getFormattedMessage)
      logged shouldBe List("engine run: the writer refused the manager's spec: bad_spec")
      bad.registry
        .counter(
          EngineInstruments.WriterRefusals,
          "tenant",
          "acme",
          "pool",
          "bi",
          "code",
          "bad_spec"
        )
        .count() shouldBe 1.0
      drift.cooled shouldBe false
      bad.cooled shouldBe true
    finally logger.detachAppender(appender)
  }

  it should "end with timeout, never cooling the shape, when the writer outlasts its bound" in {
    val h = new Harness(writer = IO.pure(SystemRows.TimedOut))
    h.run() shouldBe SplitRunResult.NotStarted(SplitDecider.Timeout)
    h.nodes.calls("qod_exchange_open") shouldBe empty
    h.allReleased shouldBe true
    h.cooled shouldBe false
  }

  it should "stop at the writer when the statement is killed" in {
    val h = new Harness(writer = IO.never, killed = IO.sleep(50.millis))
    h.run() shouldBe SplitRunResult.Killed(SplitRecord(0, Nil))
    h.nodes.calls("qod_exchange_open") shouldBe empty
    h.allReleased shouldBe true
    h.callers.busy("acme", "alice") shouldBe false
    h.runs(EngineInstruments.Failed) shouldBe 1.0
  }

  it should "end with exchange_open_failed when a node does not open, closing every node" in {
    val h = new Harness(open =
      n =>
        IO.pure(
          if n == "n2" then SystemRows.Refused("QoD: exchange open refused: secret")
          else SystemRows.Answered(Nil)
        )
    )
    h.run() shouldBe SplitRunResult.Rerun(EngineReasons.ExchangeOpen, SplitRecord(3, Nil))
    h.nodes.taskCalls shouldBe empty
    h.nodes.calls("qod_exchange_close").sorted shouldBe List("n0", "n1", "n2")
    h.allReleased shouldBe true
    h.pins.runIds shouldBe empty
    h.callers.busy("acme", "alice") shouldBe false
    h.cooled shouldBe true
    h.runs(EngineInstruments.Rerun) shouldBe 1.0
  }

  it should "end with timeout, never cooling the shape, when an open outlasts its bound, unless another node refused" in {
    val slow = new Harness(open =
      n => IO.pure(if n == "n2" then SystemRows.TimedOut else SystemRows.Answered(Nil))
    )
    slow.run() shouldBe SplitRunResult.Rerun(EngineReasons.Timeout, SplitRecord(3, Nil))
    slow.nodes.taskCalls shouldBe empty
    slow.nodes.calls("qod_exchange_close").sorted shouldBe List("n0", "n1", "n2")
    slow.allReleased shouldBe true
    slow.cooled shouldBe false
    val refused = new Harness(open =
      n =>
        IO.pure(n match
          case "n1" => SystemRows.TimedOut
          case "n2" => SystemRows.Refused("QoD: exchange open refused: secret")
          case _    => SystemRows.Answered(Nil))
    )
    refused.run() shouldBe SplitRunResult.Rerun(EngineReasons.ExchangeOpen, SplitRecord(3, Nil))
    refused.cooled shouldBe true
  }

  it should "end at the first task that does not answer, cancelling the tasks still running" in {
    val h = new Harness(task =
      (n, p, sql) =>
        if sql == "S0T1" then
          IO.sleep(50.millis).as(TaskAnswer.Ended(EngineReasons.ExchangeIncomplete))
        else if sql == "S0T0" then IO.pure(sentAll(p))
        else IO.never
    )
    h.run() match
      case SplitRunResult.Rerun(reason, record) =>
        reason shouldBe EngineReasons.ExchangeIncomplete
        // S0T0 answered and its node took S0T3; S0T2 and S0T3 were still running.
        record.tasks.map(_.status).sorted shouldBe
          List(
            StatementTask.Cancelled,
            StatementTask.Cancelled,
            StatementTask.Failed,
            StatementTask.Ok
          )
      case other => fail(s"not a rerun: $other")
    h.finalSent shouldBe empty
    h.nodes.calls("qod_exchange_close").sorted shouldBe List("n0", "n1", "n2")
    h.allReleased shouldBe true
    h.callers.busy("acme", "alice") shouldBe false
    h.cooled shouldBe true
    h.tasks(StatementTask.Cancelled) shouldBe 2.0
  }

  it should "end with task_refused, never cooling the shape, when the node refuses the caller" in {
    val h = new Harness(task = (_, _, _) => IO.pure(TaskAnswer.Ended(EngineReasons.TaskRefused)))
    h.run() match
      case SplitRunResult.Rerun(EngineReasons.TaskRefused, record) =>
        record.tasks.map(_.status) should contain(StatementTask.Refused)
      case other => fail(s"not a refusal: $other")
    h.cooled shouldBe false
  }

  it should "end with run_timeout, cooling the shape, when the stages outlast QOD_ENGINE_RUN_TIMEOUT_SEC" in {
    val h = new Harness(task = (_, _, _) => IO.never, engine = EngineConfig(runTimeoutSec = 1))
    h.run() match
      case SplitRunResult.Rerun(EngineReasons.RunTimeout, record) =>
        record.tasks.map(_.status).distinct shouldBe List(StatementTask.Cancelled)
      case other => fail(s"not a run timeout: $other")
    h.nodes.calls("qod_exchange_close").sorted shouldBe List("n0", "n1", "n2")
    h.allReleased shouldBe true
    h.cooled shouldBe true
  }

  /** A run of [[Partials]], whose gather closes a partial aggregate. */
  private def partials(
      task: (String, NodePrincipal, String) => IO[TaskAnswer] = (_, p, _) => IO.pure(sentAll(p)),
      plannedBytes: Map[Int, Double] = Map.empty,
      bytesRead: Option[Long] = Some(4L << 30),
      readBytes: Option[Long] = None,
      engine: EngineConfig = EngineConfig(),
      shapeShown: Boolean = true,
      closeReports: String => Option[String] = _ => None
  ): Harness =
    new Harness(
      writer = IO.pure(SystemRows.Answered(written(Partials))),
      task = task,
      plannedBytes = plannedBytes,
      bytesRead = bytesRead,
      readBytes = readBytes,
      engine = engine,
      graph = Partials,
      facts = PartialsFacts,
      shapeShown = shapeShown,
      closeReports = closeReports
    )

  it should "end with gather_overrun and log a WARN at the first answer taking a gather closing a partial aggregate past its limit" in {
    // e1, the gather of stage 1's partials into the final stage, priced at 1 MB in a statement
    // reading 4 GiB: its limit is the 1 GiB floor. Stage 1's first task sends e1 2 GiB, its others
    // never answer. e0, a broadcast, stays within broadcastMaxBytes. A short run timeout ends a run
    // the guard misses with run_timeout, which fails the match.
    val appender = new ListAppender[ILoggingEvent]
    val logger   = LoggerFactory.getLogger(classOf[EngineRunner]).asInstanceOf[LogbackLogger]
    val level    = logger.getLevel
    appender.start()
    logger.addAppender(appender)
    logger.setLevel(ch.qos.logback.classic.Level.WARN)
    try
      val h = partials(
        task = (_, p, sql) =>
          if sql.startsWith("S0") then IO.pure(sentAll(p))
          else if sql == "S1T0" then IO.pure(sending(p, 2L << 30))
          else IO.never,
        plannedBytes = Map(0 -> 1.0e6, 1 -> 1.0e6),
        engine = EngineConfig(runTimeoutSec = 2)
      )
      h.run() match
        case SplitRunResult.Rerun(EngineReasons.GatherOverrun, record) =>
          record.tasks.count(_.status == StatementTask.Ok) shouldBe 6
          record.tasks.count(_.status == StatementTask.Cancelled) shouldBe 2
          record.tasks.map(_.mode).distinct shouldBe List(EngineRun.StageTask)
        case other => fail(s"not a gather overrun: $other")
      h.finalSent shouldBe empty
      h.nodes.calls("qod_exchange_close").sorted shouldBe List("n0", "n1", "n2")
      h.allReleased shouldBe true
      h.callers.busy("acme", "alice") shouldBe false
      // A first attempt priced with no learned size taught the shape: no cool-down.
      h.cooled shouldBe false
      val warned =
        appender.list.asScala.toList.filter(_.getLevel == ch.qos.logback.classic.Level.WARN)
      warned.map(_.getFormattedMessage) shouldBe List(
        s"engine run $RunId: gather 1 received ${2L << 30} bytes, past its limit of ${1L << 30}" +
          " bytes; the statement reruns on one node"
      )
    finally
      logger.detachAppender(appender)
      logger.setLevel(level)
  }

  it should "never judge a gather its producer runs whole, however far past its plan" in {
    // q01's gather e1 is fed by stage 1, which runs its aggregate's final whole: 8 x 2 GiB into it,
    // priced at 1 MB, still answers.
    val h = new Harness(
      task = (_, p, _) => IO.pure(sending(p, 2L << 30)),
      plannedBytes = Map(0 -> 1.0e6, 1 -> 1.0e6)
    )
    h.run() shouldBe a[SplitRunResult.Answered[?]]
    h.finalSent.size shouldBe 1
  }

  it should "answer when every gather stays within its limit, however far past its plan" in {
    // e1 receives eight answers of 1 MiB: 8 MiB, far past 8 x 1 byte, within the 1 GiB floor.
    val h = partials(plannedBytes = Map(0 -> 1.0, 1 -> 1.0))
    h.run() shouldBe a[SplitRunResult.Answered[?]]
    h.finalSent.size shouldBe 1
  }

  it should "answer when a gather holds less than a quarter of the bytes the plan reads" in {
    // 8 x 2 GiB = 16 GiB into e1 against the 128 GiB the plan reads: within its 32 GiB limit.
    val h = partials(
      task =
        (_, p, sql) => IO.pure(if sql.startsWith("S0") then sentAll(p) else sending(p, 2L << 30)),
      plannedBytes = Map(1 -> 1.0e6),
      readBytes = Some(128L << 30)
    )
    h.run() shouldBe a[SplitRunResult.Answered[?]]
  }

  it should "judge a gather by the bytes its plan reads, which a key range narrowed, not the whole facts" in {
    // The decision measured 128 GiB, the whole facts; the plan, narrowed by a key range, reads 16
    // GiB: e1's limit is a quarter of the 16 GiB, 4 GiB, not of the 128 GiB (32 GiB). Stage 1's
    // first task sends e1 5 GiB, its others never answer. A short run timeout ends a run the guard
    // misses with run_timeout, which fails the match.
    val appender = new ListAppender[ILoggingEvent]
    val logger   = LoggerFactory.getLogger(classOf[EngineRunner]).asInstanceOf[LogbackLogger]
    val level    = logger.getLevel
    appender.start()
    logger.addAppender(appender)
    logger.setLevel(ch.qos.logback.classic.Level.WARN)
    try
      val h = partials(
        task = (_, p, sql) =>
          if sql.startsWith("S0") then IO.pure(sentAll(p))
          else if sql == "S1T0" then IO.pure(sending(p, 5L << 30))
          else IO.never,
        plannedBytes = Map(0 -> 1.0e6, 1 -> 1.0e6),
        bytesRead = Some(128L << 30),
        readBytes = Some(16L << 30),
        engine = EngineConfig(runTimeoutSec = 2)
      )
      h.run() match
        case SplitRunResult.Rerun(EngineReasons.GatherOverrun, _) => ()
        case other => fail(s"not a gather overrun: $other")
      // A first attempt priced with no learned size taught the shape: no cool-down.
      h.cooled shouldBe false
      appender.list.asScala.toList
        .filter(_.getLevel == ch.qos.logback.classic.Level.WARN)
        .map(_.getFormattedMessage) shouldBe List(
        s"engine run $RunId: gather 1 received ${5L << 30} bytes, past its limit of ${4L << 30}" +
          " bytes; the statement reruns on one node"
      )
    finally
      logger.detachAppender(appender)
      logger.setLevel(level)
  }

  it should "never judge a gather the plan holds no figure for" in {
    // Stage 1 sends e1 8 x 2 GiB; stage 0 keeps its broadcast e0 within broadcastMaxBytes.
    val h = partials(task =
      (_, p, sql) => IO.pure(if sql.startsWith("S0") then sentAll(p) else sending(p, 2L << 30))
    )
    h.run() shouldBe a[SplitRunResult.Answered[?]]
  }

  it should "end with broadcast_overrun and log a WARN at the first answer taking a broadcast past broadcastMaxBytes" in {
    // q03's e0, a broadcast from stage 0 (5 tasks): its first task sends 2 GiB, past the 1 GiB of
    // QOD_ENGINE_BROADCAST_MAX_BYTES; its others never answer. No reader starts. A short run timeout
    // ends a run the guard misses with run_timeout, which fails the match.
    val appender = new ListAppender[ILoggingEvent]
    val logger   = LoggerFactory.getLogger(classOf[EngineRunner]).asInstanceOf[LogbackLogger]
    val level    = logger.getLevel
    appender.start()
    logger.addAppender(appender)
    logger.setLevel(ch.qos.logback.classic.Level.WARN)
    try
      val h = partials(
        task = (_, p, sql) => if sql == "S0T0" then IO.pure(sending(p, 2L << 30)) else IO.never,
        plannedBytes = Map.empty,
        engine = EngineConfig(runTimeoutSec = 2)
      )
      h.run() match
        case SplitRunResult.Rerun(EngineReasons.BroadcastOverrun, record) =>
          record.tasks.count(_.status == StatementTask.Ok) shouldBe 1
        case other => fail(s"not a broadcast overrun: $other")
      h.nodes.taskCalls.asScala.toList.map(_._3).filter(_.startsWith("S1")) shouldBe empty
      h.finalSent shouldBe empty
      h.allReleased shouldBe true
      // A first attempt priced with no learned size taught the shape: no cool-down.
      h.cooled shouldBe false
      appender.list.asScala.toList
        .filter(_.getLevel == ch.qos.logback.classic.Level.WARN)
        .map(_.getFormattedMessage) shouldBe List(
        s"engine run $RunId: broadcast 0 received ${2L << 30} bytes, past its limit of ${1L << 30}" +
          " bytes; the statement reruns on one node"
      )
    finally
      logger.detachAppender(appender)
      logger.setLevel(level)
  }

  it should "cool the shape after an overrun only when its run taught it nothing, as a policy holder's" in {
    // The same broadcast overrun as above, by a principal holding column or row policies: the run
    // teaches nothing, so its next run would overrun again, and the shape cools down.
    val h = partials(
      task = (_, p, sql) => if sql == "S0T0" then IO.pure(sending(p, 2L << 30)) else IO.never,
      engine = EngineConfig(runTimeoutSec = 2),
      shapeShown = false
    )
    h.run() match
      case SplitRunResult.Rerun(EngineReasons.BroadcastOverrun, _) => succeed
      case other => fail(s"not a broadcast overrun: $other")
    h.learned.of(Key, "shape", PartialsFacts) shouldBe empty
    h.cooled shouldBe true
  }

  it should "cool the shape after an overrun only of an operator its plan priced from a learned correction" in {
    // The same broadcast overrun of e0, with a plan an earlier run of the shape corrected. On the
    // root feeding e0, learning did not cure it, so the shape cools down; on another operator only,
    // the overrun taught e0's root, and it does not.
    val root  = Partials.stage(Partials.exchange(0).from).root
    val other =
      PartialsFacts.operators
        .map(_.id)
        .find(id => id != root && id != Measured.counted(PartialsFacts, root))
        .get
    def overrunWith(learned: Int): Harness =
      val h = new Harness(
        writer = IO.pure(SystemRows.Answered(written(Partials))),
        task = (_, p, sql) => if sql == "S0T0" then IO.pure(sending(p, 2L << 30)) else IO.never,
        engine = EngineConfig(runTimeoutSec = 2),
        graph = Partials,
        facts = PartialsFacts,
        sizes =
          Some(Sizes(PartialsFacts, corrections = Map(learned -> Correction(rows = Some(2.0)))))
      )
      h.run() match
        case SplitRunResult.Rerun(EngineReasons.BroadcastOverrun, _) => h
        case other => fail(s"not a broadcast overrun: $other")
    overrunWith(root).cooled shouldBe true
    overrunWith(other).cooled shouldBe false
  }

  it should "let a broadcast run past broadcastMaxBytes within eight times its planned bytes" in {
    // e0 priced at 512 MiB: its limit is 4 GiB, so a first task sending 2 GiB, past the 1 GiB of
    // QOD_ENGINE_BROADCAST_MAX_BYTES, ends nothing, and the run answers.
    val h = partials(
      task = (_, p, sql) => IO.pure(if sql == "S0T0" then sending(p, 2L << 30) else sentAll(p)),
      plannedBytes = Map(0 -> (512L << 20).toDouble)
    )
    h.run() match
      case SplitRunResult.Answered(_, close, _, _, _) => close()
      case other                                      => fail(s"not answered: $other")
    h.runs(EngineInstruments.Completed) shouldBe 1.0
    h.meters(SplitInstruments.Fallbacks) shouldBe empty
  }

  it should "start no reader once a broadcast overruns, even when every producer answered" in {
    // Every task of stage 0 answers at once, the first with 2 GiB and the others with 1 MiB each:
    // whichever answer takes e0 past the limit, the guard ends the run before stage 1, its reader,
    // starts. Without the guard stage 1 would start, and the short run timeout would end it.
    val h = partials(
      task = (_, p, sql) =>
        if sql == "S0T0" then IO.pure(sending(p, 2L << 30))
        else if sql.startsWith("S0") then IO.pure(sending(p, 1L << 20))
        else IO.never,
      plannedBytes = Map.empty,
      engine = EngineConfig(runTimeoutSec = 2)
    )
    h.run() match
      case SplitRunResult.Rerun(EngineReasons.BroadcastOverrun, _) => succeed
      case other => fail(s"not a broadcast overrun: $other")
    h.nodes.taskCalls.asScala.toList.map(_._3).filter(_.startsWith("S1")) shouldBe empty
    h.finalSent shouldBe empty
    h.allReleased shouldBe true
  }

  it should "teach what an answered run measured of its stages' roots, for its shape" in {
    // Every task sends 2048 rows of 1 MiB to each partition, from one chunk collection: 2048 rows
    // per collection, enough for a width.
    val h = new Harness(task =
      (_, p, _) => IO.pure(sending(p, 1L << 20, rows = 2048L, collections = Some(1L)))
    )
    h.answeredAndClosed()
    eventually(h.learned.of(Key, "shape", Facts) should not be empty)
    val roots   = Graph.stages.filter(_.outputs.nonEmpty).map(_.root).toSet
    val learned = h.learned.of(Key, "shape", Facts)
    roots.subsetOf(learned.keySet) shouldBe true
    // Stage 1's root, the projection op 3, run whole: only its observation teaches op 3, its 8 MiB
    // over 16,384 rows.
    learned.get(3).flatMap(_.rowBytes) shouldBe Some(512.0)
  }

  it should "teach no width from producers that did not say what chunk collections they opened" in {
    // The same answers from earlier nodes, with no count: the rows are taught, no width.
    val h = new Harness(task = (_, p, _) => IO.pure(sending(p, 1L << 20, rows = 2048L)))
    h.answeredAndClosed()
    eventually(h.learned.of(Key, "shape", Facts) should not be empty)
    val learned = h.learned.of(Key, "shape", Facts)
    learned.values.flatMap(_.rowBytes) shouldBe empty
    // Op 3 had nothing but its width to learn; op 1 still learns the rows it was counted at.
    learned.get(3) shouldBe None
    learned.get(1).flatMap(_.rows) shouldBe defined
  }

  it should "teach nothing from a policy holder's run" in {
    val h = new Harness(shapeShown = false)
    h.answeredAndClosed()
    h.lessons shouldBe empty
    h.learned.of(Key, "shape", Facts) shouldBe Map.empty
  }

  it should "teach over the sizes its plan was searched with, not DuckDB's estimates" in {
    // A run of the shape learned that op 0, the get, outputs 4 rows (DuckDB: 12035): the plan
    // assumes op 1, the aggregate of 5 groups DuckDB counts, at min(5, 4) = 4 rows, and its
    // partials from stage 0's 8 tasks at min(4, rows x 8) = 4. The run measures op 1 at 24 rows
    // (stage 1's 8 answers of 3 rows, through two projections) and its partials at 64 (stage 0's 8
    // tasks, 8 partitions each): factors 24 / 4 = 6 and 64 / 4 = 16. DuckDB's estimates would
    // teach 24 / 5 = 4.8 and 64 / min(12035, 8 x 8) = 1; without stage 1's observation, its
    // partials alone would bound op 1 at 64 / 8 = 8 rows, a factor of 2.
    val h = new Harness(
      task = (_, p, sql) =>
        IO.pure(if sql.startsWith("S1") then sending(p, 1L << 20, rows = 3L) else sentAll(p)),
      sizes = Some(Sizes(Facts, corrections = Map(0 -> Correction(rows = Some(4.0 / 12035)))))
    )
    h.answeredAndClosed()
    eventually(h.learned.of(Key, "shape", Facts) should not be empty)
    val op1 = h.learned.of(Key, "shape", Facts).getOrElse(1, fail("op 1 not taught"))
    op1.rows.getOrElse(fail("no rows")) shouldBe 6.0 +- 1e-9
    op1.partial.getOrElse(fail("no partial")) shouldBe 16.0 +- 1e-9
  }

  it should "teach nothing from a run that failed, though a stage answered whole" in {
    val h = new Harness(task =
      (_, p, sql) =>
        IO.pure(
          if sql.startsWith("S0") then sentAll(p) else TaskAnswer.Ended(EngineReasons.TaskFailed)
        )
    )
    h.run() match
      case SplitRunResult.Rerun(EngineReasons.TaskFailed, _) => ()
      case other                                             => fail(s"not a failed task: $other")
    h.lessons shouldBe empty
    h.learned.of(Key, "shape", Facts) shouldBe Map.empty
  }

  it should "teach nothing from a run killed after a stage answered whole" in {
    val h = new Harness(
      task = (_, p, sql) => if sql.startsWith("S0") then IO.pure(sentAll(p)) else IO.never,
      killed = IO.sleep(300.millis)
    )
    h.run() shouldBe a[SplitRunResult.Killed]
    h.lessons shouldBe empty
    h.learned.of(Key, "shape", Facts) shouldBe Map.empty
  }

  it should "teach nothing from a statement with no shape" in {
    val h = new Harness(shape = None)
    h.answeredAndClosed()
    // Counted after what it would teach: the attempt's teaching has ended.
    eventually(h.reports("unreported") shouldBe Graph.taskCount.toDouble)
    h.lessons shouldBe empty
  }

  it should "teach what a run measured before its gather overran" in {
    val h = partials(
      task = (_, p, sql) =>
        if sql.startsWith("S0") then IO.pure(sentAll(p))
        else if sql == "S1T0" then IO.pure(sending(p, 2L << 30))
        else IO.never,
      plannedBytes = Map(0 -> 1.0e6, 1 -> 1.0e6),
      engine = EngineConfig(runTimeoutSec = 2)
    )
    h.run() match
      case SplitRunResult.Rerun(EngineReasons.GatherOverrun, _) => ()
      case other => fail(s"not a gather overrun: $other")
    // Stage 0's get (op 2) answered whole; the gather's producer, op 7, is a top-n's partial,
    // which teaches nothing.
    val learned = h.learned.of(Key, "shape", PartialsFacts)
    learned.get(2).flatMap(_.rows) shouldBe defined
    learned.get(7) shouldBe None
  }

  /** Every task of `graph` (q01's by default) that `keep` holds reported at `rows` per operator,
    * all in `n0`'s close answer.
    */
  private def reporting(
      rows: Long,
      keep: TaskEntry => Boolean = _ => true,
      facts: PlanFacts = Facts,
      graph: StageGraph = Graph
  ): String => Option[String] =
    node =>
      Option.when(node == "n0")(
        TaskReportFixture.json(
          TaskReportFixture.entries(facts, graph, (_, _, _) => rows).filter(keep)
        )
      )

  /** The report entries of stage `s`'s tasks. */
  private def ofStage(s: Int): TaskEntry => Boolean = {
    case TaskEntry.Reported(r) => r.stage == s
    case _                     => false
  }

  /** What [[reporting]] at 1234 rows answers of `keep`'s tasks, as [[InStage]] measures it. */
  private def reportedOf(
      keep: TaskEntry => Boolean,
      facts: PlanFacts = Facts,
      graph: StageGraph = Graph
  ): InStage.Result =
    InStage.measure(
      facts,
      graph,
      TaskReportFixture.entries(facts, graph, (_, _, _) => 1234L).filter(keep)
    )

  /** What an attempt that teaches no exchange figure teaches of `keep`'s reports. */
  private def inStageOnly(keep: TaskEntry => Boolean): Map[Int, Correction] =
    Measured.corrections(Facts, Sizes(Facts), Nil, reportedOf(keep))

  private def stageAndTask(sql: String): (Int, Int) =
    (sql.drop(1).takeWhile(_ != 'T').toInt, sql.dropWhile(_ != 'T').drop(1).toInt)

  "a run whose shape is shown" should "ask every task to measure itself, by its stage and index" in {
    val h = new Harness()
    h.run() match
      case SplitRunResult.Answered(_, close, _, _, _) => close()
      case other                                      => fail(s"not answered: $other")
    h.nodes.taskCalls.asScala.toList should not be empty
    h.nodes.taskCalls.asScala.toList.foreach { (_, p, sql) =>
      val (s, t) = stageAndTask(sql)
      p.stage.flatMap(_.measure) shouldBe Some(StageMeasure(s, t))
    }
    h.finalSent.asScala.head._3.stage.flatMap(_.measure) shouldBe Some(StageMeasure(2, 0))
  }

  it should "ask no task of a policy holder's run to measure, and count nothing" in {
    val h = new Harness(shapeShown = false, closeReports = reporting(1234L))
    h.run() match
      case SplitRunResult.Answered(_, close, _, _, _) => close()
      case other                                      => fail(s"not answered: $other")
    h.nodes.taskCalls.asScala.toList.forall(_._2.stage.forall(_.measure.isEmpty)) shouldBe true
    h.finalSent.asScala.head._3.stage.flatMap(_.measure) shouldBe None
    eventually(h.nodes.calls("qod_exchange_close").distinct.size shouldBe 3)
    h.meters(EngineInstruments.TaskReports) shouldBe empty
    h.meters(EngineInstruments.MeasuredOperators) shouldBe empty
    h.lessons shouldBe empty
  }

  it should "ask no task to measure while the engine's measure setting is off, and teach only what its exchanges sent" in {
    // Its closes answer reports all the same: none is kept, nothing in-stage teaches or is counted.
    val off = new Harness(engine = EngineConfig(measure = false), closeReports = reporting(1234L))
    off.answeredAndClosed()
    off.nodes.taskCalls.asScala.toList should not be empty
    off.nodes.taskCalls.asScala.toList.forall(_._2.stage.forall(_.measure.isEmpty)) shouldBe true
    off.finalSent.asScala.head._3.stage.flatMap(_.measure) shouldBe None
    // What the exchanges alone teach: the same run, measuring, whose closes answer no report.
    val bare = new Harness()
    bare.answeredAndClosed()
    eventually(bare.lessons.size shouldBe 1)
    eventually(off.lessons.size shouldBe 1)
    off.lessons.asScala.toList shouldBe bare.lessons.asScala.toList
    off.meters(EngineInstruments.TaskReports) shouldBe empty
    off.meters(EngineInstruments.MeasuredOperators) shouldBe empty
  }

  it should "teach the rows its closes reported with what its exchanges sent, once, after its answer is closed" in {
    val h        = new Harness(closeReports = reporting(1234L))
    val expected = reportedOf(_ => true)
    expected.rows should not be empty
    // What the exchanges alone teach: the same run with no report.
    val bare = new Harness()
    bare.answeredAndClosed()
    eventually(bare.lessons.size shouldBe 1)
    val exchanged = bare.lessons.asScala.head._2.keySet
    exchanged should not be empty
    h.run() match
      case SplitRunResult.Answered(_, close, _, _, _) =>
        // Nothing before the answer is closed: its closes have not ended.
        h.lessons shouldBe empty
        close()
      case other => fail(s"not answered: $other")
    def count(name: String, outcome: String) =
      h.registry.counter(name, "tenant", "acme", "pool", "bi", "outcome", outcome).count()
    // Counted after it taught: once counted, its teaching has ended.
    eventually(count(EngineInstruments.TaskReports, "reported") shouldBe 17.0)
    h.lessons.size shouldBe 1
    val taught = h.lessons.asScala.head._2.keySet
    expected.rows.keySet.subsetOf(taught) shouldBe true
    exchanged.subsetOf(taught) shouldBe true
    count(EngineInstruments.TaskReports, "unreported") shouldBe 0.0
    count(EngineInstruments.MeasuredOperators, "matched") shouldBe expected.matched.toDouble
    count(EngineInstruments.MeasuredOperators, "unmatched") shouldBe expected.unmatched.toDouble
  }

  it should "count each task it ran with no report as unreported, the final task included" in {
    // The final stage's task ran and its node answered no report for it.
    val producers: TaskEntry => Boolean = {
      case TaskEntry.Reported(r) => r.stage != Graph.finalStage
      case _                     => false
    }
    val h = new Harness(closeReports = reporting(1234L, producers))
    h.run() match
      case SplitRunResult.Answered(_, close, _, _, _) => close()
      case other                                      => fail(s"not answered: $other")
    def count(outcome: String) =
      h.registry
        .counter(EngineInstruments.TaskReports, "tenant", "acme", "pool", "bi", "outcome", outcome)
        .count()
    eventually(count("reported") shouldBe 16.0)
    count("unreported") shouldBe 1.0
  }

  it should "teach a killed attempt's reported stages once, and no exchange figure" in {
    val h = new Harness(
      task = (_, p, sql) => if sql.startsWith("S0") then IO.pure(sentAll(p)) else IO.never,
      killed = IO.sleep(300.millis),
      closeReports = reporting(1234L, ofStage(0))
    )
    h.run() shouldBe a[SplitRunResult.Killed]
    inStageOnly(ofStage(0)) should not be empty
    h.lessons.asScala.toList shouldBe List("shape" -> inStageOnly(ofStage(0)))
    h.reports("reported") shouldBe reportedOf(ofStage(0)).reported.toDouble
  }

  it should "teach a killed attempt's producing stage whose reader is mid-plan, through its root" in {
    // q03's stage 0 broadcasts its customer read into stage 1's join, under another join: with no
    // exchange observed and stage 1 never run, the read's figure is the root its exchange would
    // have carried, and teaches.
    val h = new Harness(
      writer = IO.pure(SystemRows.Answered(written(Partials))),
      task = (_, p, sql) => if sql.startsWith("S0") then IO.pure(sentAll(p)) else IO.never,
      killed = IO.sleep(300.millis),
      graph = Partials,
      facts = PartialsFacts,
      closeReports = reporting(1234L, ofStage(0), PartialsFacts, Partials)
    )
    h.run() shouldBe a[SplitRunResult.Killed]
    val stage0 = reportedOf(ofStage(0), PartialsFacts, Partials)
    val root   = Partials.stages.head.root
    stage0.roots shouldBe Set(root)
    val taught = Measured.corrections(PartialsFacts, Sizes(PartialsFacts), Nil, stage0)
    taught.keySet should contain(root)
    // Without the root standing for its exchange, the join it feeds is measured by nothing.
    Measured.corrections(PartialsFacts, Sizes(PartialsFacts), Nil, stage0.rows) shouldBe Map.empty
    h.lessons.asScala.toList shouldBe List("shape" -> taught)
  }

  it should "teach a failed attempt's reported stages once, and no exchange figure" in {
    val h = new Harness(
      task = (_, p, sql) =>
        IO.pure(
          if sql.startsWith("S0") then sentAll(p) else TaskAnswer.Ended(EngineReasons.TaskFailed)
        ),
      closeReports = reporting(1234L, ofStage(0))
    )
    h.run() match
      case SplitRunResult.Rerun(EngineReasons.TaskFailed, _) => ()
      case other                                             => fail(s"not a failed task: $other")
    h.lessons.asScala.toList shouldBe List("shape" -> inStageOnly(ofStage(0)))
    h.reports("reported") shouldBe reportedOf(ofStage(0)).reported.toDouble
  }

  it should "teach an attempt a node interrupted once, and no exchange figure" in {
    val h = new Harness(
      task = (_, p, sql) =>
        if sql == "S0T1" then IO.sleep(50.millis).as(TaskAnswer.Interrupted)
        else if sql.startsWith("S0") then IO.pure(sentAll(p))
        else IO.never,
      closeReports = reporting(1234L, ofStage(0))
    )
    h.run() shouldBe a[SplitRunResult.Killed]
    h.lessons.asScala.toList shouldBe List("shape" -> inStageOnly(ofStage(0)))
    h.reports("reported") shouldBe reportedOf(ofStage(0)).reported.toDouble
  }

  it should "teach an attempt whose final stage its node interrupted once, and no exchange figure" in {
    val h = new Harness(
      finalAnswer = _ => IO.pure(NodeOutcome.Permanent("INTERRUPT Error: Interrupted!", 3L)),
      closeReports = reporting(1234L)
    )
    h.run() shouldBe a[SplitRunResult.Killed]
    h.lessons.asScala.toList shouldBe List("shape" -> inStageOnly(_ => true))
    h.reports("reported") shouldBe Graph.taskCount.toDouble
  }

  it should "teach an overrun attempt with no re-plan its exchange figures and its reports, once" in {
    // The fake close answers stage 1's reports although stage 1 never ran (see the re-plan test).
    val stage1 = reportedOf(ofStage(1), PartialsFacts, Partials)
    stage1.rows should not be empty
    // Op 2, stage 0's root, is what the overrun's exchange measures, and no report of stage 1.
    stage1.rows.keySet should not contain 2
    val h = partials(
      task = (_, p, sql) => if sql == "S0T0" then IO.pure(sending(p, 2L << 30)) else IO.never,
      engine = EngineConfig(runTimeoutSec = 2),
      closeReports = reporting(1234L, ofStage(1), PartialsFacts, Partials)
    )
    h.run() match
      case SplitRunResult.Rerun(EngineReasons.BroadcastOverrun, _) => ()
      case other => fail(s"not a broadcast overrun: $other")
    h.lessons.size shouldBe 1
    val taught = h.lessons.asScala.head._2
    taught.get(2).flatMap(_.rows) shouldBe defined
    stage1.rows.keySet.subsetOf(taught.keySet) shouldBe true
    h.reports("reported") shouldBe stage1.reported.toDouble
  }

  it should "teach and count an attempt once when it ends twice" in {
    // The replanner's plan names exchanges of stages it does not hold: the re-plan fails past the
    // first end's teaching, and the attempt ends again as a failed run.
    val writes  = new java.util.concurrent.atomic.AtomicInteger(0)
    val stage1  = reportedOf(ofStage(1), PartialsFacts, Partials)
    val replans = new Replans(replanned(Graph.copy(stages = Nil), Facts))
    val h       = new Harness(
      writer = writerThen(writes, Graph),
      task = overrunIn(writes, Set(1)),
      graph = Partials,
      facts = PartialsFacts,
      replanner = Some(replans.replanner),
      closeReports = reporting(1234L, ofStage(1), PartialsFacts, Partials)
    )
    h.run() match
      case SplitRunResult.Rerun(EngineReasons.TaskFailed, _) => ()
      case other                                             => fail(s"not a failed run: $other")
    replans.measured.size shouldBe 1
    h.lessons.size shouldBe 1
    h.reports("reported") shouldBe stage1.reported.toDouble
  }

  it should "hold its closes' reports until it has taught, an answered attempt's until its answer is closed, then none" in {
    // A worker's close answers every task's report: the workers close as the stages end, before the
    // final stage, and the attempt teaches once its answer is closed.
    val reports = reporting(1234L)
    val h       = new Harness(closeReports = n => if n == "n1" then reports("n0") else None)
    h.run() match
      case SplitRunResult.Answered(_, close, _, _, _) =>
        h.attempts.asScala.toList.map(_.held.exists(_.nonEmpty)) shouldBe List(true)
        close()
      case other => fail(s"not answered: $other")
    eventually(h.reports("reported") shouldBe Graph.taskCount.toDouble)
    eventually(h.attempts.asScala.toList.map(_.held) shouldBe List(None))
    h.lessons.size shouldBe 1
    // A close answering after the teach keeps nothing: nothing would teach it.
    h.attempts.peek().keep(TaskReportFixture.entries(Facts, Graph, (_, _, _) => 1L))
    h.attempts.peek().held shouldBe None
  }

  it should "answer a run cancelled while its final stage waits, and teach once the coordinator's close has answered" in {
    // The cancel lands while the final stage's call, which cannot be cancelled, waits for its
    // answer. On cats-effect 3.7 the run then ends answered: no unmasked step lies between the
    // answer and the end of the attempt, so the cancel is never observed there, and the answer's
    // close (here) is the only close of the coordinator. Pinned: that end, and that the attempt
    // counts and teaches nothing while that close is held and every task once it has answered.
    // Were a runtime to observe the cancel there, the run would end cancelled, closing the answer
    // beside its own close of every node; this case then holds all the same.
    val entered  = Deferred.unsafe[IO, Unit]
    val answer   = Deferred.unsafe[IO, Unit]
    val released = Deferred.unsafe[IO, Unit]
    val h        = new Harness(
      finalAnswer =
        _ => entered.complete(()) *> answer.get.as(NodeOutcome.Ok("rows", 15L, () => ())),
      closeReports = reporting(1234L),
      closeWait = n => if n == "n0" then released.get else IO.unit
    )
    val (counted, cancelled) = (for
      run        <- h.runIO().start
      _          <- entered.get
      cancelling <- run.cancel.start
      _          <- IO.sleep(50.millis)
      _          <- answer.complete(())
      // An answered run's answer is closed as soon as the run ends; a cancelled run's ends once
      // its closes have, so this waits on it apart.
      closing <- run.join.flatMap {
        case Outcome.Succeeded(result) =>
          result.flatMap {
            case SplitRunResult.Answered(_, close, _, _, _) => IO(close()).as(false)
            case other                                      => IO(fail(s"not answered: $other"))
          }
        case _ => IO.pure(true)
      }.start
      // The coordinator's close is held: nothing is counted yet.
      _         <- IO.sleep(300.millis)
      before    <- IO(h.reports("reported") + h.reports("unreported"))
      _         <- released.complete(())
      cancelled <- closing.joinWithNever
      _         <- cancelling.join
    yield (before, cancelled)).unsafeRunSync()
    cancelled shouldBe false
    counted shouldBe 0.0
    eventually(h.reports("reported") shouldBe Graph.taskCount.toDouble)
    h.reports("unreported") shouldBe 0.0
    h.lessons.size shouldBe 1
    eventually(h.allReleased shouldBe true)
  }

  it should "end every later close of a node whose close call throws, and still teach" in {
    // n1's close throws instead of returning its call. Its first close (the workers', once the
    // stages end) logs it; every later one (the answer's close of every node) waits for that
    // close, which must end all the same. Bounded: each close waits uncancelably, so a regression
    // would hang the run, and this fails instead.
    val h     = new Harness(closeThrows = _ == "n1", closeReports = reporting(1234L))
    val ended = h
      .runIO()
      .flatMap {
        case SplitRunResult.Answered(_, close, _, _, _) => IO(close())
        case other                                      => IO(fail(s"not answered: $other"))
      }
      .unsafeToFuture()
    Await.result(ended, 10.seconds)
    eventually(h.reports("reported") shouldBe Graph.taskCount.toDouble)
    h.lessons.size shouldBe 1
    eventually(h.allReleased shouldBe true)
    h.nodes.calls("qod_exchange_close").sorted shouldBe List("n0", "n2")
  }

  it should "teach a run whose fiber is cancelled with no answer open its reported stages, once, after its closes" in {
    val busy = Deferred.unsafe[IO, Unit]
    val h    = new Harness(
      task = (_, p, sql) =>
        if sql.startsWith("S0") then IO.pure(sentAll(p))
        else busy.complete(()) *> IO.never[TaskAnswer],
      closeReports = reporting(1234L, ofStage(0))
    )
    (for
      run <- h.runIO().start
      _   <- busy.get
      _   <- run.cancel
    yield ()).unsafeRunSync()
    h.nodes.calls("qod_exchange_close").distinct.size shouldBe 3
    h.lessons.asScala.toList shouldBe List("shape" -> inStageOnly(ofStage(0)))
    h.reports("reported") shouldBe reportedOf(ofStage(0)).reported.toDouble
    h.allReleased shouldBe true
    h.pinCalls.asScala.toList shouldBe List(s"pin $RunId", s"unpin $RunId")
  }

  it should "teach an attempt that fails outside its tasks its reported stages once, and no exchange figure" in {
    // Stage 1's credentials cannot be signed: building its first task's directive throws once every
    // task of stage 0 answered, and the run ends through its failure handler.
    val h = new Harness(credentialFails = _ == 1, closeReports = reporting(1234L, ofStage(0)))
    h.run() match
      case SplitRunResult.Rerun(EngineReasons.TaskFailed, _) => ()
      case other                                             => fail(s"not a failed run: $other")
    h.nodes.taskCalls.asScala.toList.map(_._3).filterNot(_.startsWith("S0")) shouldBe empty
    h.nodes.calls("qod_exchange_close").distinct.size shouldBe 3
    h.lessons.asScala.toList shouldBe List("shape" -> inStageOnly(ofStage(0)))
    h.reports("reported") shouldBe reportedOf(ofStage(0)).reported.toDouble
    h.allReleased shouldBe true
  }

  it should "teach an attempt stopped before its final stage is sent its reported stages once, sending nothing" in {
    // The kill lands once the stages have ended (the run's first two waits on it never end): the
    // final stage's watch reads it before the send, which the run's clock holds back until then.
    val waits                           = new java.util.concurrent.atomic.AtomicInteger(0)
    val ended                           = new java.util.concurrent.atomic.AtomicBoolean(false)
    val held                            = new java.util.concurrent.atomic.AtomicBoolean(false)
    val producers: TaskEntry => Boolean = {
      case TaskEntry.Reported(r) => r.stage != Graph.finalStage
      case _                     => false
    }
    val h = new Harness(
      killed = IO.defer(if waits.incrementAndGet() < 3 then IO.never else IO.unit),
      closeWait = _ => IO(ended.set(true)),
      onClock = () =>
        if ended.get && !held.getAndSet(true) then
          val deadline = System.nanoTime() + 2.seconds.toNanos
          while waits.get < 3 && System.nanoTime() < deadline do Thread.sleep(5)
          Thread.sleep(100),
      closeReports = reporting(1234L, producers)
    )
    h.run() shouldBe a[SplitRunResult.Killed]
    waits.get shouldBe 3
    h.finalSent shouldBe empty
    h.nodes.calls("qod_exchange_close").distinct.size shouldBe 3
    h.lessons.asScala.toList shouldBe List("shape" -> inStageOnly(producers))
    h.reports("reported") shouldBe reportedOf(producers).reported.toDouble
    h.reports("unreported") shouldBe 0.0
    h.allReleased shouldBe true
  }

  it should "keep what its closes answer until it takes them, and nothing a close answers after" in {
    val entries = TaskReportFixture.entries(Facts, Graph, (_, _, _) => 1234L)
    entries should not be empty
    val held = new EngineRunner.HeldReports
    held.held shouldBe Some(Nil)
    held.keep(entries.take(3))
    held.keep(entries.drop(3))
    held.read shouldBe entries
    held.take() shouldBe entries
    held.held shouldBe None
    held.read shouldBe Nil
    held.keep(entries)
    held.held shouldBe None
    held.take() shouldBe Nil
  }

  it should "answer as it would without them when its closes answer reports it cannot read, logging the run alone, once a minute" in {
    val appender = new ListAppender[ILoggingEvent]
    val logger   = LoggerFactory.getLogger(classOf[EngineRunner]).asInstanceOf[LogbackLogger]
    appender.start()
    logger.addAppender(appender)
    // One log for both runs, on a clock that never moves: the second run's line is within the minute.
    val log = new SplitDecider.FailureLog(
      LoggerFactory.getLogger(classOf[EngineRunner]),
      () => 0L,
      SplitDecider.FailureLog.EveryMs,
      "engine run"
    )
    try
      (1 to 2).foreach { _ =>
        val h = new Harness(
          closeReports = n => Option.when(n == "n0")("[{\"secret\": 1}"),
          failureLog = log
        )
        h.answeredAndClosed()
        eventually(h.reports("unreported") shouldBe 17.0)
        h.reports("reported") shouldBe 0.0
        h.allReleased shouldBe true
      }
      val logged = appender.list.asScala.toList
        .filter(_.getLevel == ch.qos.logback.classic.Level.ERROR)
        .map(_.getFormattedMessage)
      logged shouldBe List(
        s"engine run: close answered reports that cannot be read (run $RunId); " +
          "the attempt teaches none of them"
      )
    finally logger.detachAppender(appender)
  }

  it should "answer, close, release and teach its exchange figures alone when measuring throws, overflows or finds nothing" in {
    // What the exchanges alone teach: the same run with no report.
    val bare = new Harness()
    bare.answeredAndClosed()
    eventually(bare.lessons.size shouldBe 1)
    val exchanged = bare.lessons.asScala.head._2
    // Each failure's message quotes the statement, which the log must never show.
    val measures: List[(String, (PlanFacts, StageGraph, List[TaskEntry]) => InStage.Result)] = List(
      "throws"        -> ((_, _, _) => throw new IllegalStateException(s"measure failed on $Sql")),
      "overflows"     -> ((_, _, _) => throw new StackOverflowError(s"overflowed on $Sql")),
      "finds nothing" -> ((_, _, _) => InStage.Empty)
    )
    // The measuring step's one line for each: a failure's class and frames, never its message; an
    // overflow's fixed note naming the run; nothing when measuring finds nothing.
    val measureLines: Map[String, List[String] => Unit] = Map(
      "throws" -> { lines =>
        lines.size shouldBe 1
        lines.head should startWith(
          "engine run: measure failed with java.lang.IllegalStateException; "
        )
        lines.head should include("(cause not shown: it can quote the statement)\n\tat ")
      },
      "overflows" -> (_ shouldBe List(
        s"engine run: measure answered a stack overflow (run $RunId); " +
          "the attempt teaches none of its reports"
      )),
      "finds nothing" -> (_ shouldBe empty)
    )
    val report = reporting(1234L)("n0").getOrElse(fail("no report"))
    measures.foreach { (name, measuring) =>
      withClue(s"measuring that $name: ") {
        val appender = new ListAppender[ILoggingEvent]
        val logger   = LoggerFactory.getLogger(classOf[EngineRunner]).asInstanceOf[LogbackLogger]
        appender.start()
        logger.addAppender(appender)
        // A log of its own: the run's shared one logs a step and class once a minute.
        val log = new SplitDecider.FailureLog(
          LoggerFactory.getLogger(classOf[EngineRunner]),
          () => 0L,
          SplitDecider.FailureLog.EveryMs,
          "engine run"
        )
        val called = new java.util.concurrent.atomic.AtomicInteger(0)
        val h      =
          try
            val harness = new Harness(
              closeReports = reporting(1234L),
              failureLog = log,
              measure = (f, g, es) =>
                called.incrementAndGet()
                measuring(f, g, es)
            )
            harness.run() match
              case SplitRunResult.Answered(value, close, _, _, _) =>
                value shouldBe "rows"
                close()
              case other => fail(s"not answered: $other")
            eventually(harness.nodes.calls("qod_exchange_close").distinct.size shouldBe 3)
            // Every task's node reported: counted so, though nothing was measured (D11).
            eventually(harness.reports("reported") shouldBe 17.0)
            harness
          finally logger.detachAppender(appender)
        val events = appender.list.asScala.toList
        measureLines(name)(
          events.map(_.getFormattedMessage).filter(_.startsWith("engine run: measure "))
        )
        // Nothing of the reports, the statement or a task's SQL, and no throwable, whose message
        // the log would print.
        events.foreach { e =>
          e.getThrowableProxy shouldBe null
          val line = e.getFormattedMessage
          List(report, Sql, "\"kind\"", "\"physical\"", "S0T0", "S2T0").foreach(text =>
            line should not include text
          )
        }
        h.reports("unreported") shouldBe 0.0
        called.get shouldBe 1
        def measured(outcome: String) =
          h.registry
            .counter(
              EngineInstruments.MeasuredOperators,
              "tenant",
              "acme",
              "pool",
              "bi",
              "outcome",
              outcome
            )
            .count()
        (measured("matched"), measured("unmatched")) shouldBe (0.0, 0.0)
        h.lessons.asScala.toList shouldBe List("shape" -> exchanged)
        eventually(h.allReleased shouldBe true)
        eventually(h.pinCalls.asScala.toList shouldBe List(s"pin $RunId", s"unpin $RunId"))
      }
    }
  }

  it should "read a send that fails at the run's limit as run_timeout, and one well before it as itself" in {
    // A send's deadline on its node is its credential's expiry, the run's own limit: a send blocked
    // on a peer fails at the very instant the limit does.
    val late = new Harness(
      task =
        (_, _, _) => IO.sleep(300.millis).as(TaskAnswer.Ended(EngineReasons.ExchangeSendFailed)),
      engine = EngineConfig(runTimeoutSec = 1)
    )
    late.run() match
      case SplitRunResult.Rerun(EngineReasons.RunTimeout, _) => ()
      case other                                             => fail(s"not a run timeout: $other")
    late.cooled shouldBe true
    val early =
      new Harness(task = (_, _, _) => IO.pure(TaskAnswer.Ended(EngineReasons.ExchangeSendFailed)))
    early.run() match
      case SplitRunResult.Rerun(EngineReasons.ExchangeSendFailed, _) => ()
      case other => fail(s"not a failed send: $other")
  }

  it should "end with run_timeout when the final stage answers past QOD_ENGINE_RUN_TIMEOUT_SEC, closing its answer" in {
    val closed = new java.util.concurrent.atomic.AtomicBoolean(false)
    val h      = new Harness(
      finalAnswer =
        _ => IO.sleep(1500.millis).as(NodeOutcome.Ok("rows", 1L, () => closed.set(true))),
      engine = EngineConfig(runTimeoutSec = 1)
    )
    h.run() match
      case SplitRunResult.Rerun(EngineReasons.RunTimeout, record) =>
        closed.get shouldBe true
        record.tasks.last.mode shouldBe EngineRun.FinalTask
      case other => fail(s"not a run timeout: $other")
    h.nodes.calls("qod_exchange_close").sorted shouldBe List("n0", "n1", "n2")
    h.callers.busy("acme", "alice") shouldBe false
  }

  /** A final stage that runs until its interrupt completes, then answers as a node does once it
    * interrupted the statement, or answers rows after `otherwise`; `interrupted` says which.
    */
  private def stalled(
      interrupted: java.util.concurrent.atomic.AtomicBoolean,
      otherwise: FiniteDuration = 4.seconds
  ): DeferredSource[IO, Unit] => IO[NodeOutcome[String]] =
    i =>
      IO.race(i.get, IO.sleep(otherwise)).flatMap {
        case Left(_) =>
          IO(interrupted.set(true)).as(NodeOutcome.Permanent("INTERRUPT Error: Interrupted!", 1L))
        case Right(_) => IO.pure(NodeOutcome.Ok("rows", 1L, () => ()))
      }

  it should "interrupt a final stage still running at QOD_ENGINE_RUN_TIMEOUT_SEC, ending with run_timeout" in {
    val interrupted = new java.util.concurrent.atomic.AtomicBoolean(false)
    val h           = new Harness(
      finalAnswer = stalled(interrupted),
      engine = EngineConfig(runTimeoutSec = 1)
    )
    val t0 = System.nanoTime()
    h.run() match
      case SplitRunResult.Rerun(EngineReasons.RunTimeout, record) =>
        interrupted.get shouldBe true
        record.tasks.last.mode shouldBe EngineRun.FinalTask
        record.tasks.last.status shouldBe StatementTask.Cancelled
      case other => fail(s"not a run timeout: $other")
    (System.nanoTime() - t0).nanos should be < 3.seconds
    h.nodes.calls("qod_exchange_close").sorted shouldBe List("n0", "n1", "n2")
    h.pins.runIds shouldBe empty
    h.callers.busy("acme", "alice") shouldBe false
  }

  it should "interrupt a final stage still running when the statement is killed, ending as killed" in {
    val interrupted = new java.util.concurrent.atomic.AtomicBoolean(false)
    val h           = new Harness(finalAnswer = stalled(interrupted), killed = IO.sleep(100.millis))
    val t0          = System.nanoTime()
    h.run() match
      case SplitRunResult.Killed(record) =>
        interrupted.get shouldBe true
        record.tasks.last.mode shouldBe EngineRun.FinalTask
        record.tasks.last.status shouldBe StatementTask.Cancelled
      case other => fail(s"not killed: $other")
    (System.nanoTime() - t0).nanos should be < 3.seconds
    h.nodes.calls("qod_exchange_close").sorted shouldBe List("n0", "n1", "n2")
    h.pins.runIds shouldBe empty
    h.callers.busy("acme", "alice") shouldBe false
    h.cooled shouldBe false
    h.runs(EngineInstruments.Rerun) shouldBe 0.0
  }

  it should "cut an answer still open at QOD_ENGINE_RUN_TIMEOUT_SEC, never running it again" in {
    val closed = new java.util.concurrent.atomic.AtomicBoolean(false)
    val h      = new Harness(
      finalAnswer = _ => IO.pure(NodeOutcome.Ok("rows", 1L, () => closed.set(true))),
      engine = EngineConfig(runTimeoutSec = 1)
    )
    h.run() match
      case SplitRunResult.Answered(value, _, _, _, _) =>
        value shouldBe "rows"
        closed.get shouldBe false
        eventually(closed.get shouldBe true)
        h.callers.busy("acme", "alice") shouldBe false
        eventually(h.nodes.calls("qod_exchange_close").sorted shouldBe List("n0", "n1", "n2"))
        eventually(h.pins.runIds shouldBe empty)
      case other => fail(s"not answered: $other")
  }

  it should "sign every text to expire at the run's start plus QOD_ENGINE_RUN_TIMEOUT_SEC" in {
    val h = new Harness(engine = EngineConfig(runTimeoutSec = 90))
    h.run()
    // The harness's clock reads 1000 first (the run's start); every text expires 90 s after it.
    h.expiries.asScala.toList.map(_.toLong).distinct shouldBe List(1000L + 90 * 1000L)
  }

  it should "keep a policy holder's stage count and task outcomes out of the meters" in {
    val h = new Harness(shapeShown = false)
    h.run() match
      case SplitRunResult.Answered(_, close, _, _, record) =>
        close()
        record.computeMs should be > 0L
      case other => fail(s"not answered: $other")
    h.runs(EngineInstruments.Completed) shouldBe 1.0
    h.meters(EngineInstruments.Stages) shouldBe empty
    h.meters(EngineInstruments.Tasks) shouldBe empty
    val shown = new Harness()
    shown.run()
    shown.meters(EngineInstruments.Stages) should not be empty
    shown.meters(EngineInstruments.Tasks) should not be empty
  }

  it should "stop the stages when the statement is killed, and close every node" in {
    val h = new Harness(task = (_, _, _) => IO.never, killed = IO.sleep(100.millis))
    h.run() match
      case SplitRunResult.Killed(record) =>
        record.tasks.map(_.status).distinct shouldBe List(StatementTask.Cancelled)
      case other => fail(s"not killed: $other")
    h.finalSent shouldBe empty
    h.nodes.calls("qod_exchange_close").sorted shouldBe List("n0", "n1", "n2")
    h.allReleased shouldBe true
    h.callers.busy("acme", "alice") shouldBe false
    h.cooled shouldBe false
  }

  it should "cancel every task it started when a kill lands while it hands tasks out" in
    // The kill fires from inside the first task, while the run is still starting the others: a
    // task started but not yet kept for the run's cleanup would run on after the run ended.
    (1 to 200).foreach { round =>
      val kill      = cats.effect.Deferred.unsafe[IO, Unit]
      val started   = new java.util.concurrent.atomic.AtomicInteger(0)
      val cancelled = new java.util.concurrent.atomic.AtomicInteger(0)
      // A task counts as started only where its cancel is counted too: one cancelled before
      // either counts as neither.
      val h = new Harness(
        task = (_, _, sql) =>
          IO.uncancelable { poll =>
            IO(started.incrementAndGet()) *>
              (if sql == "S0T0" then kill.complete(()).void else IO.unit) *>
              poll(IO.never[TaskAnswer]).onCancel(IO(cancelled.incrementAndGet()).void)
          },
        killed = kill.get
      )
      withClue(s"round $round") {
        h.run() shouldBe a[SplitRunResult.Killed]
        eventually(cancelled.get shouldBe started.get)
      }
    }

  it should "end with the final stage's reason when it does not answer" in {
    val h = new Harness(finalAnswer =
      _ => IO.pure(NodeOutcome.Permanent("Invalid Input Error: QoD: exchange_incomplete: e1", 3L))
    )
    h.run() match
      case SplitRunResult.Rerun(reason, record) =>
        reason shouldBe EngineReasons.ExchangeIncomplete
        record.tasks.last.mode shouldBe EngineRun.FinalTask
        record.tasks.last.status shouldBe StatementTask.Failed
      case other => fail(s"not a rerun: $other")
    h.pinsAtFinal.get shouldBe Set(RunId)
    h.pins.runIds shouldBe empty
    h.nodes.calls("qod_exchange_close").sorted shouldBe List("n0", "n1", "n2")
    h.callers.busy("acme", "alice") shouldBe false
  }

  it should "close the answer of a final stage a kill caught in flight" in {
    val closed = new java.util.concurrent.atomic.AtomicBoolean(false)
    val k      = new Harness(
      finalAnswer =
        _ => IO.sleep(300.millis).as(NodeOutcome.Ok("rows", 1L, () => closed.set(true))),
      killed = IO.sleep(100.millis)
    )
    k.run() match
      case SplitRunResult.Killed(record) =>
        closed.get shouldBe true
        record.tasks.last.mode shouldBe EngineRun.FinalTask
      case other => fail(s"not killed: $other")
    k.callers.busy("acme", "alice") shouldBe false
    k.pins.runIds shouldBe empty
    eventually(k.nodes.calls("qod_exchange_close").sorted shouldBe List("n0", "n1", "n2"))
  }

  it should "end as killed, never running again or cooling the shape, when a node interrupts a task" in {
    val h = new Harness(task =
      (_, p, sql) =>
        if sql == "S0T1" then IO.sleep(50.millis).as(TaskAnswer.Interrupted)
        else if sql == "S0T0" then IO.pure(sentAll(p))
        else IO.never
    )
    h.run() match
      case SplitRunResult.Killed(record) =>
        record.tasks.map(_.status).distinct.sorted shouldBe
          List(StatementTask.Cancelled, StatementTask.Ok)
      case other => fail(s"not killed: $other")
    h.finalSent shouldBe empty
    h.nodes.calls("qod_exchange_close").sorted shouldBe List("n0", "n1", "n2")
    h.allReleased shouldBe true
    h.callers.busy("acme", "alice") shouldBe false
    h.cooled shouldBe false
    h.runs(EngineInstruments.Rerun) shouldBe 0.0
  }

  it should "end as killed, never running again, when the node interrupts the final stage" in {
    val h =
      new Harness(finalAnswer =
        _ => IO.pure(NodeOutcome.Permanent("INTERRUPT Error: Interrupted!", 3L))
      )
    h.run() match
      case SplitRunResult.Killed(record) =>
        record.tasks.last.mode shouldBe EngineRun.FinalTask
        record.tasks.last.status shouldBe StatementTask.Cancelled
      case other => fail(s"not killed: $other")
    h.nodes.calls("qod_exchange_close").sorted shouldBe List("n0", "n1", "n2")
    h.callers.busy("acme", "alice") shouldBe false
    h.cooled shouldBe false
  }

  it should "not start without a node that exchanges or a second idle one, or with the caller busy" in {
    val none = new Harness(exchangeOf = _ => None)
    none.run() shouldBe SplitRunResult.NotStarted(EngineReasons.NoExchange)
    val alone = new Harness(exchangeOf = n => Option.when(n.nodeId == "n0")("127.0.0.1:1"))
    alone.run() shouldBe SplitRunResult.NotStarted(SplitDecider.NodesBusy)
    for h <- List(none, alone) do
      h.allReleased shouldBe true
      h.callers.busy("acme", "alice") shouldBe false
      h.nodes.systemCalls shouldBe empty
    val busy = new Harness()
    busy.callers.acquire("acme", "alice")
    busy.run() shouldBe SplitRunResult.NotStarted(SplitDecider.CallerBusy)
    busy.callers.busy("acme", "alice") shouldBe true
  }

  it should "run on the nodes that exchange only, and on no more than the plan was made for" in {
    val h = new Harness(nodeCount = 4, exchangeOf = n => Option.when(n.nodeId != "n2")("h:1"))
    h.run() shouldBe a[SplitRunResult.Answered[?]]
    h.nodes.taskCalls.asScala.map(_._1).toSet shouldBe Set("n0", "n1", "n3")
    val two = new Harness(nodeCount = 4, plannedNodes = Some(2))
    two.run() shouldBe a[SplitRunResult.Answered[?]]
    two.nodes.taskCalls.asScala.map(_._1).toSet shouldBe Set("n0", "n1")
    two.nodes.calls("qod_exchange_open").sorted shouldBe List("n0", "n1")
  }

  it should "record each stream's rate, its bytes over its task's time, once it outgrows one window" in {
    val big = new Harness(task =
      (_, p, _) =>
        IO.pure(
          TaskAnswer.Sent(
            p.stage.toList.flatMap(_.sends).map(s => SentRows(s.exchange, 0, 1L, 128L << 20))
          )
        )
    )
    big.run()
    val rates = big.registry
      .get(EngineInstruments.StreamRate)
      .tags("tenant", "acme", "pool", "bi")
      .summary()
    rates.count() should be > 0L
    // Each task lasts a whole number of the harness's seconds, so at most 128 MiB a second.
    rates.max() should (be > 0.0 and be <= 128.0 * 1024 * 1024)
    // 1 MiB a stream fits one window of the exchange, which no round trip slows: not recorded.
    val small = new Harness()
    small.run()
    small.meters(EngineInstruments.StreamRate) shouldBe empty
    // A policy holder's streams follow its stage graph, which the meters keep out: not recorded.
    val held = new Harness(
      task = (_, p, _) =>
        IO.pure(
          TaskAnswer.Sent(
            p.stage.toList.flatMap(_.sends).map(s => SentRows(s.exchange, 0, 1L, 128L << 20))
          )
        ),
      shapeShown = false
    )
    held.run()
    held.meters(EngineInstruments.StreamRate) shouldBe empty
  }

  it should "learn the pool's exchange throughput from the producers that sent enough to measure" in {
    val big = new Harness(task =
      (_, p, _) =>
        IO.pure(
          TaskAnswer.Sent(
            p.stage.toList.flatMap(_.sends).map(s => SentRows(s.exchange, 0, 1L, 128L << 20))
          )
        )
    )
    big.run()
    // Each task lasts a whole number of the harness's seconds, so at most 128 MiB a second.
    big.rates.of(Key) should (be > 0.0 and be <= 128.0 * 1024 * 1024)
    val small = new Harness()
    small.run()
    small.rates.of(Key) shouldBe CostModel.DefaultExchangeBytesPerSec
  }
