package ai.starlake.quack.split

import ai.starlake.quack.SplitConfig
import ai.starlake.quack.edge.adapter.PlanningAnswer
import ai.starlake.quack.edge.authz.NodePrincipal
import ai.starlake.quack.model.{PoolKey, RunningNode, SplitSettings, StatementKind}
import ai.starlake.quack.observability.metrics.SplitInstruments
import ai.starlake.quack.route.{PoolSnapshot, RoleMatcher}
import ai.starlake.sql.IdentifierFold
import cats.effect.IO

import java.util.concurrent.{ConcurrentHashMap, Semaphore}
import scala.concurrent.duration.*
import scala.util.control.NonFatal

/** One statement's distributed-query decision (spec: "Deciding: one node or several"): `one_node`
  * with the reason it does not split, or `split` (reason `would_split` until plan E runs it) with
  * its plan. `basis` is the rate it was judged by, for `qod_split_decisions_total`; `bytesRead` the
  * bytes the planner measured after pruning, which history keeps and the shape learns from.
  * `pipelineBreaker`: the planning call's analysis holds an aggregate, an ORDER BY or a window, so
  * the node answers only once the whole run is done and its latency to the first answer is the
  * run's duration; only such a decision teaches a rate (owner, 2026-12-02). False for every
  * decision made before an analysis.
  */
final case class SplitDecision(
    decision: String,
    reason: String,
    basis: Option[String],
    bytesRead: Option[Long],
    plan: Option[ScanPlan],
    pipelineBreaker: Boolean = false
)

object SplitDecision:
  val OneNode    = "one_node"
  val Split      = "split"
  val WouldSplit = "would_split"

  private val Reason = "[a-z_]{1,40}".r

  def oneNode(
      reason: String,
      basis: Option[String] = None,
      bytesRead: Option[Long] = None,
      pipelineBreaker: Boolean = false
  ): SplitDecision =
    SplitDecision(OneNode, label(reason), basis, bytesRead, None, pipelineBreaker)

  /** A reason as metrics and history take it: the spec's, the planner's and the node's reasons are
    * short snake_case words; anything else reads `other`, so no text a node wrote reaches a label
    * or a history cell.
    */
  def label(reason: String): String =
    if reason != null && Reason.matches(reason) then reason else "other"

/** What the router knows of a statement when it asks for the decision: the pool, its kind on the
  * wire, its session catalog (`alias`) and USE prelude, the routing snapshot and the node the
  * router picked (the coordinator), who runs it, the text it sends the node (`sql`, the policy
  * steps applied), the tables it reads (folded `catalog.schema.table`, from `RoutingRefs`), its
  * shape, kind and session state.
  */
final case class SplitRequest(
    poolKey: PoolKey,
    kindWire: String,
    alias: Option[String],
    use: Option[String],
    snapshot: PoolSnapshot,
    node: RunningNode,
    principal: NodePrincipal,
    user: String,
    sql: String,
    reads: Set[String],
    shape: Option[String],
    kind: StatementKind,
    txOpen: Boolean,
    multiStatement: Boolean
)

/** The decision as the router asks for it. */
trait SplitDecisions:

  /** Whether `poolKey`'s statements are decided at all: the pool's `split` and the kill switch. */
  def wants(poolKey: PoolKey): Boolean

  /** None when the pool does not want it; never fails. */
  def decide(request: SplitRequest): IO[Option[SplitDecision]]

  /** How a decided statement ended (`durationMs`: the node's latency to its first answer): what the
    * shape learns from.
    */
  def learn(
      poolKey: PoolKey,
      shape: Option[String],
      status: String,
      durationMs: Long,
      decision: SplitDecision
  ): Unit

object SplitDecisions:

  /** Asks nothing: the router's default, and every spec's that does not test the decision. */
  val Off: SplitDecisions = new SplitDecisions:
    def wants(poolKey: PoolKey): Boolean                         = false
    def decide(request: SplitRequest): IO[Option[SplitDecision]] = IO.pure(None)
    def learn(
        poolKey: PoolKey,
        shape: Option[String],
        status: String,
        durationMs: Long,
        decision: SplitDecision
    ): Unit = ()

/** The spec's steps 2 to 4 for one statement, in order:
  *
  *   1. The gate: a lone SELECT outside a transaction; at least 2 idle nodes that can read; a
  *      caller running no other distributed query ([[SplitCallers]]); tables of the pool's DuckLake
  *      catalog, sized from `ducklake_table_stats` ([[SplitCatalogAccess.cachedSizes]], else
  *      [[SplitCatalogAccess.currentSizes]]); the largest over `QOD_SPLIT_MIN_BYTES`; and the
  *      shortcut: the rate times the tables' whole size reaching `QOD_SPLIT_MIN_SECONDS`.
  *   2. The planning call on the coordinator under a `plan` handle (`planning`).
  *   3. The planner ([[SplitScanPlanner.plan]]) at the catalog's current snapshot.
  *   4. The rule, in the spec's order: cooling down; then a refusal of the planner's; then the
  *      predicted single-node time (bytes after pruning times the rate) against
  *      `QOD_SPLIT_MIN_SECONDS`; then split.
  *
  * Two bounds, so the decision adds at most [[SplitDecider.GateReadBound]] plus
  * `QOD_SPLIT_PLAN_TIMEOUT_MS` to a statement: the gate's catalog lookup and size read get
  * [[SplitDecider.GateReadBound]], and the planning call and the planner together get one deadline
  * of `QOD_SPLIT_PLAN_TIMEOUT_MS`; past either the statement runs on one node (`timeout`). Every
  * read that reaches the catalog's Postgres (a size the cache misses, the snapshot, the planner's
  * reads) holds the catalog's permit, one per catalog, so a decision takes at most one of the
  * reader's two connections; a size answered from the cache takes no permit. A read past its bound
  * runs on and keeps the permit until it ends: each JDBC read waits up to the reader pool's 5 s
  * connection timeout, then runs up to [[SplitCatalog.QueryTimeoutSec]], and the catalog's
  * decisions that need a read meanwhile answer `planner_busy`. A failure answers one node with its
  * step's reason (the gate's `unknown_size`, the planning call's and planner's `plan_failed`), a
  * failure counting a decision keeps the decision, and each is logged without its message
  * ([[SplitDecider.FailureLog]]). Each decision is counted ([[SplitInstruments]]).
  */
final class SplitDecider(
    cfg: SplitConfig,
    settingsOf: PoolKey => Option[SplitSettings],
    catalogOf: PoolKey => Option[SplitCatalogAccess],
    planning: SplitDecider.Planning,
    stats: ShapeStats,
    callers: SplitCallers,
    instruments: SplitInstruments,
    planner: SplitDecider.Planner = SplitScanPlanner.plan,
    gateBound: FiniteDuration = SplitDecider.GateReadBound,
    failureLog: SplitDecider.FailureLog = SplitDecider.FailureLog.default
) extends SplitDecisions:
  import SplitDecider.*
  import SplitDecision.oneNode

  private val within: FiniteDuration    = cfg.planTimeoutMs.millis
  private val settings: PlannerSettings = PlannerSettings.of(cfg)
  private val permits                   = new ConcurrentHashMap[(String, String), Semaphore]()

  def wants(poolKey: PoolKey): Boolean = cfg.enabled && settingsOf(poolKey).exists(_.enabled)

  /** None when the pool does not want it. Never fails: `wants`, the decision and its counting all
    * run inside the IO, and a failure answers one node with its step's reason (the gate's
    * `unknown_size`, the planning call's and planner's `plan_failed`), a failure counting a
    * decision keeps it, and each is logged without its message ([[SplitDecider.FailureLog]]).
    */
  def decide(request: SplitRequest): IO[Option[SplitDecision]] =
    IO.defer {
      if !wants(request.poolKey) then IO.pure(None)
      else
        IO.defer(run(request))
          .handleError { e =>
            failureLog("decide", e)
            oneNode(PlanFailed)
          }
          .flatTap(d => IO(count(request.poolKey, d)).handleError(e => failureLog("count", e)))
          .map(Some(_))
    }.handleError { e =>
      failureLog("decide", e)
      Some(oneNode(PlanFailed))
    }

  /** Plan C runs every statement on one node, a `would_split` one included. A measured `ok` run
    * teaches its duration over its bytes after pruning only when the duration is the run's: the
    * router's duration is the node's latency to its first answer, which follows the whole run only
    * behind a pipeline breaker ([[SplitDecision.pipelineBreaker]]). A result that streams is
    * answered after its first chunk, so it would teach a rate far too low: such a shape teaches
    * nothing and keeps the pool's median or the default rate (owner, 2026-12-02). Plan E teaches a
    * distributed run, timed to its end.
    */
  def learn(
      poolKey: PoolKey,
      shape: Option[String],
      status: String,
      durationMs: Long,
      decision: SplitDecision
  ): Unit =
    if status == "ok" && decision.pipelineBreaker then
      for
        s <- shape
        b <- decision.bytesRead
      do stats.learn(poolKey, s, durationMs, b)

  private def count(poolKey: PoolKey, d: SplitDecision): Unit =
    d.basis.foreach(b => instruments.decision(poolKey.tenant, poolKey.pool, d.decision, b))
    if d.decision == SplitDecision.OneNode then
      instruments.fallback(poolKey.tenant, poolKey.pool, d.reason)

  private def run(r: SplitRequest): IO[SplitDecision] =
    val key = r.poolKey
    if r.kind != StatementKind.Select || r.txOpen || r.multiStatement then
      IO.pure(oneNode(NotALoneSelect))
    else if idleNodes(r.snapshot) < 2 then IO.pure(oneNode(NodesBusy))
    else if callers.busy(key.tenant, r.user) then IO.pure(oneNode(CallerBusy))
    // A shape the rule judged not worth splitting a moment ago skips its planning call (plan E).
    else if r.shape.exists(stats.quieted(key, _)) then
      IO.pure(oneNode(NotWorthIt, Some(Remembered)))
    else
      r.alias.filter(_ => r.kindWire == DuckLakeKind) match
        case None        => IO.pure(oneNode(UnknownSize))
        case Some(alias) =>
          val names = tablesIn(alias, r.reads)
          if names.isEmpty then IO.pure(oneNode(UnknownSize)) else gate(r, alias, names)

  /** The gate's sizes and shortcut; past them, the planning call. The catalog lookup (its first
    * call per tenant-db builds the reader's pool) and the size read run on a blocking thread within
    * [[GateReadBound]]; a size the cache holds is read without the catalog's permit.
    */
  private def gate(
      r: SplitRequest,
      alias: String,
      names: Set[(String, String)]
  ): IO[SplitDecision] =
    type Sized = Either[String, (SplitCatalogAccess, Map[(String, String), Long])]
    val read: IO[Sized] = IO.blocking {
      catalogOf(r.poolKey) match
        case None      => Left(UnknownSize)
        case Some(cat) =>
          cat
            .cachedSizes(names)
            .orElse(withPermit(r.poolKey)(cat.currentSizes(names)))
            .map(sizes => cat -> sizes)
            .toRight(PlannerBusy)
    }
    val onError: Throwable => Sized = e =>
      failureLog("gate", e)
      Left(UnknownSize)
    bounded[Sized](read, gateBound, onError, Left(Timeout)).flatMap {
      case Left(reason)                       => IO.pure(oneNode(reason))
      case Right((_, sizes)) if sizes.isEmpty => IO.pure(oneNode(UnknownSize))
      case Right((cat, sizes))                =>
        val rate = stats.rate(r.poolKey, r.shape, cfg.defaultSecPerGib)
        if sizes.values.max <= cfg.minBytes then IO.pure(oneNode(NotWorthIt))
        else if seconds(sizes.values.sum, rate) < cfg.minSeconds then
          IO.pure(oneNode(NotWorthIt, Some(Gate)))
        else plan(r, alias, cat, rate)
    }

  /** The planning call on the coordinator, then the planner on its analysis, under one deadline:
    * `QOD_SPLIT_PLAN_TIMEOUT_MS` for both together.
    */
  private def plan(
      r: SplitRequest,
      alias: String,
      cat: SplitCatalogAccess,
      rate: Rate
  ): IO[SplitDecision] =
    val planned = IO
      .defer(
        planning(r.node, r.use, r.sql, r.principal, within, e => failureLog("planning_call", e))
      )
      .handleError { e =>
        failureLog("planning_call", e)
        PlanningAnswer.Failed
      }
      .flatMap {
        case PlanningAnswer.Refused        => IO.pure(oneNode(PlanRefused))
        case PlanningAnswer.Failed         => IO.pure(oneNode(PlanFailed))
        case PlanningAnswer.TimedOut       => IO.pure(oneNode(Timeout))
        case PlanningAnswer.Answered(text) =>
          SplitAnalysis.parse(text) match
            case Left(_)                             => IO.pure(oneNode(PlanFailed))
            case Right(analysis) if analysis.refused => IO.pure(oneNode(analysis.refusal))
            case Right(analysis)                     => measure(r, alias, cat, rate, analysis)
      }
    val onError: Throwable => SplitDecision = e =>
      failureLog("planning", e)
      oneNode(PlanFailed)
    bounded[SplitDecision](planned, within, onError, oneNode(Timeout))

  /** The planner at the catalog's current snapshot, read after the planning call. */
  private def measure(
      r: SplitRequest,
      alias: String,
      cat: SplitCatalogAccess,
      rate: Rate,
      analysis: SplitAnalysis
  ): IO[SplitDecision] =
    val idle = idleNodes(r.snapshot)
    IO.blocking {
      withPermit[Either[String, SplitPlanning]](r.poolKey) {
        cat.currentSnapshot() match
          case None           => Left(UnknownSize)
          case Some(snapshot) =>
            Right(planner(r.sql, analysis, cat, alias, snapshot, idle, settings))
      }.getOrElse(Left(PlannerBusy))
    }.handleError { e =>
      failureLog("planner", e)
      Left(PlanFailed)
    }.map {
      case Left(reason) => oneNode(reason)
      case Right(p)     => rule(r, rate, p, pipelineBreaker(analysis))
    }

  /** Step 4, in the spec's order (owner, 2026-12-02): the cool-down; then a refusal of the
    * planner's; then the predicted single-node time (bytes after pruning times the rate) against
    * `QOD_SPLIT_MIN_SECONDS`; then split. Each answer carries the bytes the planner measured and
    * whether the statement's first answer follows its whole run.
    */
  private def rule(r: SplitRequest, rate: Rate, p: SplitPlanning, breaker: Boolean): SplitDecision =
    val bytes = Option.when(p.bytesRead > 0)(p.bytesRead)
    val basis = Some(rate.basis.label)
    if r.shape.exists(stats.coolingDown(r.poolKey, _)) then
      oneNode(CoolingDown, Some(CoolingDown), bytes, breaker)
    else
      p.outcome match
        case Left(reason) => oneNode(reason, bytesRead = bytes, pipelineBreaker = breaker)
        case Right(_) if seconds(p.bytesRead, rate) < cfg.minSeconds =>
          r.shape.foreach(stats.quiet(r.poolKey, _))
          oneNode(NotWorthIt, basis, bytes, breaker)
        case Right(scan) =>
          SplitDecision(
            SplitDecision.Split,
            SplitDecision.WouldSplit,
            basis,
            bytes,
            Some(scan),
            breaker
          )

  /** `f` under the catalog's permit, or None when another decision holds it. */
  private def withPermit[A](key: PoolKey)(f: => A): Option[A] =
    val permit = permits.computeIfAbsent((key.tenant, key.tenantDb), _ => new Semaphore(1))
    if !permit.tryAcquire() then None
    else
      try Some(f)
      finally permit.release()

  /** `io` within `bound`: the answer is the run's (`onError` of a failure); past it `onTimeout`,
    * and the run is cancelled in the background. A cancel of the caller cancels the run too, so the
    * decision's own fibers do not outlive it. A blocking read or the planner cannot be interrupted,
    * so it runs to its end, keeping the catalog's permit until then, and its result is dropped,
    * though a size it read still fills the cache.
    */
  private def bounded[A](
      io: IO[A],
      bound: FiniteDuration,
      onError: Throwable => A,
      onTimeout: A
  ): IO[A] =
    IO.uncancelable { poll =>
      io.handleError(onError).start.flatMap { fiber =>
        poll(fiber.joinWithNever.timeoutTo(bound, fiber.cancel.start.as(onTimeout)))
          .onCancel(fiber.cancel.start.void)
      }
    }

  private def seconds(bytes: Long, rate: Rate): Double = bytes / ShapeStats.Gib * rate.secPerGib

object SplitDecider:

  /** Logs a decision's failure at ERROR, at most once per `everyMs` for each step and exception
    * class: the step, the class and the stack frames, never a message (a parse or JDBC message can
    * quote the statement's tables or filter values) and never the exception itself, which slf4j
    * would print whole. Never throws.
    */
  final class FailureLog(
      log: org.slf4j.Logger,
      clock: () => Long,
      everyMs: Long,
      // What failed, and what follows a failure: the decision's by default (plan C's line).
      subject: String = "split decision",
      consequence: String = "the statement runs on one node"
  ):
    private val last = new ConcurrentHashMap[(String, String), java.lang.Long]()

    def apply(step: String, e: Throwable): Unit =
      try
        val key = (step, e.getClass.getName)
        val now = clock()
        if last.size() > FailureLog.MaxKeys then last.clear()
        var logged = false
        last.compute(
          key,
          (_, prev) =>
            if prev == null || now - prev.longValue >= everyMs then
              logged = true
              java.lang.Long.valueOf(now)
            else prev
        )
        if logged then
          log.error(
            s"$subject: $step failed with ${key._2}; $consequence " +
              s"(cause not shown: it can quote the statement)\n${FailureLog.frames(e)}"
          )
      catch case NonFatal(_) => ()

  object FailureLog:
    val MaxKeys     = 256
    val MaxFrames   = 30
    val EveryMs     = 60000L
    private val Max = 8

    lazy val default: FailureLog =
      new FailureLog(
        org.slf4j.LoggerFactory.getLogger(classOf[SplitDecider]),
        () => System.currentTimeMillis(),
        EveryMs
      )

    /** The run's (plan E). A failure the run cannot go past (a claim, the pin, the writer, a
      * fragment, the combine) ends it: the nodes, the caller, the pin and the partial tables are
      * given back, and before the answer's first byte the statement runs on one node. One it goes
      * past (a drop, the unpin, a renewal, a metric or the feedback) is only logged.
      */
    lazy val run: FailureLog =
      new FailureLog(
        org.slf4j.LoggerFactory.getLogger(classOf[SplitRunner]),
        () => System.currentTimeMillis(),
        EveryMs,
        "split run",
        "a run that cannot go on gives back what it holds and, before its first byte, the statement runs on one node"
      )

    /** The frames of `e` and of its causes (each `Caused by: <class>`), no message. */
    private[split] def frames(e: Throwable): String =
      val sb      = new StringBuilder
      var t       = e
      var depth   = 0
      var visited = List.empty[Throwable]
      while t != null && depth < Max && !visited.exists(_ eq t) do
        if depth > 0 then sb.append("Caused by: ").append(t.getClass.getName).append('\n')
        t.getStackTrace.take(MaxFrames).foreach(f => sb.append("\tat ").append(f).append('\n'))
        visited = t :: visited
        t = t.getCause
        depth += 1
      sb.toString.stripTrailing()

  /** The planning call: the coordinator, the pool's USE, the statement, its principal, the bound
    * ([[ai.starlake.quack.edge.adapter.QuackHttpAdapter.planningCall]]).
    */
  type Planning =
    (
        RunningNode,
        Option[String],
        String,
        NodePrincipal,
        FiniteDuration,
        Throwable => Unit
    ) => IO[PlanningAnswer]

  /** [[SplitScanPlanner.plan]]'s signature. */
  type Planner =
    (String, SplitAnalysis, SplitCatalogReads, String, Long, Int, PlannerSettings) => SplitPlanning

  /** The gate's bound on its catalog lookup and size read (spec: the gate costs under 5 ms on its
    * cache's hit path): a miss reads `ducklake_table_stats` in one statement; past this the
    * statement runs on one node (`timeout`) and the read, run on, fills the cache for the next.
    */
  val GateReadBound: FiniteDuration = 50.millis

  val NotALoneSelect = "not_a_lone_select"
  val NodesBusy      = "nodes_busy"
  val CallerBusy     = "caller_busy"
  val UnknownSize    = "unknown_size"
  val NotWorthIt     = "not_worth_it"
  val CoolingDown    = "cooling_down"
  val PlanRefused    = "plan_refused"
  val PlanFailed     = "plan_failed"
  val PlannerBusy    = "planner_busy"
  val Timeout        = "timeout"
  val Gate           = "gate"

  /** The basis of a `not_worth_it` the decider remembered from the rule ([[ShapeStats.quiet]]). */
  val Remembered   = "remembered"
  val DuckLakeKind = "ducklake"

  /** Nodes of the snapshot that may run a SELECT, routable and running nothing. */
  def idleNodes(snapshot: PoolSnapshot): Int =
    val roles = RoleMatcher.preferred(StatementKind.Select)
    snapshot.nodes.count { n =>
      val load = snapshot.loadOf(n.nodeId)
      roles.contains(n.role) && load.routable && load.idle
    }

  /** Whether the node answers a statement of this analysis only once its whole run is done: an
    * aggregate, an ORDER BY or a window holds back the first answer until every row is read.
    */
  def pipelineBreaker(analysis: SplitAnalysis): Boolean =
    analysis.aggregate != "none" || analysis.orderBy || analysis.windows != "none"

  /** The `catalog.schema.table` reads in the session catalog `alias`, as (schema, table). */
  def tablesIn(alias: String, reads: Set[String]): Set[(String, String)] =
    reads.flatMap { name =>
      name.split('.') match
        case Array(db, schema, table) if IdentifierFold.same(db, alias) => Some((schema, table))
        case _                                                          => None
    }
