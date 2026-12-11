package ai.starlake.quack.split.engine

import ai.starlake.quack.{EngineConfig, SplitConfig}
import ai.starlake.quack.edge.adapter.{EngineCell, NodeHold, NodeOutcome, NodeSlot, SystemRows}
import ai.starlake.quack.edge.authz.{ExchangeCompression, NodePrincipal, StageClock, StageDirective}
import ai.starlake.quack.model.{PoolKey, RunningNode, SqlLiterals, StatementKind}
import ai.starlake.quack.observability.metrics.{EngineInstruments, SplitInstruments}
import ai.starlake.quack.ondemand.state.SplitPinStore
import ai.starlake.quack.ondemand.telemetry.StatementTask
import ai.starlake.quack.route.{PoolSnapshot, RoleMatcher}
import ai.starlake.quack.split.*
import ai.starlake.sql.TooDeep
import cats.effect.std.Queue
import cats.effect.{Deferred, Fiber, IO, Outcome, Ref}
import cats.effect.kernel.DeferredSource
import cats.syntax.all.*

import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import scala.concurrent.duration.*
import scala.util.control.NonFatal

/** What the decider hands a run: the facts the coordinator answered, the plan, the DuckLake
  * snapshot the catalog was read at (the run's pin; None for a pool with none) and the nodes it
  * planned for. `replanner`: how a run plans the statement again after an overrun ([[Replanner]]);
  * None for a plan the decider made without measuring the facts, and for a second attempt.
  */
final case class EnginePlanned(
    facts: PlanFacts,
    plan: EnginePlan,
    snapshot: Option[Long],
    nodes: Int,
    replanner: Option[Replanner] = None
)

/** What the router hands a run: the pool and its snapshot, the node it picked (the coordinator when
  * idle) and the statement's slot there, the caller as every task runs, the pool's USE prelude, the
  * statement's shape and text as the decision read them, the decision and its plan. `killed`
  * completes when the statement is killed.
  */
final case class EngineRunRequest(
    poolKey: PoolKey,
    snapshot: PoolSnapshot,
    preferred: RunningNode,
    slot: NodeSlot,
    principal: NodePrincipal,
    user: String,
    use: Option[String],
    shape: Option[String],
    sql: String,
    decision: SplitDecision,
    planned: EnginePlanned,
    killed: IO[Unit],
    shapeShown: Boolean
)

/** A distributed run of the engine ([[EngineRunner]] in production). `finalStage` sends the final
  * stage's statement to the coordinator as the given principal (the caller holding the final
  * stage's directive) through the door's own node call, which the run interrupts through the given
  * source ([[EngineRunning.FinalStage]]).
  */
trait EngineRunning:
  def run[A](
      request: EngineRunRequest,
      finalStage: EngineRunning.FinalStage[A]
  ): IO[SplitRunResult[A]]

object EngineRunning:

  /** The door's call of a run's final stage: `(coordinator, text, principal, interrupt)`. The run
    * completes `interrupt` at a kill or at its deadline, whichever comes first; the call then keeps
    * the statement unsent, or has the node interrupt it, and still ends with the node's answer
    * ([[ai.starlake.quack.edge.adapter.NodeInterrupt]]).
    */
  type FinalStage[A] =
    (RunningNode, String, NodePrincipal, DeferredSource[IO, Unit]) => IO[NodeOutcome[A]]

  /** Runs nothing: the statement runs on one node under its decision's reason. */
  val Off: EngineRunning = new EngineRunning:
    def run[A](
        request: EngineRunRequest,
        finalStage: EngineRunning.FinalStage[A]
    ): IO[SplitRunResult[A]] = IO.pure(SplitRunResult.NotStarted(request.decision.reason))

/** A distributed SELECT (design: "Scheduling", "Exchange", "Failures"). In order:
  *   1. the caller ([[SplitCallers]]) and the nodes: the router's pick as the coordinator, when
  *      nothing else runs there, then idle nodes that exchange, up to the nodes the plan was made
  *      for; fewer than 2 is `nodes_busy`, a coordinator that does not exchange `no_exchange`;
  *   2. the writer (`qod_plan_write`) on the coordinator as the system principal after the pool's
  *      USE: a refusal is `plan_drift` or `plan_refused`, counted by code, and its two codes that
  *      mean the manager wrote a bad spec are logged at ERROR by code only; past its bound,
  *      `timeout`;
  *   3. the pin, renewed while the run goes on, and held until the run ends without an answer or
  *      its answer is closed;
  *   4. every receiving node opened as the system principal, each with every exchange it receives
  *      (`exchange_open_failed` when one refuses or fails, else `timeout` when one outlasts its
  *      bound);
  *   5. the stages: each claimed node runs one task of the run at a time as the caller, a stage
  *      starting once every producer of each exchange it reads answered, its directive naming, for
  *      each partition it reads, the rows each node sent there; each task runs once, so no node
  *      sends a partition the same rows twice in a run, the first task that does not answer cancels
  *      the others, and the first answer that takes a broadcast past `broadcastMaxBytes` (at least
  *      [[ExchangeGuard.BroadcastFloorBytes]]), or a gather closing a partial aggregate past its
  *      limit ([[ExchangeGuard]]), ends the run with `broadcast_overrun` or `gather_overrun`,
  *      logged at WARN. When the plan carries a replanner, an overrun re-plans once with what the
  *      attempt measured and runs a second attempt on the same nodes within the same run time,
  *      unless the new plan repeats the move or answers one node (design: Phase 5);
  *   6. the final stage on the coordinator through the door, as the caller under its directive.
  * `QOD_ENGINE_RUN_TIMEOUT_SEC` bounds the run from its start (before the writer): every text it
  * signs expires then, and past it the run ends with `run_timeout` (a rerun on one node, which
  * cools the shape) unless its final stage answered before: a final stage still running then is
  * interrupted on its node, and an answer still open is closed, so the statement fails with rows
  * already sent and never runs again. Every node is closed (`qod_exchange_close`, as the system
  * principal) on every end: the workers once the stages end, the coordinator when the answer is
  * closed or the run ends without one. A kill during the writer, the opens or the stages ends the
  * run there (`Killed`); a kill while the final stage runs has its node interrupt it, and the run
  * ends as killed once the node answers, an answer that arrived meanwhile closed. A task or final
  * stage its node answers with DuckDB's interrupt (its statement cancelled there, a blocked send
  * included) ends the run as a kill does, never as a failed task: it does not run again and cools
  * nothing. Nothing of the writer's answer, a task's SQL or a node's error is logged or returned.
  * Every task of a run whose shape is shown measures the rows of its operators, which its node
  * answers at the close, unless the engine's `measure` setting is off, when no task measures and no
  * in-stage figure teaches or is counted, as for a policy holder's run. Each attempt teaches
  * `learned` ([[LearnedSizes]]), which the decider plans the shape's next run with, once, after its
  * closes ended, at every end (design: Phase 5, D6; in-stage learning, D9): the figures its tasks
  * reported ([[InStage]]) with what its producing stages sent when it answered (taught once its
  * answer is closed) or overran, alone when it was killed, failed or timed out; and counts what its
  * tasks reported, once (D11). A close whose reports cannot be read is logged at ERROR by run id
  * alone, at most once a minute, and measuring never fails a run, a close or an answer: `measure`
  * reads the figures ([[InStage.measure]] by default), and one that fails or overflows its thread's
  * stack teaches nothing, logged without its message; the reports its tasks' nodes answered are
  * counted reported all the same. An attempt holds its reports until it teaches and drops them then
  * ([[EngineRunner.HeldReports]], which `heldReports` makes for each attempt). `run` never fails.
  */
final class EngineRunner(
    split: SplitConfig,
    engine: EngineConfig,
    nodes: EngineNodes,
    signer: ExchangeSigner,
    exchangeAddress: RunningNode => Option[String],
    callers: SplitCallers,
    pins: SplitPinStore,
    feedback: SplitFeedback,
    rates: ExchangeRates,
    instruments: EngineInstruments,
    splitInstruments: SplitInstruments,
    clock: () => Long = () => System.currentTimeMillis(),
    newRunId: () => String = () => SplitRun.newRunId(),
    failureLog: SplitDecider.FailureLog = SplitDecider.FailureLog.run,
    learned: LearnedSizes.Store = new LearnedSizes,
    measure: (PlanFacts, StageGraph, List[TaskEntry]) => InStage.Result = InStage.measure,
    heldReports: () => EngineRunner.HeldReports = () => new EngineRunner.HeldReports
) extends EngineRunning:

  /** The bound of the run's own statements: the writer, the opens and the closes. The writer binds
    * every task statement, so the plan timeout, tuned for the facts call, would rerun exactly the
    * large plans the engine serves: at least [[EngineRunner.SystemFloor]].
    */
  private val systemWithin: FiniteDuration =
    split.planTimeoutMs.millis.max(EngineRunner.SystemFloor)

  private val runTimeout: FiniteDuration = engine.runTimeoutSec.seconds

  /** The planner's own broadcast setting, which [[ExchangeGuard]] holds broadcasts to (at least
    * [[ExchangeGuard.BroadcastFloorBytes]]).
    */
  private val broadcastMaxBytes: Long = EngineSettings.of(engine, split).broadcastMaxBytes

  /** How every stage task compresses its sends: EngineConfig refused any other value. */
  private val compression: ExchangeCompression =
    ExchangeCompression.of(engine.exchangeCompression).get

  private def quietly(step: String)(f: => Unit): Unit =
    try f
    catch case scala.util.control.NonFatal(e) => failureLog(step, e)

  /** The start of a run, now. */
  private def started(): EngineRunner.Started =
    val at = clock()
    EngineRunner.Started(
      at,
      at + engine.runTimeoutSec * 1000L,
      System.nanoTime() + runTimeout.toNanos
    )

  def run[A](
      r: EngineRunRequest,
      finalStage: EngineRunning.FinalStage[A]
  ): IO[SplitRunResult[A]] =
    val tenant = r.poolKey.tenant
    IO.uncancelable { poll =>
      IO(acquire(r)).flatMap {
        case Left(reason)   => IO.pure(notStarted(r, reason))
        case Right(claimed) =>
          val held                      = new AtomicBoolean(true)
          val releaseCaller: () => Unit =
            () => if held.compareAndSet(true, false) then callers.release(tenant, r.user)
          val released     = new AtomicBoolean(false)
          val releaseNodes =
            IO(if released.compareAndSet(false, true) then claimed.foreach(_._3.release()))
          val answered = new AtomicReference[Option[() => Unit]](None)
          poll(
            IO.defer(
              new Launch(
                r,
                r.planned,
                claimed.map(c => (c._1, c._2)),
                releaseNodes,
                releaseCaller,
                answered,
                started(),
                None,
                IO.unit
              ).run(finalStage)
            )
          )
            .handleErrorWith { e =>
              IO {
                failureLog("run", e)
                answered.get.foreach(close => quietly("close")(close()))
                notStarted[A](r, SplitDecider.PlanFailed)
              }
            }
            .guaranteeCase {
              case Outcome.Succeeded(result) =>
                result.flatMap {
                  case _: SplitRunResult.Answered[?] => releaseNodes
                  case _                             => releaseNodes *> IO(releaseCaller())
                }
              case _ =>
                releaseNodes *> IO(answered.get.foreach(close => quietly("close")(close()))) *>
                  IO(releaseCaller())
            }
      }
    }

  /** The caller and the nodes, each with its exchange address, or why not. */
  private def acquire(
      r: EngineRunRequest
  ): Either[String, Vector[(RunningNode, String, NodeHold)]] =
    if !callers.acquire(r.poolKey.tenant, r.user) then Left(SplitDecider.CallerBusy)
    else
      var claimed          = Vector.empty[(RunningNode, String, NodeHold)]
      def giveBack(): Unit =
        claimed.foreach(c => quietly("release")(c._3.release()))
        quietly("release")(callers.release(r.poolKey.tenant, r.user))
      try
        val roles  = RoleMatcher.preferred(StatementKind.Select)
        val wanted = math.min(r.planned.nodes, engine.maxWorkers)
        val usable = r.slot.nodeId == r.preferred.nodeId && roles.contains(r.preferred.role) &&
          r.slot.idleBesides
        exchangeAddress(r.preferred) match
          case None =>
            giveBack()
            Left(EngineReasons.NoExchange)
          case Some(_) if !usable =>
            giveBack()
            Left(SplitDecider.NodesBusy)
          case Some(address) =>
            claimed = Vector((r.preferred, address, NodeHold.none))
            r.snapshot.nodes
              .filter(n =>
                n.nodeId != r.preferred.nodeId && roles.contains(n.role) &&
                  r.snapshot.loadOf(n.nodeId).routable
              )
              .foreach { n =>
                if claimed.size < wanted then
                  exchangeAddress(n).foreach(a =>
                    nodes.claim(n.nodeId).foreach(h => claimed = claimed :+ (n, a, h))
                  )
              }
            if claimed.size >= 2 then Right(claimed)
            else
              giveBack()
              Left(SplitDecider.NodesBusy)
      catch
        case scala.util.control.NonFatal(e) =>
          giveBack()
          failureLog("claim", e)
          Left(SplitDecider.PlanFailed)

  /** One attempt of a run once its nodes are held: `planned`, the plan it runs (the decision's, or
    * the replanner's for a second attempt); `started`, the run's start and limits, which every
    * attempt shares; `earlier`, for a second attempt, what it keeps of the first
    * ([[EngineRunner.Earlier]]; None for the first attempt); `unpinBefore`, the release of the
    * first attempt's pin, run once this one's pin holds the snapshot.
    */
  private final class Launch(
      r: EngineRunRequest,
      planned: EnginePlanned,
      claimed: Vector[(RunningNode, String)],
      releaseNodes: IO[Unit],
      releaseCaller: () => Unit,
      answered: AtomicReference[Option[() => Unit]],
      started: EngineRunner.Started,
      earlier: Option[EngineRunner.Earlier],
      unpinBefore: IO[Unit]
  ):
    private val tenant      = r.poolKey.tenant
    private val pool        = r.poolKey.pool
    private val graph       = planned.plan.graph
    private val coordinator = claimed.head._1
    private val runId       = newRunId()
    private val startedAt   = started.atMs
    private val expires     = started.expires
    private val deadline    = started.deadline
    private val schedule    = Schedule(graph, claimed.size)

    /** Whether this is a second attempt: the run started before it, so an end before its stages is
      * a rerun (or a kill) with the first attempt's record, and its writer and pin are bounded by
      * what is left of the run's time.
      */
    private val second   = earlier.isDefined
    private val tasks    = new AtomicReference[Vector[StatementTask]](Vector.empty)
    private val runTasks = new AtomicReference[Vector[RunTask]](Vector.empty)

    /** Whether the final stage's task ran: its answer, whatever it was, came back. */
    private val finalRan = new AtomicBoolean(false)

    /** What the attempt's closes answered: every task's report entry (node protocol 15), held until
      * the attempt teaches ([[teachClosed]]) and dropped then.
      */
    private val entries = heldReports()

    /** Whether the attempt taught and counted what its closes answered: once, at its first end
      * after its closes ([[teachClosed]]).
      */
    private val closedTaught = new AtomicBoolean(false)

    /** Whether the attempt's tasks measure their operators: a run whose shape is shown, while the
      * engine's `measure` setting is on ([[EngineConfig.measure]]). Off, every directive asks no
      * measure, no report is kept and nothing in-stage is taught or counted; what the attempt's
      * exchanges and answer teach is unchanged.
      */
    private val measuring = r.shapeShown && engine.measure

    /** The overrun that ended this attempt's stages, with the state they reached: what it re-plans
      * from.
      */
    private val overran = new AtomicReference[Option[(ExchangeGuard.Overrun, RunState)]](None)

    /** What this attempt's plan assumed of each operator ([[EnginePlan.sizes]]; DuckDB's estimates
      * for a plan that carries none). Lazy: only [[teachClosed]] and the re-plan ([[again]]) read
      * it, so its cost and any failure stay inside their guards.
      */
    private lazy val sizes: Sizes = planned.plan.sizes.getOrElse(Sizes(planned.facts))

    /** Keeps the reports a node's close answered (its third cell; NULL when it held none): nothing
      * of a policy holder's run, whose tasks measure nothing, and nothing once the attempt has
      * taught ([[EngineRunner.HeldReports]]). Reports that cannot be read teach nothing and are
      * logged at ERROR by run id alone, never their text, at most once a minute
      * ([[SplitDecider.FailureLog.note]]).
      */
    private def keepReports(rows: List[List[EngineCell]]): Unit =
      if measuring then
        rows.headOption.flatMap(_.lift(2)) match
          case Some(EngineCell.Text(text)) =>
            TaskReports.parse(text) match
              case Right(es) => entries.keep(es)
              case Left(_)   =>
                failureLog.note(
                  "close",
                  "reports that cannot be read",
                  s"run $runId",
                  "the attempt teaches none of them"
                )
          case _ => ()

    /** The attempt's in-stage figures ([[InStage]]), as its teach ([[teachClosed]]) measured them
      * from every report its closes answered: what the re-plan ([[again]]), which follows that
      * teach, reads. Empty until then, and for a policy holder's run.
      */
    private val closedFigures = new AtomicReference[InStage.Result](InStage.Empty)

    /** The in-stage figures of `taken`, the reports the attempt's closes answered: none for a
      * policy holder's run, and none, the failure logged without its message, when they cannot be
      * measured, an overflow of the thread's stack included ([[TooDeep]]: fatal to the runtime were
      * it to escape).
      */
    private def figuresOf(taken: List[TaskEntry]): InStage.Result =
      if !measuring then InStage.Empty
      else
        try
          TooDeep.orElse {
            failureLog.note(
              "measure",
              "a stack overflow",
              s"run $runId",
              "the attempt teaches none of its reports"
            )
            InStage.Empty
          }(measure(planned.facts, graph, taken))
        catch
          case NonFatal(e) =>
            failureLog("measure", e)
            InStage.Empty

    /** The attempt's only teaching, after its closes ended (design: in-stage learning, D9, D11):
      * its in-stage figures with `observed`, the exchange observations its end teaches (what its
      * producing stages sent when it answered or overran; Nil when it was killed, failed or timed
      * out), and the meters; once per attempt, at its first end, so a later end teaches and counts
      * nothing more. It takes the reports before it measures them, so none outlives the teach,
      * which for an answered attempt waits for its answer's close, and keeps the figures for the
      * re-plan ([[closedFigures]]). Nothing for a policy holder's run; a statement with no shape is
      * counted and teaches nothing. Never fails.
      */
    private def teachClosed(observed: => List[Observed]): IO[Unit] =
      IO {
        if r.shapeShown && closedTaught.compareAndSet(false, true) then
          val taken = entries.take()
          val found = figuresOf(taken)
          closedFigures.set(found)
          val reported = InStage.reported(graph, taken)
          r.shape.foreach { shape =>
            quietly("learn") {
              val corrections = Measured.corrections(planned.facts, sizes, observed, found)
              if corrections.nonEmpty then
                learned.learn(r.poolKey, shape, planned.facts, corrections)
            }
          }
          val ran = runTasks.get.size.toLong + (if finalRan.get then 1L else 0L)
          if measuring then
            quietly("metrics")(
              instruments.inStage(
                tenant,
                pool,
                found.matched,
                found.unmatched,
                reported,
                math.max(0L, ran - reported)
              )
            )
      }.handleError(e => failureLog("learn", e))

    /** The run's record: its stage count, its tasks and, when its shape is shown, its profile for
      * the console ([[RunProfile]]). `extra` is the final task, which started its duration before
      * now. A second attempt's record holds the first attempt's tasks before its own; one that ran
      * no task is the first attempt's record as it ended.
      */
    private def record(extra: List[StatementTask] = Nil): SplitRecord =
      earlier match
        // A second attempt that ran nothing: the first attempt's record, its profile with it.
        case Some(e) if tasks.get.isEmpty && extra.isEmpty => e.record
        case _                                             =>
          SplitRecord(
            graph.stages.size,
            earlier.fold(Nil)(_.record.tasks) ++ tasks.get.toList ++ extra,
            profile(extra)
          )

    /** The run's profile; None for a policy holder or a run that started no task, and None, logged
      * at ERROR by run id alone, when it cannot be built.
      */
    private def profile(extra: List[StatementTask]): Option[RunProfile] =
      if !r.shapeShown then None
      else
        try
          val now  = clock() - startedAt
          val last = extra.map(t =>
            RunTask(
              graph.finalStage,
              0,
              t.node,
              (now - t.durationMs).max(0L),
              t.durationMs,
              t.status,
              None
            )
          )
          val ran = runTasks.get.toList ++ last
          // A run that ended before any task started has nothing to draw.
          Option.when(ran.nonEmpty)(RunProfile.of(planned.facts, graph, ran, now))
        catch
          case scala.util.control.NonFatal(_) =>
            quietly("profile")(EngineRunner.log.error(s"engine run $runId: no run profile"))
            None

    /** What is left of the run's time, and whether it is spent. */
    private def remaining(): FiniteDuration = (deadline - System.nanoTime()).max(0L).nanos
    private def spent(): Boolean            = System.nanoTime() >= deadline

    /** A task's reason as the run reads it: `run_timeout` once the run's time is spent, and for a
      * failed send within [[EngineRunner.ExpiryMargin]] of it. A send's deadline on its node is its
      * credential's expiry, which is the run's (plan 4, `a6a067398`), so a send blocked on a peer
      * fails at the very instant the run's own limit does; read either way, the same run would
      * otherwise end with `run_timeout` or `exchange_send_failed` by a few milliseconds.
      */
    private def atDeadline(reason: String): String =
      if spent() then EngineReasons.RunTimeout
      else if reason == EngineReasons.ExchangeSendFailed &&
        remaining() <= EngineRunner.ExpiryMargin
      then EngineReasons.RunTimeout
      else reason

    /** The run's stage count, for the meters: none for a policy holder ([[EngineRun.shapeShown]]).
      */
    private val stagesShown: Option[Int] = Option.when(r.shapeShown)(graph.stages.size)

    private def taskMeter(status: String): Unit =
      if r.shapeShown then quietly("metrics")(instruments.task(tenant, pool, status))

    /** The WARN line of an overrun: the run, the exchange, the bytes, its limit and what follows.
      */
    private def warnOverrun(o: ExchangeGuard.Overrun, replanning: Boolean): Unit =
      quietly("overrun")(
        EngineRunner.log.warn(
          s"engine run $runId: ${o.kind.wire} ${o.exchange} received ${o.sent} bytes, past its" +
            s" limit of ${o.limit.toLong} bytes; " +
            (if replanning then "the statement re-plans with the measured sizes"
             else "the statement reruns on one node")
        )
      )

    private def addTask(t: StatementTask, run: RunTask): Unit =
      tasks.updateAndGet(_ :+ t): Unit
      runTasks.updateAndGet(_ :+ run): Unit
      taskMeter(t.status)

    /** Node `n` closed, once: its exchanges and their rows dropped, and its reports kept. Never
      * fails. The first close of a node makes the call; every later one waits for that call to end,
      * so whatever follows a close (a teach) follows the call that read the node's reports. The
      * call cannot be cancelled and is bounded (`systemWithin`), and its end frees the later closes
      * whatever it was, a call that throws instead of returning included, so no close waits
      * forever.
      */
    private val closedNodes =
      new java.util.concurrent.ConcurrentHashMap[String, Deferred[IO, Unit]]()
    private def close(node: RunningNode): IO[Unit] =
      Deferred[IO, Unit].flatMap { mine =>
        IO.uncancelable(_ =>
          IO.defer {
            val first = closedNodes.putIfAbsent(node.nodeId, mine)
            if first != null then first.get
            else
              IO.defer(
                nodes.system(
                  node,
                  None,
                  s"SELECT * FROM system.main.qod_exchange_close(${SqlLiterals.duckdbLiteral(runId)})",
                  systemWithin
                )
              ).attempt
                .flatMap {
                  case Right(SystemRows.Answered(rows)) =>
                    IO(quietly("reports")(keepReports(rows)))
                  case Right(_) => IO(failureLog("close", EngineRunner.CloseFailed))
                  case Left(e)  => IO(failureLog("close", e))
                }
                .guarantee(mine.complete(()).void)
          }
        )
      }
    private val closeWorkers: IO[Unit] = claimed.tail.toList.parTraverse_(c => close(c._1))
    private val closeAll: IO[Unit]     = claimed.toList.parTraverse_(c => close(c._1))

    def run[A](
        finalStage: EngineRunning.FinalStage[A]
    ): IO[SplitRunResult[A]] =
      PlanWrite.spec(r.sql, planned.snapshot, planned.facts, graph, runId) match
        case None       => IO.pure(unstarted(EngineReasons.TaskFailed))
        case Some(spec) =>
          val within = bound()
          IO.race(r.killed, nodes.system(coordinator, r.use, spec.call, within)).flatMap {
            case Left(_) => IO(killed(if second then record() else SplitRecord(0, Nil)))
            case Right(SystemRows.Answered(rows)) =>
              PlanWrite.tasks(rows, graph) match
                case Left(_) =>
                  IO {
                    quietly("writer")(EngineRunner.log.error(EngineRunner.WriterAnswerMismatch))
                    unstarted(writerRefusal(r, "other"))
                  }
                case Right(written) => pinned(spec.clock, written, finalStage)
            case Right(SystemRows.Refused(message)) =>
              IO.pure(unstarted(writerRefusal(r, PlanWrite.refusal(message))))
            case Right(SystemRows.Failed)   => IO.pure(unstarted(SplitDecider.PlanFailed))
            case Right(SystemRows.TimedOut) => IO.pure(unstarted(pastBound(within)))
          }

    /** The end of this attempt before its stages, for `reason`: not started for a first attempt; a
      * rerun for a second, with the first attempt's record and counted as any rerun is.
      */
    private def unstarted[A](reason: String): SplitRunResult[A] =
      if second then ended(reason, record()) else notStarted(r, reason)

    /** The bound of this attempt's writer and pin: [[systemWithin]] for the first (whose pin has
      * none), and for a second what is left of the run's time when it is less (design: Phase 5, D9:
      * a re-plan never makes a statement run past `QOD_ENGINE_RUN_TIMEOUT_SEC` before its rerun).
      */
    private def bound(): FiniteDuration =
      if second then remaining().min(systemWithin) else systemWithin

    /** Why a call bounded by `within` ended past it: `run_timeout` when `within` was what was left
      * of the run's time, else `timeout`, the call's own bound (load).
      */
    private def pastBound(within: FiniteDuration): String =
      if within < systemWithin then EngineReasons.RunTimeout else SplitDecider.Timeout

    /** The pin, renewed while the run goes on; the opens, the stages and the final stage under it.
      * It is held until the run ends without an answer, or until its answer is closed: the final
      * stage reads the tables at the run's snapshot while its rows stream, and an expiry run in
      * between could delete the files it reads. Released once, whichever comes first.
      */
    private def pinned[A](
        clock0: Clock,
        written: Vector[Vector[String]],
        finalStage: EngineRunning.FinalStage[A]
    ): IO[SplitRunResult[A]] =
      val directives = new Directives(
        schedule,
        claimed.map((n, a) => RunNode(n.nodeId, a)),
        runId,
        StageClock(clock0.start, clock0.timeZone, clock0.calendar),
        expires,
        signer,
        compression,
        measuring
      )
      val pin = planned.snapshot.fold(IO.unit)(s =>
        IO.blocking {
          pins.sweep()
          pins.pin(runId, tenant, r.poolKey.tenantDb, s, SplitPinStore.LeaseSec)
        }
      )
      val unpin = IO.blocking(pins.unpin(runId)).handleError(e => failureLog("unpin", e))
      // The pin's end: its failure, or None once it holds, or a second attempt's reason when it
      // outlasts its bound. A pin cannot be interrupted: one that holds after that is released.
      val pinning: IO[Either[Throwable, Option[String]]] =
        if !second then pin.attempt.map(_.map(_ => None))
        else
          IO.defer {
            val within = bound()
            pin.attempt.start.flatMap { f =>
              f.joinWithNever
                .map(_.map(_ => Option.empty[String]))
                .timeoutTo(
                  within,
                  f.joinWithNever
                    .flatMap(held => if held.isRight then unpin else IO.unit)
                    .start
                    .as(Right(Some(pastBound(within))))
                )
            }
          }
      val renew =
        (IO.sleep(SplitPinStore.RenewSec.seconds) *>
          IO.blocking(pins.renew(runId, SplitPinStore.LeaseSec))
            .handleError(e => failureLog("renew", e))).foreverM
      // Whether this attempt ended on an overrun it re-plans: its nodes stay held for the next one.
      val replanning = IO(overran.get.isDefined && planned.replanner.isDefined)
      IO.uncancelable { poll =>
        pinning.flatMap {
          case Left(e) => IO(failureLog("pin", e)).as(unstarted[A](SplitDecider.PlanFailed))
          case Right(Some(why)) => IO.pure(unstarted[A](why))
          case Right(None)      =>
            // The attempt before this one keeps the snapshot pinned until this one's pin holds it.
            unpinBefore *> renew.start.flatMap { renewing =>
              val unpinned          = new AtomicBoolean(false)
              val release: IO[Unit] = IO.defer(
                if unpinned.compareAndSet(false, true) then renewing.cancel *> unpin else IO.unit
              )
              val work = IO.defer(
                opened(directives)
                  .flatMap {
                    case Left(reason) => IO.pure(Left(reason))
                    case Right(())    => stages(directives, written)
                  }
                  .timeoutTo(remaining(), IO.pure(Left(EngineReasons.RunTimeout)))
              )
              poll(IO.race(r.killed, work))
                .guaranteeCase {
                  case Outcome.Succeeded(result) =>
                    result.flatMap {
                      case Right(Left(_)) =>
                        replanning.flatMap(held =>
                          if held then closeWorkers else closeWorkers *> releaseNodes
                        )
                      case _ => closeWorkers *> releaseNodes
                    }
                  case _ => closeWorkers *> releaseNodes
                }
                .flatMap {
                  case Left(_) => closeAll *> teachClosed(Nil) *> IO(killed(record()))
                  case Right(Left(EngineRunner.Interrupted)) =>
                    closeAll *> teachClosed(Nil) *> IO(killed(record()))
                  case Right(Left(reason)) =>
                    (overran.get, planned.replanner) match
                      case (Some((o, state)), Some(replanner)) =>
                        closeAll *>
                          teachClosed(Measured.observed(graph, state, Some(o.exchange))) *>
                          poll(again(o, state, replanner, reason, release, finalStage))
                      case (Some((o, state)), None) =>
                        IO(warnOverrun(o, replanning = false)) *>
                          (closeAll *>
                            teachClosed(Measured.observed(graph, state, Some(o.exchange))))
                            .as(ended[A](reason, record()))
                      case _ => (closeAll *> teachClosed(Nil)).as(ended[A](reason, record()))
                  case Right(Right(state)) =>
                    poll(finished(directives, written, state, finalStage, release)).flatMap {
                      case Right(answer) =>
                        IO { quietly("feedback")(completed(answer.record, state)); answer }
                      case Left((EngineRunner.Interrupted, rec)) => IO(killed(rec))
                      case Left((reason, rec))                   => IO(ended[A](reason, rec))
                    }
                }
                .handleErrorWith { e =>
                  IO(failureLog("run", e)) *> (closeAll *> teachClosed(Nil)).as(
                    ended[A](EngineReasons.TaskFailed, record())
                  )
                }
                // With no answer open, the cancel's end teaches; an open answer's close does.
                .onCancel(
                  closeAnswer *> closeAll *> IO.defer(
                    IO.whenA(answered.get.isEmpty)(teachClosed(Nil))
                  )
                )
                .guaranteeCase {
                  // An answer releases the pin when it is closed (`finished`).
                  case Outcome.Succeeded(result) =>
                    result.flatMap {
                      case _: SplitRunResult.Answered[?] => IO.unit
                      case _                             => release
                    }
                  case _ => release
                }
            }
        }
      }

    /** After `o` ended this attempt, its producers' work wasted (design: Phase 5, D8): a second
      * attempt on the plan the replanner makes with what this one measured, on the same nodes,
      * caller and slot and within the same run time, the replanner bounded by what is left of it.
      * One node instead (under `reason`, which cools the shape) when the replanner answers it, when
      * its plan repeats the move `o` ended on ([[Measured.sameMove]]) or when the run's time is
      * spent; killed when the statement is killed meanwhile. The second attempt pins the snapshot
      * under its own run id before this one's pin is released (`release`), and has no replanner: at
      * most one re-plan per statement.
      */
    private def again[A](
        o: ExchangeGuard.Overrun,
        state: RunState,
        replanner: Replanner,
        reason: String,
        release: IO[Unit],
        finalStage: EngineRunning.FinalStage[A]
    ): IO[SplitRunResult[A]] =
      val measured = IO(
        Measured.corrections(
          planned.facts,
          sizes,
          Measured.observed(graph, state, Some(o.exchange)),
          closedFigures.get
        )
      ).handleError { e =>
        failureLog("replan", e)
        Map.empty[Int, Correction]
      }
      val oneNode: IO[SplitRunResult[A]] =
        releaseNodes *> IO {
          warnOverrun(o, replanning = false)
          ended[A](reason, record())
        }
      measured
        .flatMap(m =>
          IO.race(
            r.killed,
            replanner
              .replan(m)
              .timeoutTo(remaining(), IO.pure(Replanned.OneNode(EngineReasons.RunTimeout)))
          )
        )
        .handleError { e =>
          failureLog("replan", e)
          Right(Replanned.OneNode(SplitDecider.PlanFailed))
        }
        .flatMap {
          case Left(_) => releaseNodes *> IO(killed(record()))
          case Right(Replanned.Planned(next))
              if !spent() && !Measured.sameMove(graph, next.plan.graph, o.exchange) =>
            IO {
              warnOverrun(o, replanning = true)
              // The bytes this attempt's producers sent; no stage count, which the statement's
              // own outcome records.
              quietly("metrics")(
                instruments.run(tenant, pool, EngineInstruments.Replanned, None, state.bytes)
              )
            } *> IO.defer(
              new Launch(
                r,
                next.copy(replanner = None),
                claimed,
                releaseNodes,
                releaseCaller,
                answered,
                started,
                Some(EngineRunner.Earlier(record(), clock())),
                release
              ).run(finalStage)
            )
          case Right(_) => oneNode
        }

    private def closeAnswer: IO[Unit] =
      IO(answered.get.foreach(close => quietly("close")(close())))

    /** Every receiving node opened, or the reason the run ends: `exchange_open_failed` when a node
      * refused or failed, else `timeout` when one outlasted its bound (load, which cools nothing).
      */
    private def opened(directives: Directives): IO[Either[String, Unit]] =
      directives.receiving
        .parTraverse { n =>
          val text = directives.open(n).getOrElse("")
          nodes
            .system(
              claimed(n)._1,
              None,
              s"SELECT * FROM system.main.qod_exchange_open(${SqlLiterals.duckdbLiteral(text)})",
              systemWithin
            )
            .attempt
            .map {
              case Right(SystemRows.Answered(_)) => None
              case Right(SystemRows.TimedOut)    => Some(EngineReasons.Timeout)
              case Right(_)                      => Some(EngineReasons.ExchangeOpen)
              case Left(e)                       =>
                failureLog("open", e)
                Some(EngineReasons.ExchangeOpen)
            }
        }
        .map { ends =>
          val reasons = ends.flatten
          if reasons.isEmpty then Right(())
          else if reasons.contains(EngineReasons.ExchangeOpen) then Left(EngineReasons.ExchangeOpen)
          else Left(EngineReasons.Timeout)
        }

    /** Every stage but the final one, run: the state once each task answered, or the first end's
      * reason. Each claimed node runs one task at a time, taking the next its place in the schedule
      * lets it run ([[RunState.next]]); a task's end comes back on a queue, so the loop hands out
      * the next tasks as each one answers. Any end but an answer, or a cancel, cancels every task
      * still running, which cancels its statement on its node.
      */
    private def stages(
        directives: Directives,
        written: Vector[Vector[String]]
    ): IO[Either[String, RunState]] =
      (
        Queue.unbounded[IO, EngineRunner.Done],
        Ref.of[IO, List[Fiber[IO, Throwable, Unit]]](Nil)
      ).tupled
        .flatMap { (ends, fibers) =>
          def launch(s: Int, t: Int, n: Int, state: RunState): IO[Unit] =
            val node      = claimed(n)._1
            val directive = directives.task(s, t, n, state)
            val body      = StageDirective.check(directive) match
              case Some(rule) =>
                IO(failureLog("directive", EngineRunner.BadDirective(rule))) *>
                  ends.offer(
                    EngineRunner.Done(
                      s,
                      t,
                      n,
                      TaskAnswer.Ended(EngineReasons.TaskFailed),
                      0L,
                      clock() - startedAt
                    )
                  )
              case None =>
                IO(clock()).flatMap { t0 =>
                  nodes
                    .task(node, r.principal.forStage(directive), written(s)(t))
                    .handleError { e =>
                      failureLog("task", e)
                      TaskAnswer.Ended(EngineReasons.TaskFailed)
                    }
                    .flatMap(answer =>
                      ends.offer(
                        EngineRunner.Done(s, t, n, answer, clock() - t0, t0 - startedAt)
                      )
                    )
                    .onCancel(
                      IO {
                        val ms = clock() - t0
                        addTask(
                          StatementTask(
                            node.nodeId,
                            EngineRun.StageTask,
                            ms,
                            StatementTask.Cancelled
                          ),
                          RunTask(
                            s,
                            t,
                            node.nodeId,
                            t0 - startedAt,
                            ms,
                            StatementTask.Cancelled,
                            None
                          )
                        )
                      }
                    )
                }
            // Started and kept for the cleanup below as one step a cancel cannot split: a task
            // started but not kept would run on after the run ended. The task itself stays
            // cancelable.
            IO.uncancelable(_ => body.start.flatMap(f => fibers.update(f :: _)))
          def dispatch(state: RunState): IO[RunState] =
            (0 until claimed.size).toList.foldLeftM(state) { (st, n) =>
              st.next(n) match
                case Some((s, t)) =>
                  val next = st.start(s, t, n)
                  launch(s, t, n, next).as(next)
                case None => IO.pure(st)
            }
          def loop(state: RunState): IO[Either[String, RunState]] =
            if state.remaining == 0 then IO.pure(Right(state))
            else
              dispatch(state).flatMap { st =>
                // Nothing running and nothing ready: a graph whose stages cannot all start.
                if st.running.isEmpty then IO.pure(Left(EngineReasons.TaskFailed))
                else
                  ends.take.flatMap { d =>
                    val node = claimed(d.node)._1.nodeId
                    def ran(status: String, sent: Option[List[SentRows]]): RunTask =
                      RunTask(d.stage, d.task, node, d.startMs, d.ms, status, sent)
                    d.answer match
                      case TaskAnswer.Sent(rows) =>
                        val bytes = rows.map(_.bytes).sum
                        IO {
                          addTask(
                            StatementTask(node, EngineRun.StageTask, d.ms, StatementTask.Ok),
                            ran(StatementTask.Ok, Some(rows))
                          )
                          quietly("rates")(rates.learn(r.poolKey, bytes, d.ms))
                          // A policy holder's streams follow its stage graph: kept out, as its tasks.
                          if r.shapeShown then
                            quietly("metrics")(
                              rows.foreach(s =>
                                instruments.stream(r.poolKey.tenant, r.poolKey.pool, s.bytes, d.ms)
                              )
                            )
                        } *> (st.finish(d.stage, d.task, d.node, rows) match
                          case Left(_)     => IO.pure(Left(EngineReasons.TaskFailed))
                          case Right(next) =>
                            ExchangeGuard.overrun(
                              graph,
                              planned.plan.plannedBytes,
                              planned.plan.readBytes,
                              next.exchangeBytes,
                              broadcastMaxBytes
                            ) match
                              case Some(o) =>
                                // Taught once the attempt's closes end, with what it re-plans from.
                                IO(overran.set(Some(o -> next)))
                                  .as(Left(EngineReasons.overrunOf(o.kind)))
                              case None => loop(next))
                      case TaskAnswer.Interrupted =>
                        IO(
                          addTask(
                            StatementTask(node, EngineRun.StageTask, d.ms, StatementTask.Cancelled),
                            ran(StatementTask.Cancelled, None)
                          )
                        ).as(Left(EngineRunner.Interrupted))
                      case TaskAnswer.Ended(reason) =>
                        val status =
                          if reason == EngineReasons.TaskRefused then StatementTask.Refused
                          else StatementTask.Failed
                        IO(
                          addTask(
                            StatementTask(node, EngineRun.StageTask, d.ms, status),
                            ran(status, None)
                          )
                        )
                          .as(Left(atDeadline(reason)))
                  }
              }
          loop(RunState.start(schedule))
            .guarantee(fibers.get.flatMap(_.parTraverse_(_.cancel)))
        }

    /** The final stage, sent and answered: its answer (Right), or the reason the run ends and its
      * record (Left). A kill or the run's deadline, whichever comes first, stops it: before the
      * send, nothing is sent; once sent, the door's call has the node interrupt the statement
      * ([[EngineRunning.FinalStage]]) and still ends with the node's answer, so the run ends
      * through that answer, never past it, and an answer that arrived meanwhile is closed. A stop
      * by a kill ends the run as killed, one by the deadline with `run_timeout`. An answer keeps
      * the pin until it is closed: closing it runs `release`.
      */
    private def finished[A](
        directives: Directives,
        written: Vector[Vector[String]],
        state: RunState,
        finalStage: EngineRunning.FinalStage[A],
        release: IO[Unit]
    ): IO[Either[(String, SplitRecord), SplitRunResult.Answered[A]]] =
      val last      = graph.finalStage
      val directive = directives.task(last, 0, 0, state)
      Deferred[IO, String].flatMap { stop =>
        // How the run stops its final stage: the end a kill or the deadline gives it.
        val watch = IO
          .race(r.killed, IO.sleep(remaining()))
          .flatMap(w =>
            stop.complete(if w.isLeft then EngineRunner.Interrupted else EngineReasons.RunTimeout)
          )
          .void
        val interrupt: DeferredSource[IO, Unit] = new DeferredSource[IO, Unit]:
          def get: IO[Unit]            = stop.get.void
          def tryGet: IO[Option[Unit]] = stop.tryGet.map(_.void)
        IO.uncancelable { poll =>
          watch.background.surround(
            IO(clock()).flatMap { c0 =>
              poll(IO.unit) *> stop.tryGet.flatMap {
                // Stopped before the send: nothing sent.
                case Some(why) => (closeAll *> teachClosed(Nil)).as(Left(why -> record()))
                case None      =>
                  finalStage(
                    coordinator,
                    written(last)(0),
                    r.principal.forStage(directive),
                    interrupt
                  ).attempt.flatMap(answer =>
                    stop.tryGet.flatMap(stopped => settled(answer, stopped, c0, release, state))
                  )
              }
            }
          )
        }
      }

    /** The run's end once its final stage answered, `stopped` naming a kill's or the deadline's end
      * when either came first. An answer runs `release` when it is closed, after its closes, and
      * then teaches what they answered with `state`, the stages' answers: the teach needs no pin.
      */
    private def settled[A](
        answer: Either[Throwable, NodeOutcome[A]],
        stopped: Option[String],
        c0: Long,
        release: IO[Unit],
        state: RunState
    ): IO[Either[(String, SplitRecord), SplitRunResult.Answered[A]]] =
      def ends(task: StatementTask, reason: String) =
        IO(taskMeter(task.status)) *>
          (closeAll *> teachClosed(Nil)).as(Left(reason -> record(List(task))))
      def task(latency: Long, status: String) =
        StatementTask(coordinator.nodeId, EngineRun.FinalTask, latency, status)
      // The final task ran: its answer, whatever it was, came back.
      IO(finalRan.set(true)).flatMap { _ =>
        answer match
          case Right(NodeOutcome.Ok(_, latency, close)) if stopped.isDefined || spent() =>
            // Answered once stopped or past the run's time, before any byte went out: closed, and
            // the run ends.
            IO(quietly("close")(close())) *>
              ends(task(latency, StatementTask.Ok), stopped.getOrElse(EngineReasons.RunTimeout))
          case Right(NodeOutcome.Ok(value, latency, close)) =>
            val ran = task(latency, StatementTask.Ok)
            taskMeter(StatementTask.Ok)
            val done                = new AtomicBoolean(false)
            val cut                 = new AtomicReference[() => Unit](() => ())
            val closeIt: () => Unit = () =>
              if done.compareAndSet(false, true) then
                try
                  cut.get()()
                  close()
                finally
                  releaseCaller()
                  (closeAll *> release *> teachClosed(Measured.observed(graph, state, None)))
                    .unsafeRunAndForget()(using
                      cats.effect.unsafe.implicits.global
                    )
            answered.set(Some(closeIt))
            // An answer still open when the run's time is spent is closed: the client then reads
            // an error after the rows it received, and the statement never runs again.
            val cutter = IO.sleep(remaining()) *> IO(quietly("close")(closeIt()))
            val cancel = cutter.unsafeRunCancelable()(using cats.effect.unsafe.implicits.global)
            cut.set(() => cancel(): Unit)
            IO.pure(
              Right(
                SplitRunResult.Answered(value, closeIt, coordinator, latency, record(List(ran)))
              )
            )
          case Right(NodeOutcome.Permanent(message, latency))
              if EngineReasons.interrupted(message) =>
            // The node interrupted it: the run's own stop, else a kill on the node.
            ends(
              task(latency, StatementTask.Cancelled),
              stopped.getOrElse(EngineRunner.Interrupted)
            )
          case other =>
            other.swap.foreach(e => failureLog("final", e))
            stopped match
              case Some(why) => ends(task(clock() - c0, StatementTask.Cancelled), why)
              case None      =>
                val reason = other match
                  case _ if spent()                             => EngineReasons.RunTimeout
                  case Right(NodeOutcome.Permanent(message, _)) =>
                    atDeadline(EngineReasons.ofTask(message))
                  case _ => EngineReasons.TaskFailed
                val status =
                  if reason == EngineReasons.TaskRefused then StatementTask.Refused
                  else StatementTask.Failed
                ends(task(clock() - c0, status), reason)
      }

    /** Feedback, the learned throughput and the meters of a run whose final stage answered; what it
      * measured teaches once its answer is closed ([[teachClosed]]). The feedback judges this
      * attempt alone, its own time and tasks (design: Phase 5, D9): a re-planned shape's next run
      * plans with what the overrun taught, so it does not repeat the first attempt's work, which
      * therefore cools nothing. The gain meter reports the whole run.
      */
    private def completed(rec: SplitRecord, state: RunState): Unit =
      val now      = clock()
      val bytes    = r.decision.bytesRead.getOrElse(0L)
      val baseline = feedback.baseline(r.poolKey, r.shape, bytes)
      val ownMs    = rec.computeMs - earlier.fold(0L)(_.record.computeMs)
      val judged   = feedback.completed(
        r.poolKey,
        r.shape,
        now - earlier.fold(startedAt)(_.atMs),
        baseline,
        ownMs,
        bytes
      )
      val gain =
        if second then SplitFeedback.gain(now - startedAt, baseline, rec.computeMs) else judged
      instruments.run(tenant, pool, EngineInstruments.Completed, stagesShown, state.bytes)
      gain.foreach(splitInstruments.gain(tenant, pool, _))

    /** A run a kill or a token revocation stopped: it does not run again. */
    private def killed(rec: SplitRecord): SplitRunResult[Nothing] =
      quietly("metrics")(
        instruments.run(tenant, pool, EngineInstruments.Failed, stagesShown, 0L)
      )
      SplitRunResult.Killed(rec)

    /** Whether the overrun that ended this attempt taught its shape what no plan of it knew: a
      * shown shape learns what every attempt measured ([[teachClosed]]), and this attempt's plan
      * priced the operator that fed the overrun exchange (its stage's root, and the operator whose
      * rows it counts, [[Measured.counted]]) with no learned correction. One the plan priced from a
      * learned correction overran anyway: learning did not cure it
      * ([[SplitFeedback.OverrunReasons]]). So a shape whose plan misjudges several operators learns
      * each one, one overrun at a time. False when no exchange overran.
      */
    private def taughtAnew: Boolean =
      val corrections = planned.plan.sizes.fold(Map.empty[Int, Correction])(_.corrections)
      r.shapeShown && r.shape.isDefined && overran.get.exists { (o, _) =>
        val root = graph.stage(graph.exchange(o.exchange).from).root
        !corrections.contains(root) && !corrections.contains(Measured.counted(planned.facts, root))
      }

    private def ended[A](reason: String, rec: SplitRecord): SplitRunResult[A] =
      quietly("feedback")(feedback.ended(r.poolKey, r.shape, reason, taught = taughtAnew))
      quietly("metrics") {
        splitInstruments.fallback(tenant, pool, reason)
        instruments.run(tenant, pool, EngineInstruments.Rerun, stagesShown, 0L)
      }
      SplitRunResult.Rerun(reason, rec)

  /** The run's reason for the writer's refusal `code`, counted by code, and logged at ERROR for a
    * code that means the manager wrote a bad spec.
    */
  private def writerRefusal(r: EngineRunRequest, code: String): String =
    if PlanWrite.Bugs.contains(code) then
      quietly("writer")(
        EngineRunner.log.error(s"engine run: the writer refused the manager's spec: $code")
      )
    quietly("metrics")(instruments.writerRefusal(r.poolKey.tenant, r.poolKey.pool, code))
    if code == PlanWrite.PlanDrift then EngineReasons.PlanDrift else SplitDecider.PlanRefused

  private def notStarted[A](r: EngineRunRequest, reason: String): SplitRunResult[A] =
    quietly("feedback")(feedback.ended(r.poolKey, r.shape, reason, taught = false))
    quietly("metrics")(splitInstruments.fallback(r.poolKey.tenant, r.poolKey.pool, reason))
    SplitRunResult.NotStarted(reason)

object EngineRunner:

  /** How close to the run's limit a failed send reads as the limit itself
    * ([[EngineReasons.RunTimeout]]): the node's deadline and the manager's are the same instant, on
    * two clocks.
    */
  val ExpiryMargin: FiniteDuration = 1.second

  /** The least bound of the run's own statements. */
  val SystemFloor: FiniteDuration = 10.seconds

  /** When a statement's run started (`atMs`, the run's clock), when the texts it signs expire
    * (`expires`) and when its time is spent (`deadline`, `System.nanoTime`): every attempt of the
    * run shares them (design: Phase 5, D9).
    */
  private final case class Started(atMs: Long, expires: Long, deadline: Long)

  /** What a second attempt keeps of the first: the record the first ended with (its tasks and
    * profile), the second's own record until it runs a task, and when the second started (`atMs`,
    * the run's clock), from which its gain is judged.
    */
  private final case class Earlier(record: SplitRecord, atMs: Long)

  private val log = org.slf4j.LoggerFactory.getLogger(classOf[EngineRunner])

  /** One attempt's task reports, as its nodes' closes answer them (node protocol 15), held until
    * the attempt teaches and dropped then ([[take]]), so a report lives no longer than its
    * attempt's teach, though the attempt does: an answered one for as long as its answer is held, a
    * re-planned one for as long as the attempt after it. A close that answers after the teach keeps
    * nothing, as nothing would teach it. None does: every end closes every node before it teaches,
    * and a close of a node another end is closing waits for that close's answer.
    */
  final class HeldReports:
    private val entries = new AtomicReference[Option[List[TaskEntry]]](Some(Nil))

    /** Adds what a close answered, unless the attempt has taught. */
    private[engine] def keep(es: List[TaskEntry]): Unit =
      entries.updateAndGet(_.map(_ ++ es)): Unit

    /** What the closes answered so far: Nil once taken. */
    private[engine] def read: List[TaskEntry] = entries.get.getOrElse(Nil)

    /** What the closes answered so far, which the attempt holds no longer, nor what any later close
      * answers.
      */
    private[engine] def take(): List[TaskEntry] = entries.getAndSet(None).getOrElse(Nil)

    /** What the attempt holds: None once taken. */
    private[engine] def held: Option[List[TaskEntry]] = entries.get

  /** What the ERROR log says when the writer's rows are not the plan's tasks: nothing of them. */
  val WriterAnswerMismatch = "engine run: the writer's answer does not list the plan's tasks"

  /** A close the node did not answer, for the failure log (no message of the node's). */
  private object CloseFailed extends Exception("close", null, false, false)

  /** A directive the node would refuse: a bug of the schedule, for the failure log. */
  private final case class BadDirective(rule: String) extends Exception(rule, null, false, false)

  /** The end of a run a node interrupted (a task's or the final stage's statement cancelled on its
    * node): read as a kill, never a reason, so the run does not run again and cools nothing.
    */
  private val Interrupted = "interrupted"

  /** A task's end, as the stage loop takes it: `startMs` after the run's start, lasting `ms`. */
  private final case class Done(
      stage: Int,
      task: Int,
      node: Int,
      answer: TaskAnswer,
      ms: Long,
      startMs: Long
  )
