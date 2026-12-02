package ai.starlake.quack.split

import ai.starlake.quack.SplitConfig
import ai.starlake.quack.edge.adapter.{NodeHold, NodeOutcome, SystemAnswer}
import ai.starlake.quack.model.{RunningNode, StatementKind}
import ai.starlake.quack.observability.metrics.SplitInstruments
import ai.starlake.quack.ondemand.state.SplitPinStore
import ai.starlake.quack.ondemand.telemetry.StatementTask
import ai.starlake.quack.route.RoleMatcher
import cats.effect.{IO, Outcome}
import cats.syntax.all.*

import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference, AtomicReferenceArray}
import scala.concurrent.duration.*

/** A split scan (plan E; spec, "How a distributed query runs", steps 4 to 7). In order:
  *   1. the caller ([[SplitCallers]]) and one idle node per fragment, the router's pick first, else
  *      `caller_busy` / `nodes_busy`;
  *   2. the writer on the coordinator, as the system principal after the pool's USE, with the run's
  *      id and the cap: any refusal or answer it cannot hold to the spec is `plan_refused`, counted
  *      by member; `QOD_SPLIT_PLAN_TIMEOUT_MS` bounds it (`timeout`), and a kill ends it
  *      (`Killed`);
  *   3. the gateway's time-travel check of the first fragment;
  *   4. the pin, renewed while every fragment moves in parallel, as the caller, into its partial
  *      table on the coordinator; the first that fails or is refused cancels the others;
  *   5. the cap's check (`too_many_groups`); no policy check, as every handle signs the statement's
  *      start set (decision 20);
  *   6. the combine, through the door's call: its answer, or `task_failed`.
  * A kill during the fragments, the check or the combine's call ends the run there (`Killed`):
  * nothing of steps 5 and 6 starts after it. Every end gives the nodes back once the fragments end,
  * the pin with them, and the caller and the partial tables at the end of the run: on an answer,
  * when it is closed. Nothing of the writer's answer, a task's SQL or a node's error is logged or
  * returned. A failure the run did not expect (an exception, not a node's answer) is logged through
  * plan C's [[SplitDecider.FailureLog]]: its step, class and frames, never its message, which can
  * quote the statement. `run` never fails.
  */
final class SplitRunner(
    cfg: SplitConfig,
    nodes: SplitNodes,
    callers: SplitCallers,
    pins: SplitPinStore,
    feedback: SplitFeedback,
    instruments: SplitInstruments,
    clock: () => Long = () => System.currentTimeMillis(),
    newRunId: () => String = () => SplitRun.newRunId(),
    failureLog: SplitDecider.FailureLog = SplitDecider.FailureLog.run
) extends SplitRunning:

  private val within: FiniteDuration = cfg.planTimeoutMs.millis

  /** `f`, a throw of it logged under `step` without its message, never raised: the feedback and the
    * meters a run's end writes must not turn an answer into an error.
    */
  private def quietly(step: String)(f: => Unit): Unit =
    try f
    catch case scala.util.control.NonFatal(e) => failureLog(step, e)

  def run[A](
      r: SplitRunRequest,
      combine: (RunningNode, String) => IO[NodeOutcome[A]]
  ): IO[SplitRunResult[A]] =
    val tenant = r.poolKey.tenant
    IO.uncancelable { poll =>
      IO(acquire(r)).flatMap {
        case Left(reason)   => IO.pure(notStarted(r, reason))
        case Right(claimed) =>
          val releaseNodes = IO(claimed.foreach(_._2.release()))
          // The caller is given back once: by the answer's close, or here on any other end.
          val held                      = new AtomicBoolean(true)
          val releaseCaller: () => Unit =
            () => if held.compareAndSet(true, false) then callers.release(tenant, r.user)
          // An answer the run produced just before a cancel took effect: closed here, not leaked.
          val answered = new AtomicReference[Option[() => Unit]](None)
          // Deferred, so a throw while the run is set up (its id) is an error of the IO, handled below.
          poll(
            IO.defer(written(r, claimed.map(_._1), releaseNodes, releaseCaller, answered, combine))
          )
            .handleErrorWith { e =>
              // A failure the run did not expect: logged without its message, an answer it had
              // already made closed, and the statement runs on one node, as written. The nodes and
              // the caller are given back below.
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

  /** The caller and the nodes, or why not: the router's pick is the coordinator, its claim the
    * statement's own slot (a hold on nothing here: the slot is the router's), when nothing else
    * runs there; one idle node is claimed for each other fragment. A refusal gives back what it
    * took.
    */
  private def acquire(r: SplitRunRequest): Either[String, Vector[(RunningNode, NodeHold)]] =
    if !callers.acquire(r.poolKey.tenant, r.user) then Left(SplitDecider.CallerBusy)
    else
      // What is taken so far, given back when anything below throws.
      var claimed = Vector.empty[(RunningNode, NodeHold)]
      try
        val roles       = RoleMatcher.preferred(StatementKind.Select)
        val coordinator =
          Option.when(
            r.slot.nodeId == r.preferred.nodeId && roles.contains(r.preferred.role) &&
              r.slot.idleBesides
          )(r.preferred -> NodeHold.none)
        val others = r.snapshot.nodes.filter(n =>
          n.nodeId != r.preferred.nodeId && roles.contains(n.role) &&
            r.snapshot.loadOf(n.nodeId).routable
        )
        val wanted = r.plan.spec.fragments
        coordinator.foreach(c => claimed = Vector(c))
        if coordinator.isDefined then
          others.foreach { n =>
            if claimed.size < wanted then
              nodes.claim(n.nodeId).foreach(h => claimed = claimed :+ (n -> h))
          }
        if claimed.size == wanted then Right(claimed)
        else
          claimed.foreach(_._2.release())
          callers.release(r.poolKey.tenant, r.user)
          Left(SplitDecider.NodesBusy)
      catch
        case scala.util.control.NonFatal(e) =>
          claimed.foreach(c => quietly("release")(c._2.release()))
          quietly("release")(callers.release(r.poolKey.tenant, r.user))
          failureLog("claim", e)
          Left(SplitDecider.PlanFailed)

  private def written[A](
      r: SplitRunRequest,
      workers: Vector[RunningNode],
      releaseNodes: IO[Unit],
      releaseCaller: () => Unit,
      answered: AtomicReference[Option[() => Unit]],
      combine: (RunningNode, String) => IO[NodeOutcome[A]]
  ): IO[SplitRunResult[A]] =
    val coordinator = workers.head
    val runId       = newRunId()
    val spec        = r.plan.spec.copy(run = Some(runId), cap = Some(cfg.maxPartialRows))
    val startedAt   = clock()
    val baseline    = feedback.baseline(r.poolKey, r.shape, r.decision.bytesRead.getOrElse(0L))
    // A kill while the writer runs ends the run there; the race cancels the writer's call.
    IO.race(r.killed, nodes.system(coordinator, r.use, spec.call, within)).flatMap {
      case Left(_) => IO.pure(SplitRunResult.Killed(SplitRecord(0, Nil)))
      case Right(SystemAnswer.Answered(Some(text))) =>
        WriterAnswer.parse(text, spec) match
          case None    => IO.pure(writerRefused(r, "other"))
          case Some(w) =>
            r.guard(w.fragments.head) match
              // Whatever the guard says, history and the meters see one of two reasons.
              case Some(reason) =>
                IO.pure(
                  notStarted(
                    r,
                    if reason == SplitRun.TimeTravelRefused then SplitRun.TimeTravelRefused
                    else SplitRun.TaskRefused
                  )
                )
              case None =>
                new Launch(r, coordinator, workers, runId, spec, w, startedAt, baseline)
                  .run(releaseNodes, releaseCaller, answered, combine)
      case Right(SystemAnswer.Answered(None))   => IO.pure(writerRefused(r, "other"))
      case Right(SystemAnswer.Refused(message)) =>
        IO.pure(writerRefused(r, SplitRun.writerMember(message)))
      case Right(SystemAnswer.Failed)   => IO.pure(notStarted(r, SplitDecider.PlanFailed))
      case Right(SystemAnswer.TimedOut) => IO.pure(notStarted(r, SplitDecider.Timeout))
    }

  /** One launched run: its fragments, their partial tables, the checks and the combine. */
  private final class Launch(
      r: SplitRunRequest,
      coordinator: RunningNode,
      workers: Vector[RunningNode],
      runId: String,
      spec: WriterSpec,
      w: WriterAnswer,
      startedAt: Long,
      baseline: Option[Double]
  ):
    private val tenant = r.poolKey.tenant
    private val n      = workers.size
    private val tasks  = new AtomicReferenceArray[StatementTask](n)

    private def record(extra: List[StatementTask] = Nil): SplitRecord =
      SplitRecord(n, (0 until n).toList.flatMap(i => Option(tasks.get(i))) ++ extra)

    /** Every partial table dropped, once, each drop bounded; a failure leaves the table to the
      * node's restart (the internal catalog is in memory).
      */
    private val dropped           = new AtomicBoolean(false)
    private val dropAll: IO[Unit] = IO.defer(
      if dropped.compareAndSet(false, true) then
        // Uncancelable: a cancel mid-traversal must not leave the rest of the tables behind (the
        // CAS above keeps the cancel's own finalizer from running them again).
        IO.uncancelable(_ =>
          w.drop.toList.traverse_(sql =>
            nodes
              .system(coordinator, None, sql, within)
              .void
              .handleError(e => failureLog("drop", e))
          )
        )
      else IO.unit
    )

    def run[A](
        releaseNodes: IO[Unit],
        releaseCaller: () => Unit,
        answered: AtomicReference[Option[() => Unit]],
        combine: (RunningNode, String) => IO[NodeOutcome[A]]
    ): IO[SplitRunResult[A]] =
      val pinned = spec.snapshot.fold(IO.unit)(s =>
        IO.blocking {
          pins.sweep()
          pins.pin(runId, tenant, r.poolKey.tenantDb, s, SplitPinStore.LeaseSec)
        }
      )
      val unpin = IO.blocking(pins.unpin(runId)).handleError(e => failureLog("unpin", e))
      val renew =
        (IO.sleep(SplitPinStore.RenewSec.seconds) *>
          IO.blocking(pins.renew(runId, SplitPinStore.LeaseSec))
            .handleError(e => failureLog("renew", e))).foreverM
      // The pin is taken masked and its unpin installed at once, so a cancel during or right after
      // the pin's insert still removes the row. The workers go back before the pin.
      IO.uncancelable { poll =>
        pinned.attempt.flatMap {
          case Left(e) =>
            IO(failureLog("pin", e)).as(notStarted[A](r, SplitDecider.PlanFailed))
          case Right(_) =>
            poll(IO.race(r.killed, renew.background.surround(fragments)))
              .guarantee(releaseNodes *> unpin)
              .flatMap {
                case Left(_)             => dropAll.as(SplitRunResult.Killed(record()))
                case Right(Some(reason)) => dropAll.as(ended[A](reason, record()))
                // A kill during the cap's check or before the combine's send ends the run there:
                // neither starts after it (decision 11). An answer the race gave up is already in
                // `answered`, so it is closed.
                case Right(None) =>
                  poll(IO.race(r.killed, checked(releaseCaller, answered, combine))).flatMap {
                    case Left(_) =>
                      closeAnswer(answered) *> dropAll.as(SplitRunResult.Killed(record()))
                    case Right(result) => IO.pure(result)
                  }
              }
              // A failure the run did not expect past the pin: logged, the partials dropped, and
              // the statement rerun on one node, as the run launched fragments (decision 12).
              .handleErrorWith { e =>
                IO(failureLog("run", e)) *> dropAll.as(ended[A](SplitRun.TaskFailed, record()))
              }
              .onCancel(closeAnswer(answered) *> dropAll)
        }
      }

    /** An answer already made, closed (its own close drops the partials, once). */
    private def closeAnswer(answered: AtomicReference[Option[() => Unit]]): IO[Unit] =
      IO(answered.get.foreach(close => quietly("close")(close())))

    /** Every fragment moved (None), or the reason of the first that did not. */
    private def fragments: IO[Option[String]] =
      workers.zipWithIndex.toList
        .parTraverse_((worker, f) => one(worker, f))
        .as(Option.empty[String])
        .recover { case SplitRunner.FragmentEnded(reason) => Some(reason) }

    private def one(worker: RunningNode, f: Int): IO[Unit] =
      IO(clock()).flatMap { t0 =>
        def task(status: String): IO[Unit] =
          IO(
            tasks.set(f, StatementTask(worker.nodeId, StatementTask.Fragment, clock() - t0, status))
          )
        nodes
          .transfer(
            Transfer(
              worker,
              coordinator,
              r.principal,
              r.use,
              w.fragments(f),
              w.create(f),
              w.load(f),
              SplitRun.streamOf(runId, f)
            )
          )
          .attempt
          .flatMap {
            case Right(TransferResult.Moved)   => task(StatementTask.Ok)
            case Right(TransferResult.Refused) =>
              task(StatementTask.Refused) *> IO.raiseError(
                SplitRunner.FragmentEnded(SplitRun.TaskRefused)
              )
            case Right(TransferResult.Failed) =>
              task(StatementTask.Failed) *> IO.raiseError(
                SplitRunner.FragmentEnded(SplitRun.TaskFailed)
              )
            case Left(e) =>
              IO(failureLog("fragment", e)) *> task(StatementTask.Failed) *>
                IO.raiseError(SplitRunner.FragmentEnded(SplitRun.TaskFailed))
          }
          .onCancel(task(StatementTask.Cancelled))
      }

    /** The partial-row cap's check, then the combine. No policy check: every handle of the
      * statement signs its start set (decision 20), so the answer is the start set's either way.
      */
    private def checked[A](
        releaseCaller: () => Unit,
        answered: AtomicReference[Option[() => Unit]],
        combine: (RunningNode, String) => IO[NodeOutcome[A]]
    ): IO[SplitRunResult[A]] =
      w.over
        .fold(IO.pure(Option(false)))(check =>
          nodes.system(coordinator, None, check, within).map {
            case SystemAnswer.Answered(Some("true"))  => Some(true)
            case SystemAnswer.Answered(Some("false")) => Some(false)
            case _                                    => None
          }
        )
        .flatMap {
          case Some(false) => combined(releaseCaller, answered, combine)
          case Some(true)  => dropAll.as(ended(SplitRun.TooManyGroups, record()))
          case None        => dropAll.as(ended(SplitRun.TaskFailed, record()))
        }

    private def combined[A](
        releaseCaller: () => Unit,
        answered: AtomicReference[Option[() => Unit]],
        combine: (RunningNode, String) => IO[NodeOutcome[A]]
    ): IO[SplitRunResult[A]] =
      IO.uncancelable { poll =>
        IO(clock()).flatMap { c0 =>
          poll(combine(coordinator, w.combine)).attempt.flatMap {
            case Right(NodeOutcome.Ok(value, latency, close)) =>
              val rec = record(
                List(
                  StatementTask(
                    coordinator.nodeId,
                    StatementTask.Combine,
                    latency,
                    StatementTask.Ok
                  )
                )
              )
              val finished = new AtomicBoolean(false)
              // The door's close runs once, with the caller's release and the drops.
              val closeAll: () => Unit = () =>
                if finished.compareAndSet(false, true) then
                  try close()
                  finally
                    // The caller at once, so its next statement does not find it busy; the drops,
                    // which book nothing on any node, follow in the background.
                    releaseCaller()
                    dropAll.unsafeRunAndForget()(using cats.effect.unsafe.implicits.global)
              answered.set(Some(closeAll))
              quietly("feedback")(completed(rec))
              IO.pure(SplitRunResult.Answered(value, closeAll, coordinator, latency, rec))
            case other =>
              other.swap.foreach(e => failureLog("combine", e))
              val rec = record(
                List(
                  StatementTask(
                    coordinator.nodeId,
                    StatementTask.Combine,
                    clock() - c0,
                    StatementTask.Failed
                  )
                )
              )
              dropAll.as(ended(SplitRun.TaskFailed, rec))
          }
        }
      }

    /** Feedback and metrics of a run whose combine answered, timed to that answer. */
    private def completed(rec: SplitRecord): Unit =
      val runMs         = clock() - startedAt
      val fragmentMs    = rec.tasks.filter(_.mode == StatementTask.Fragment).map(_.durationMs).sum
      val fragmentBytes = r.plan.fragmentBytes.sum
      val gain = feedback.completed(r.poolKey, r.shape, runMs, baseline, fragmentMs, fragmentBytes)
      instruments.run(
        tenant,
        r.poolKey.pool,
        SplitRun.Mode,
        SplitRun.Completed,
        n,
        runMs / 1000.0,
        r.plan.smallTableBytes,
        r.decision.bytesRead.filter(_ > 0).map(b => fragmentBytes.toDouble / b)
      )
      gain.foreach(instruments.gain(tenant, r.poolKey.pool, _))

    private def ended[A](reason: String, rec: SplitRecord): SplitRunResult[A] =
      quietly("feedback")(feedback.ended(r.poolKey, r.shape, reason))
      quietly("metrics") {
        instruments.fallback(tenant, r.poolKey.pool, reason)
        instruments.run(
          tenant,
          r.poolKey.pool,
          SplitRun.Mode,
          SplitRun.Rerun,
          n,
          (clock() - startedAt) / 1000.0,
          r.plan.smallTableBytes,
          None
        )
      }
      SplitRunResult.Rerun(reason, rec)

  private def writerRefused[A](r: SplitRunRequest, member: String): SplitRunResult[A] =
    quietly("metrics")(instruments.writerRefusal(r.poolKey.tenant, r.poolKey.pool, member))
    notStarted(r, SplitDecider.PlanRefused)

  private def notStarted[A](r: SplitRunRequest, reason: String): SplitRunResult[A] =
    quietly("feedback")(feedback.ended(r.poolKey, r.shape, reason))
    quietly("metrics")(instruments.fallback(r.poolKey.tenant, r.poolKey.pool, reason))
    SplitRunResult.NotStarted(reason)

object SplitRunner:

  /** Ends the parallel fragments at the first that did not move, cancelling the others. */
  private final case class FragmentEnded(reason: String)
      extends Exception(reason, null, false, false)
