package ai.starlake.quack.split

import ai.starlake.quack.edge.adapter.{NodeHold, NodeOutcome, NodeSlot, SystemAnswer}
import ai.starlake.quack.edge.authz.NodePrincipal
import ai.starlake.quack.model.{PoolKey, RunningNode}
import ai.starlake.quack.ondemand.telemetry.StatementTask
import ai.starlake.quack.route.PoolSnapshot
import cats.effect.IO

import java.security.SecureRandom
import java.util.HexFormat
import scala.concurrent.duration.FiniteDuration

/** The names a distributed run (plan E) uses: why it reran on one node (spec, "When a query runs on
  * one node"; besides plan C's [[SplitDecider]] reasons), its mode and outcomes as metrics and
  * history read them, the writer's spec members, a run's id and its partials' stream names.
  */
object SplitRun:
  val TaskFailed        = "task_failed"
  val TaskRefused       = "task_refused"
  val TooManyGroups     = "too_many_groups"
  val TimeTravelRefused = "time_travel_refused"
  // The spec's `policy_changed` is not produced: every handle signs the statement's start set
  // (decision 20, the owner's).

  /** `qod_split_total`'s mode, and statement history's `run_mode` of a completed run or a rerun. */
  val Mode      = "split_scan"
  val RunMode   = "split_scan"
  val RerunMode = "split_scan_rerun"

  val Completed = "completed"
  val Rerun     = "rerun"

  /** The members of the writer's spec (qod-node split_write.cpp, version 2), the label of
    * `qod_split_writer_refusals_total`.
    */
  val WriterMembers: Set[String] =
    ai.starlake.quack.observability.metrics.SplitInstruments.WriterMembers

  private val WriterMarker = "qod_split_write: "

  /** The spec member a writer refusal names: the first word after `qod_split_write: `, up to its
    * first character that is not a lowercase letter, when it is one of [[WriterMembers]]; else
    * `other`. The refusal's text is read here only, never shown or logged.
    */
  def writerMember(message: String): String =
    val at = if message == null then -1 else message.indexOf(WriterMarker)
    if at < 0 then "other"
    else
      val word = message.substring(at + WriterMarker.length).takeWhile(c => c >= 'a' && c <= 'z')
      if WriterMembers.contains(word) then word else "other"

  /** The load stream of fragment `fragment` of run `runId`: also its partial table's name. */
  def streamOf(runId: String, fragment: Int): String = s"p_${runId}_$fragment"

  private val random = new SecureRandom()

  /** A run id: 32 lowercase hex digits, what the writer reads as `run`. */
  def newRunId(): String =
    val bytes = new Array[Byte](16)
    random.nextBytes(bytes)
    HexFormat.of().formatHex(bytes)

/** What the router hands a run: the pool and its snapshot, the node it picked (the coordinator when
  * idle), the caller as every fragment runs (principal and user), the pool's USE prelude, the
  * statement's shape, plan C's decision and its plan. `guard` is the gateway's time-travel check of
  * a policy holder (`ProtectedWriteGuard`), asked of the first fragment's text before any launches:
  * the fallback reason when it refuses. `killed` completes when the statement is killed.
  */
final case class SplitRunRequest(
    poolKey: PoolKey,
    snapshot: PoolSnapshot,
    preferred: RunningNode,
    /** The statement's own slot on `preferred`, reserved by the router at the pick: the
      * coordinator's claim when nothing else runs there. The run never releases it; the router
      * does.
      */
    slot: NodeSlot,
    principal: NodePrincipal,
    user: String,
    use: Option[String],
    shape: Option[String],
    decision: SplitDecision,
    plan: ScanPlan,
    guard: String => Option[String],
    killed: IO[Unit]
)

/** What statement history keeps of a run: its fragments and its tasks. */
final case class SplitRecord(fragments: Int, tasks: List[StatementTask]):
  def computeMs: Long = tasks.map(_.durationMs).sum

/** How a run ended. `Answered`: the combine's answer, whose `close` also drops the partials and
  * gives the caller back (idempotent with the router's close-once); `Rerun`: the run ended before
  * the answer's first byte, so the statement runs on one node, as written; `NotStarted`: no
  * fragment launched, so it runs on one node as plan C would have it; `Killed`: an admin kill or a
  * token revocation stopped it.
  */
enum SplitRunResult[+A]:
  case Answered(
      value: A,
      close: () => Unit,
      coordinator: RunningNode,
      latencyMs: Long,
      record: SplitRecord
  )
  case Rerun(reason: String, record: SplitRecord) extends SplitRunResult[Nothing]
  case NotStarted(reason: String)                 extends SplitRunResult[Nothing]
  case Killed(record: SplitRecord)                extends SplitRunResult[Nothing]

/** A split run (plan E): [[SplitRunner]] in production. `combine` sends the run combine to a node
  * as the system principal through the door's own node call.
  */
trait SplitRunning:
  def run[A](
      request: SplitRunRequest,
      combine: (RunningNode, String) => IO[NodeOutcome[A]]
  ): IO[SplitRunResult[A]]

object SplitRunning:

  /** Runs nothing: a statement plan C would split runs on one node under its decision's reason. */
  val Off: SplitRunning = new SplitRunning:
    def run[A](
        request: SplitRunRequest,
        combine: (RunningNode, String) => IO[NodeOutcome[A]]
    ): IO[SplitRunResult[A]] = IO.pure(SplitRunResult.NotStarted(request.decision.reason))

/** One fragment's move: run `fragment` on `worker` as `principal` (after `use`), and load its
  * result into the coordinator's partial table (`create`, then `load`, which reads `stream`).
  */
final case class Transfer(
    worker: RunningNode,
    coordinator: RunningNode,
    principal: NodePrincipal,
    use: Option[String],
    fragment: String,
    create: String,
    load: String,
    stream: String
)

/** How a fragment's move ended: its partial loaded, the node's refusal of the fragment (a
  * permission refusal: `task_refused`, never a denial), or anything else (`task_failed`).
  */
enum TransferResult:
  case Moved
  case Refused
  case Failed

/** The node side of a run ([[QuackSplitNodes]] in production). */
trait SplitNodes:
  def claim(nodeId: String): Option[NodeHold]

  /** One statement of the manager's own on `node`, as the system principal, after `use` (the pool's
    * USE prelude) on the same connection when set: the writer's call carries it, as it binds the
    * caller's statement; the partial-row check and the drops name the run's tables in full.
    */
  def system(
      node: RunningNode,
      use: Option[String],
      sql: String,
      within: FiniteDuration
  ): IO[SystemAnswer]
  def transfer(t: Transfer): IO[TransferResult]
