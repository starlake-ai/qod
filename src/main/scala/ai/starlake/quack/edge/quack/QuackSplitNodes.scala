package ai.starlake.quack.edge.quack

import ai.starlake.quack.edge.FlightSqlRouter
import ai.starlake.quack.edge.adapter.{NodeHold, NodeLoadTracker, QuackTransport, SystemAnswer}
import ai.starlake.quack.edge.authz.NodePrincipal
import ai.starlake.quack.model.RunningNode
import ai.starlake.quack.split.{SplitDecider, SplitNodes, Transfer, TransferResult}
import cats.effect.{IO, Outcome, Resource}
import cats.syntax.all.*

import scala.concurrent.duration.*

/** The node side of a split run (plan E) over the manager's raw Quack links ([[QuackNodeLink]]):
  * idle nodes claimed through the load tracker (`held`, which routing ignores), the manager's own
  * one-cell statements through the adapter, and each fragment's move.
  *
  * A move opens two cancelable links: one to the worker, whose statements follow session handles of
  * the caller, one to the coordinator, whose follow the system principal's. The fragment is
  * PREPAREd on the worker with no inline rows and its batches FETCHed one by one; each
  * FETCH_RESPONSE's chunk blob goes to the coordinator's load as a SEND_DATA_REQUEST, its header
  * and a slice of the FETCH answer, byte for byte (decisions 3, 28): the manager reads headers and
  * batch counters only, and each relay step holds a step of `budget` from its FETCH to the
  * coordinator's answer. Each link heartbeats on its own every third of `nodeLeaseSec` while the
  * move runs (decision 19); a heartbeat not answered within the lease less that interval and a
  * slack ([[QuackSplitNodes.beatBound]]), or refused, fails the move (decision 10). On every end
  * but a clean one, a cancel included, each link sends a CANCEL_REQUEST, then closes with a
  * DISCONNECT, each bounded by [[QuackSplitNodes.EndWithin]]; the open is bounded by the lease.
  * Nothing of a node's error leaves this class but its class: refused (a `QoD: ` refusal of the
  * caller's statement) or failed.
  */
final class QuackSplitNodes(
    tracker: NodeLoadTracker,
    authorizer: (RunningNode, NodePrincipal) => () => String,
    systemCell: (RunningNode, Option[String], String, FiniteDuration, Throwable => Unit) => IO[
      SystemAnswer
    ],
    transport: QuackTransport,
    stillServes: RunningNode => Boolean,
    nodeLeaseSec: Int,
    budget: RelayBudget,
    failureLog: SplitDecider.FailureLog
) extends SplitNodes:

  private val hello = QuackSplitNodes.hello(nodeLeaseSec)
  private val lease = nodeLeaseSec.seconds
  private val Cq    = 1L

  def claim(nodeId: String): Option[NodeHold] = tracker.tryClaimIdle(nodeId)

  def system(
      node: RunningNode,
      use: Option[String],
      sql: String,
      within: FiniteDuration
  ): IO[SystemAnswer] =
    systemCell(node, use, sql, within, e => failureLog("split_system_call", e))

  def transfer(t: Transfer): IO[TransferResult] =
    (link(t.worker, t.principal), link(t.coordinator, NodePrincipal.System)).tupled.use {
      case (Right(worker), Right(loader)) =>
        // CANCEL before the DISCONNECT the links' release sends: a DISCONNECT alone waits for the
        // FETCH that holds the connection, a CANCEL aborts the node's statement at once.
        val cancelBoth =
          (
            worker.cancel(QuackSplitNodes.EndWithin),
            loader.cancel(QuackSplitNodes.EndWithin)
          ).parTupled.void
        IO.race(heartbeats(worker, loader), move(t, worker, loader))
          .map(_.merge)
          .guaranteeCase {
            case Outcome.Succeeded(result) =>
              result.flatMap(r => IO.whenA(r != TransferResult.Moved)(cancelBoth))
            case _ => cancelBoth
          }
      case _ => IO.pure(TransferResult.Failed)
    }

  /** A cancelable link to `node`, its handles `principal`'s. The open is bounded by the lease; the
    * close by [[QuackSplitNodes.EndWithin]]. A connection the node made past the open's bound, or
    * whose DISCONNECT was lost, stays on the node until it restarts (decision 15, the owner's
    * residual shared with the native front door).
    */
  private def link(
      node: RunningNode,
      principal: NodePrincipal
  ): Resource[IO, Either[LinkFailure, QuackNodeLink]] =
    Resource.makeFull[IO, Either[LinkFailure, QuackNodeLink]](poll =>
      poll(
        QuackNodeLink
          .open(
            transport,
            node,
            hello,
            QuackWire.InvalidIndex,
            authorizer(node, principal),
            NodeHold.none,
            () => stillServes(node),
            cancelable = true
          )
          .map(_.map(_._1))
          .timeoutTo(
            lease,
            IO.pure(Left(LinkFailure.Transient("no answer to the connection request")))
          )
      )
    )(
      _.fold(
        _ => IO.unit,
        _.close().timeoutTo(QuackSplitNodes.EndWithin, IO.unit).handleError(_ => ())
      )
    )

  /** The links' liveness while the move runs (decisions 10, 19): each link beats on its own loop,
    * [[QuackSplitNodes.beatEvery]] after its previous beat answered, and each beat is bounded by
    * [[QuackSplitNodes.beatBound]], the lease less that interval and a slack, so the manager sends
    * a link's beats at most the lease less the slack apart, the slack covering a beat's transit,
    * and a slow beat on one link holds back no other. The first beat not answered within its bound,
    * or refused, ends the move as failed. It never ends otherwise: the move's end cancels it.
    */
  private def heartbeats(worker: QuackNodeLink, loader: QuackNodeLink): IO[TransferResult] =
    val every                                       = QuackSplitNodes.beatEvery(lease)
    val bound                                       = QuackSplitNodes.beatBound(lease)
    def beats(l: QuackNodeLink): IO[TransferResult] =
      (IO.sleep(every) *>
        l.heartbeat()
          .timeoutTo(bound, IO.pure(Left(LinkFailure.Transient("no answer to a heartbeat"))))
          .map(_.isRight))
        .iterateWhile(identity)
        .as(TransferResult.Failed)
    IO.race(beats(worker), beats(loader)).map(_.merge)

  private def move(t: Transfer, worker: QuackNodeLink, loader: QuackNodeLink): IO[TransferResult] =
    val used = t.use.fold(IO.pure[Either[LinkFailure, Unit]](Right(())))(worker.runDiscard(_, Cq))
    used.flatMap {
      case Left(f)   => IO.pure(failure(f))
      case Right(()) =>
        worker.start(t.fragment, Cq).flatMap {
          case Left(f)              => IO.pure(failure(f))
          case Right(Left(error))   => IO.pure(QuackSplitNodes.classify(error))
          case Right(Right(result)) =>
            loader.runDiscard(t.create, Cq).flatMap {
              case Left(_)   => IO.pure(TransferResult.Failed)
              case Right(()) =>
                loader.start(t.load, Cq).flatMap {
                  case Right(Right(loading)) => relay(t, worker, result, loader, loading, 1L, 0L)
                  case _                     => IO.pure(TransferResult.Failed)
                }
            }
        }
    }

  /** Batch `batch` of the worker's result into the load, `sent` batches loaded so far. */
  private def relay(
      t: Transfer,
      worker: QuackNodeLink,
      result: QuackWire.Hugeint,
      loader: QuackNodeLink,
      loading: QuackWire.Hugeint,
      batch: Long,
      sent: Long
  ): IO[TransferResult] =
    if batch > QuackSplitNodes.MaxBatches then IO.pure(TransferResult.Failed)
    else
      // One relay step holds a step of the budget from its FETCH until the coordinator answered
      // its SEND_DATA, as the FETCH answer is held whole meanwhile (decision 28). Left: the move's
      // end; Right(true): a batch went; Right(false): the result ended.
      budget.step
        .use[Either[TransferResult, Boolean]](_ =>
          worker.fetchRaw(result, batch, Cq).flatMap {
            case Left(f) => IO.pure(Left(failure(f)))
            case Right(resp) if QuackWire.messageType(resp) == QuackWire.Type.ErrorResponse =>
              IO.pure(
                Left(
                  QuackSplitNodes.classify(QuackWire.decodeErrorText(resp).getOrElse("node error"))
                )
              )
            case Right(resp) =>
              QuackWire.fetchPayload(resp) match
                case Left(_)                       => IO.pure(Left(TransferResult.Failed))
                case Right(p) if p.chunkCount == 0 => IO.pure(Right(false))
                case Right(p)                      =>
                  loader
                    .sendData(Cq, t.stream, sent + 1, resp, p)
                    .map(_.fold(_ => Left(TransferResult.Failed), _ => Right(true)))
          }
        )
        .flatMap {
          case Left(end)    => IO.pure(end)
          case Right(true)  => relay(t, worker, result, loader, loading, batch + 1, sent + 1)
          case Right(false) =>
            loader.endData(Cq, t.stream, sent).flatMap {
              case Left(_)   => IO.pure(TransferResult.Failed)
              case Right(()) =>
                loader
                  .finish(loading, Cq)
                  .map(_.fold(_ => TransferResult.Failed, _ => TransferResult.Moved))
            }
        }

  private def failure(f: LinkFailure): TransferResult = f match
    case LinkFailure.Permanent(message) => QuackSplitNodes.classify(message)
    case _                              => TransferResult.Failed

object QuackSplitNodes:

  /** The least interval between two heartbeats of a link: below any lease (whole seconds, at least
    * one), so a beat always has time to answer within it.
    */
  val MinBeatEvery: FiniteDuration = 250.millis

  /** What a heartbeat's bound leaves of the lease after the interval: the next beat's way to the
    * node.
    */
  val BeatSlack: FiniteDuration = 50.millis

  /** The least bound of a heartbeat. */
  val MinBeatBound: FiniteDuration = 100.millis

  /** The interval between a link's heartbeats at `lease`: a third of it, at least [[MinBeatEvery]],
    * so strictly below any lease.
    */
  def beatEvery(lease: FiniteDuration): FiniteDuration = (lease / 3).max(MinBeatEvery)

  /** One heartbeat's bound at `lease`: the lease less [[beatEvery]] and [[BeatSlack]], at least
    * [[MinBeatBound]] (about 617 ms at a 1 s lease). A beat answered at its bound is followed by
    * the next one `beatEvery` later, still [[BeatSlack]] inside the lease.
    */
  def beatBound(lease: FiniteDuration): FiniteDuration =
    (lease - beatEvery(lease) - BeatSlack).max(MinBeatBound)

  /** The most batches one fragment may send, as [[QuackNodeLink]] bounds a drain. */
  val MaxBatches: Long = 1_000_000L

  /** The bound of a link's CANCEL and of its DISCONNECT. A node that does not answer them in time
    * keeps what the connection holds until it restarts (decision 15, the owner's residual shared
    * with the native front door); the CANCEL sent first has aborted its statement when it arrived.
    */
  val EndWithin: FiniteDuration = 2.seconds

  /** The hello of a manager link: protocol 3, the manager's lease (a node refuses 0). The token
    * goes in as `auth_string` at [[QuackNodeLink.open]].
    */
  def hello(nodeLeaseSec: Int): QuackWire.ConnectionRequest =
    QuackWire.ConnectionRequest(
      "",
      "v2.0.1",
      "qod-manager",
      QuackFrontDoor.ProtocolVersion,
      QuackFrontDoor.ProtocolVersion,
      "qod-split",
      nodeLeaseSec.toLong
    )

  /** A node's error for a move: its refusal of the caller's statement is `Refused` (the run reruns,
    * never a denial: the rerun on one node meets the same refusal and books it), anything else
    * `Failed`.
    */
  def classify(message: String): TransferResult =
    if FlightSqlRouter.isNodeRefusal(message, verifiedUnavailable = false) then
      TransferResult.Refused
    else TransferResult.Failed
