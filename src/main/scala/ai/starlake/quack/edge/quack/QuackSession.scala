package ai.starlake.quack.edge.quack

import ai.starlake.quack.edge.{FlightSqlRouter, HandshakeBound, RouterFailure}
import ai.starlake.quack.edge.adapter.{CommitOnClose, QuackError}
import ai.starlake.quack.model.StatementKind
import cats.effect.{Deferred, IO}
import cats.effect.std.Mutex
import cats.syntax.all.*

import java.security.SecureRandom
import java.time.Instant
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import scala.collection.concurrent.TrieMap

/** The COMMIT a stamped write owes until its whole result is read (none for any other statement).
  * One side gets it: the front door, which sends it ([[take]]), or a stop, which calls it off
  * ([[tryDisarm]]: the router asks before it records a kill or a time limit). So no stamped write
  * recorded killed or timed out is kept, and a kill or a time limit leaves one whose COMMIT is
  * under way to finish, as for an Arrow answer.
  */
final class OwedCommit(stamped: Boolean) extends CommitOnClose:
  import OwedCommit.State

  private val state = new AtomicReference(if stamped then State.Owed else State.NotOwed)
  @volatile private var committed = false
  @volatile private var over      = false

  /** The COMMIT [[take]] handed out succeeded. */
  def succeeded(): Unit = committed = true

  /** The COMMIT [[take]] handed out was answered, or its answer is lost. */
  def ended(): Unit = over = true

  override def committedAtEnd: Boolean = committed

  /** True for the one caller that is to send the COMMIT. */
  def take(): Boolean = state.compareAndSet(State.Owed, State.Taken)

  def disarm(): Unit =
    tryDisarm()
    ()

  override def tryDisarm(): Boolean =
    state.compareAndSet(State.Owed, State.CalledOff) || state.get() != State.Taken

  /** The COMMIT was sent and has not ended so far. */
  def underWay: Boolean = state.get() == State.Taken && !over

  /** A stop called the COMMIT off: the write is not kept, whatever the node answers. */
  def calledOff: Boolean = state.get() == State.CalledOff

  /** The write is not kept so far: its COMMIT is still owed, or was called off. */
  def notKept: Boolean = state.get() == State.Owed || calledOff

object OwedCommit:
  private enum State:
    case NotOwed, Owed, Taken, CalledOff

/** The client's current statement: the node connection it runs on and how to finish it. A Quack
  * connection has at most one live statement (a new PREPARE supersedes the previous one, as on a
  * node). `commit` is what an author-stamping bracket owes until the client, or the manager for it
  * (`end`), read the whole result; `drainedAt` is stamped then, after which the link stays open for
  * a grace period (the client fetches ahead from several threads and late fetches must still reach
  * the node) until the sweeper, the next statement or the disconnect finishes it. `close` is the
  * router's close-and-deregister handle. `excerptWithheld`: the statement runs for a principal with
  * column or row policies, so an ERROR_RESPONSE the node answers a later FETCH or SEND_DATA with
  * reaches the client without DuckDB's excerpt of the statement
  * ([[ai.starlake.quack.edge.policy.StatementExcerpt]]). `retire` ends the router's registration of
  * a statement served in full (its kill handle and its deadline) and leaves the link open for the
  * drain grace: a kill or a time limit then has nothing to stop, and must not end a client
  * transaction the statement no longer runs in (GHSA-5px6-7m8w-p99q). `failed` tells the router of
  * the error that ended the answer ([[ai.starlake.quack.edge.Routed]]). `sentOutside`: it was sent
  * outside a transaction, though a BEGIN further on may open one on its link.
  */
final case class QuackStatement(
    link: QuackNodeLink,
    nodeId: String,
    kind: StatementKind,
    clientQueryId: Long,
    close: () => Unit,
    excerptWithheld: Boolean,
    commit: OwedCommit,
    retire: () => Unit = () => (),
    failed: QuackError => Option[RouterFailure] = _ => None,
    tx: FlightSqlRouter.TransactionControl = FlightSqlRouter.TransactionControl(false, None),
    sentOutside: Boolean = false
):
  val finished: AtomicBoolean                     = new AtomicBoolean(false)
  val closed: AtomicBoolean                       = new AtomicBoolean(false)
  val drainedAt: AtomicReference[Option[Instant]] = new AtomicReference(None)

  /** Set once a kill or a time limit had the node interrupt the statement and released its link:
    * finishing it later interrupts nothing more.
    */
  val stopped: AtomicBoolean = new AtomicBoolean(false)

  /** The error the client read when it ended this statement's answer: the first one, as what the
    * node says after it is about a connection already closed.
    */
  val failure: AtomicReference[Option[Array[Byte]]] = new AtomicReference(None)

  /** Set once the node took a SEND_DATA for the statement: the client feeds it its rows. Such a
    * client reads the one row of the result, the count, and asks for nothing after it.
    */
  val fedByClient: AtomicBoolean = new AtomicBoolean(false)

  /** Set once the session's transaction ended with this answer read to its end: the link is then
    * the statement's alone, to disconnect when it is finished.
    */
  val detached: AtomicBoolean = new AtomicBoolean(false)

  /** The node's end of the result, when the manager read it ahead of the client: what every later
    * FETCH is answered, as the COMMIT closed the result on the node.
    */
  val end: AtomicReference[Option[Array[Byte]]] = new AtomicReference(None)

/** One client connection to the front door: the bound principal, the client's hello (its protocol
  * generation and DuckDB version drive what the relay may forward), the heartbeat lease, the
  * session TTL, and the current statement. `txLink` is the node connection kept open across
  * statements while the client holds an explicit transaction.
  */
final class QuackSession(
    val connectionId: String,
    val bound: HandshakeBound,
    val hello: QuackWire.ConnectionRequest,
    val heartbeatSec: Long,
    val expiresAt: Instant,
    val mutex: Mutex[IO],
    /** Completes once the client is gone (its heartbeat lease lapsed) or the manager stops: the
      * lone read the session's PREPARE runs, if any, which holds `mutex` for as long as it runs, is
      * then cancelled and answered with this error.
      */
    val left: Deferred[IO, String]
):
  /** Set while a fiber of the front door's ends this session, or its finished statement: there is
    * one at a time.
    */
  val releasing: AtomicBoolean = new AtomicBoolean(false)

  val current: AtomicReference[Option[QuackStatement]]         = new AtomicReference(None)
  val txLink: AtomicReference[Option[(String, QuackNodeLink)]] = new AtomicReference(None)

  /** The [[QuackStatement.failure]] of the last statement to leave `current`. A client fetches and
    * sends data from several threads and shows the first error any of them reads, so each reads
    * this one, not that the result is closed.
    */
  val lastFailure: AtomicReference[Option[Array[Byte]]] = new AtomicReference(None)

  /** The text of the client's latest PREPARE: what an error relayed for it may echo, which the
    * front door leaves as written ([[QuackFrontDoor]]'s `shownToSession`).
    */
  val statementText: AtomicReference[String] = new AtomicReference("")

  /** A fresh link a node answered a statement on, between the router's Ok and the front door
    * storing the statement: the PREPARE releases it if it ends before then (cancelled), so the link
    * and its hold on the node are never orphaned.
    */
  val handoff: AtomicReference[Option[QuackNodeLink]] = new AtomicReference(None)

  /** The fence, with the answer it gives: raised when the client transaction on `txLink` ended on
    * the node behind the client's back (an admin kill disconnected it, or a statement or its
    * session handle failed on its link). The client still believes it is inside a transaction, so
    * every statement is refused with that answer until it rolls back (or its COMMIT fails, which
    * also ends the transaction on the client side).
    */
  val txAborted: AtomicReference[Option[String]] = new AtomicReference(None)

  /** The node that served this session's last catalog read (a statement calling a `duckdb_*()`
    * catalog function, see [[QuackFrontDoor.readsCatalog]]). The client builds its view of the
    * attached catalog from two separate statements, a schema listing and a table listing, and joins
    * them on `oid` / `schema_oid`. Those ids are allocated per DuckDB process, so the two listings
    * are only coherent when they come from the same node; the next catalog read is soft-pinned here
    * for that reason.
    */
  val catalogNode: AtomicReference[Option[String]] = new AtomicReference(None)

  @volatile private var leaseDeadline: Option[Instant] =
    if heartbeatSec > 0 then Some(Instant.now().plusSeconds(heartbeatSec)) else None

  def renewLease(now: Instant): Unit =
    if heartbeatSec > 0 then leaseDeadline = Some(now.plusSeconds(heartbeatSec))

  def leaseExpired(now: Instant): Boolean = leaseDeadline.exists(d => !now.isBefore(d))
  def ttlExpired(now: Instant): Boolean   = !now.isBefore(expiresAt)
  def expired(now: Instant): Boolean      = ttlExpired(now) || leaseExpired(now)

/** Per-replica, in-memory session table, like the Flight edge's ConnectionContext. Connection ids
  * are 32 uppercase hex characters from a SecureRandom, the shape a node hands out.
  */
final class QuackSessionRegistry(sessionTtlSec: Long, maxHeartbeatSec: Long):

  private val byId   = TrieMap.empty[String, QuackSession]
  private val random = new SecureRandom()

  private def newId(): String =
    val b = new Array[Byte](16)
    random.nextBytes(b)
    b.map(x => f"${x & 0xff}%02X").mkString

  def bind(bound: HandshakeBound, hello: QuackWire.ConnectionRequest): IO[QuackSession] =
    (Mutex[IO], IO.deferred[String]).mapN { (m, left) =>
      val heartbeat =
        if hello.heartbeatTimeoutSec <= 0 then 0L
        else math.min(hello.heartbeatTimeoutSec, math.max(1L, maxHeartbeatSec))
      val s = new QuackSession(
        newId(),
        bound,
        hello,
        heartbeat,
        Instant.now().plusSeconds(sessionTtlSec),
        m,
        left
      )
      byId.put(s.connectionId, s)
      s
    }

  def get(id: String): Option[QuackSession]    = byId.get(id)
  def unbind(id: String): Option[QuackSession] = byId.remove(id)
  def all: List[QuackSession]                  = byId.values.toList
  def size: Int                                = byId.size
