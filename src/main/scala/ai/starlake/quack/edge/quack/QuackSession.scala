package ai.starlake.quack.edge.quack

import ai.starlake.quack.edge.{CallerStop, HandshakeBound, RouterFailure}
import ai.starlake.quack.edge.adapter.{NodeInterrupt, QuackError}
import ai.starlake.quack.model.StatementKind
import cats.effect.IO
import cats.effect.std.Mutex
import cats.effect.unsafe.implicits.global

import java.security.SecureRandom
import java.time.Instant
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import scala.collection.concurrent.TrieMap

/** The client's current statement: the node connection it runs on and how to finish it. A Quack
  * connection has at most one live statement (a new PREPARE supersedes the previous one, as on a
  * node). `pendingCommit` is set while an author-stamping bracket waits for the client to drain the
  * result; `drainedAt` is stamped by the terminal FETCH, after which the link stays open for a
  * grace period (the client fetches ahead from several threads and late fetches must still reach
  * the node) until the sweeper, the next statement or the disconnect finishes it. `close` is the
  * router's close-and-deregister handle. `excerptWithheld`: the statement runs for a principal with
  * column or row policies, so an ERROR_RESPONSE the node answers a later FETCH or SEND_DATA with
  * reaches the client without DuckDB's excerpt of the statement
  * ([[ai.starlake.quack.edge.policy.StatementExcerpt]]). `retire` ends the router's registration of
  * a statement served in full (its kill handle and its deadline) and leaves the link open for the
  * drain grace: a kill or a time limit then has nothing to stop, and must not end a client
  * transaction the statement no longer runs in (GHSA-5px6-7m8w-p99q). `failed` tells the router of
  * the error that ended the answer ([[ai.starlake.quack.edge.Routed]]).
  */
final case class QuackStatement(
    link: QuackNodeLink,
    nodeId: String,
    kind: StatementKind,
    clientQueryId: Long,
    close: () => Unit,
    excerptWithheld: Boolean,
    retire: () => Unit = () => (),
    failed: QuackError => Option[RouterFailure] = _ => None,
    stop: Option[QuackStop] = None
):
  val finished: AtomicBoolean                     = new AtomicBoolean(false)
  val pendingCommit: AtomicBoolean                = new AtomicBoolean(false)
  val drainedAt: AtomicReference[Option[Instant]] = new AtomicReference(None)

  /** The error the client read when it ended this statement's answer: the first one, as what the
    * node says after it is about a connection already closed.
    */
  val failure: AtomicReference[Option[Array[Byte]]] = new AtomicReference(None)

  /** What the client is answered once a kill or a time limit stopped the statement. */
  def stopped: Option[String] = stop.flatMap(_.answer)

/** A kill or a time limit of one relayed statement. [[fence]] runs inside the registry and never
  * blocks: it takes a stamped write's COMMIT away and ends the client transaction in the session.
  * [[release]] then talks to the node, on its own reference to the link, so it does not matter that
  * the statement was finished meanwhile.
  *
  * Make it before reading the session's `txAborted`: a fence raises that before it clears `txLink`.
  */
final class QuackStop(session: QuackSession, opensTx: Boolean, unpin: () => Unit)
    extends CallerStop:

  private enum State:
    case Armed, Taken
    case Stopped(failure: RouterFailure)

  /** One of a COMMIT and a stop wins. */
  private val state = new AtomicReference[State](State.Armed)

  /** The link of the client transaction the statement is part of. */
  private val joined: Option[QuackNodeLink] = session.txLink.get().map(_._2)

  @volatile private var opened: Option[QuackNodeLink] = None

  /** The link and whether it was released, so releasing one attempt's leaves the next one's. */
  @volatile private var link: Option[(QuackNodeLink, AtomicBoolean)] =
    joined.map(_ -> new AtomicBoolean(false))

  /** The link the statement runs on. */
  def runsOn(l: QuackNodeLink): Unit =
    if !link.exists(_._1 eq l) then link = Some(l -> new AtomicBoolean(false))
    if opensTx then opened = Some(l)

  /** True when the statement is part of a client transaction that `current` no longer holds. */
  def lostTx(current: Option[QuackNodeLink]): Boolean =
    joined.exists(l => !current.exists(_ eq l))

  /** Claims the statement's effect, a COMMIT about to be sent: false once it was stopped. A claimed
    * statement can no longer be stopped.
    */
  def take(): Boolean = state.compareAndSet(State.Armed, State.Taken) || state.get() == State.Taken

  def failure: Option[RouterFailure] = state.get() match
    case State.Stopped(f) => Some(f)
    case _                => None

  def answer: Option[String] =
    failure.map(f => if joined.isDefined then QuackFrontDoor.TxKilledMessage else f.reason)

  def fence(failure: RouterFailure): Boolean = synchronized {
    state.compareAndSet(State.Armed, State.Stopped(failure))
    val stopped = state.get() != State.Taken
    if stopped then
      joined.orElse(opened).foreach { l =>
        if session.txLink.get().exists(_._2 eq l) then
          session.txAborted.set(Some(QuackFrontDoor.TxKilledMessage))
          session.txLink.updateAndGet(cur => if cur.exists(_._2 eq l) then None else cur)
          unpin()
      }
    stopped
  }

  /** Leaves no transaction and no fence behind a stopped BEGIN, once a running [[fence]] is over.
    */
  def dropBegin(l: QuackNodeLink): Unit = synchronized {
    session.txLink.updateAndGet(cur => if cur.exists(_._2 eq l) then None else cur)
    session.txAborted.set(None)
  }

  def isReleased: Boolean = link.exists(_._2.get())

  /** Interrupts the statement if asked, then DISCONNECTs its link. Once per link. */
  def release(interrupt: Boolean): IO[Unit] = IO.defer {
    link match
      case Some((l, released)) if released.compareAndSet(false, true) =>
        IO.whenA(interrupt)(l.interrupt(NodeInterrupt.Within)) *> l.close()
      case _ => IO.unit
  }

  def cancel(): Unit = release(interrupt = true).unsafeRunSync()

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
    val mutex: Mutex[IO]
):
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
    Mutex[IO].map { m =>
      val heartbeat =
        if hello.heartbeatTimeoutSec <= 0 then 0L
        else math.min(hello.heartbeatTimeoutSec, math.max(1L, maxHeartbeatSec))
      val s = new QuackSession(
        newId(),
        bound,
        hello,
        heartbeat,
        Instant.now().plusSeconds(sessionTtlSec),
        m
      )
      byId.put(s.connectionId, s)
      s
    }

  def get(id: String): Option[QuackSession]     = byId.get(id)
  def unbind(id: String): Option[QuackSession]  = byId.remove(id)
  def all: List[QuackSession]                   = byId.values.toList
  def expired(now: Instant): List[QuackSession] = all.filter(_.expired(now))
  def size: Int                                 = byId.size
