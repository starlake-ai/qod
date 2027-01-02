package ai.starlake.quack.edge.quack

import java.util.Locale
import ai.starlake.quack.edge.{
  EdgeHandshake,
  FlightSqlRouter,
  HandshakeFailure,
  NodeRows,
  Routed,
  RouterFailure
}
import ai.starlake.quack.edge.adapter.{
  NestedTypes,
  NodeHold,
  NodeOutcome,
  QuackError,
  QuackHttpAdapter,
  QuackNativeBridge,
  QuackTransport
}
import ai.starlake.quack.edge.admin.AdminSqlParser
import ai.starlake.quack.model.{PoolKey, RunningNode, SqlLiterals, StatementKind}
import ai.starlake.quack.route.{Router, RoutingDecision}
import ai.starlake.quack.spi.{ManagerEvent, ManagerEventSink}
import cats.effect.{IO, Outcome, SyncIO}
import cats.effect.std.Semaphore
import cats.effect.unsafe.implicits.global
import cats.syntax.all.*
import com.typesafe.scalalogging.LazyLogging

import java.time.Instant
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}

/** The native Quack protocol front door: one `handle(bytes)` per HTTP POST.
  *
  * Identity comes from the token string ([[QuackCredentials]]) through the same handshake as the
  * FlightSQL edge; every statement runs through `FlightSqlRouter.executeWith`, so the ACL, column
  * and row policies, metadata filter, routing, stamping, history, audit and kill apply unchanged.
  * The node call is a per-statement [[QuackNodeLink]] and the node's response bytes go back to the
  * client verbatim. See the design note for the message table (section 4.6).
  */
final class QuackFrontDoor(
    router: FlightSqlRouter,
    handshake: EdgeHandshake,
    sessions: QuackSessionRegistry,
    transport: QuackTransport,
    events: ManagerEventSink,
    version: String
) extends LazyLogging:

  import QuackWire.*

  /** Author stamping on this path relies on reading `needs_more_fetch` off the node's response. If
    * that inspection ever fails (pin drift), stamping is switched off for the rest of the process
    * rather than risking a COMMIT that races the client's fetch loop.
    */
  private val stampOnQuack = new AtomicBoolean(true)

  private final case class PrepareOutcome(
      link: QuackNodeLink,
      response: Array[Byte],
      stamped: Boolean,
      txReused: Boolean,
      // The statement of the system principal (an admin result, whose text is the manager's) or
      // of a stage task (an engine run's final stage, whose text is the writer's): its errors
      // reach every caller without DuckDB's excerpt (decision 29).
      systemAnswered: Boolean
  ) extends ai.starlake.quack.edge.adapter.CommitOnClose:
    /** The COMMIT `stamped` asks for, which the router calls off when it stops the statement. */
    val commit: OwedCommit               = new OwedCommit(stamped)
    def disarm(): Unit                   = commit.disarm()
    override def tryDisarm(): Boolean    = commit.tryDisarm()
    override def committedAtEnd: Boolean = commit.committedAtEnd

  private val Supported = Set(
    Type.PrepareRequest,
    Type.FetchRequest,
    Type.DataRequest,
    Type.Disconnect,
    Type.CancelRequest,
    Type.Acknowledgement,
    Type.HeartbeatRequest
  )

  // -------------------------------------------------------------------------------------------
  // Entry point
  // -------------------------------------------------------------------------------------------

  /** `client` is the address the request came from (its host), recorded on a refused handshake's
    * audit row; None when the listener cannot tell.
    */
  def handle(bytes: Array[Byte], client: Option[String] = None): IO[Array[Byte]] =
    frame(bytes) match
      case Left(e) => IO.pure(encodeError(s"malformed message: ${e.message}"))
      case Right(f) if f.header.msgType == Type.ConnectionRequest => connect(f, client)
      case Right(f) if !Supported.contains(f.header.msgType)      =>
        IO.pure(encodeError("Unsupported message type for server"))
      case Right(f) =>
        sessions.get(f.header.connectionId) match
          case None    => IO.pure(encodeError("Invalid connection id"))
          case Some(s) =>
            val now = Instant.now()
            if s.ttlExpired(now) then expire(s, now).as(encodeError("session expired; reconnect"))
            else if s.leaseExpired(now) then
              expire(s, now).as(encodeError(QuackFrontDoor.LeaseExpired))
            else
              s.renewLease(now)
              dispatch(s, f).map(shownToSession(s, _))

  /** Whether `connectionId` names a session here: how much of a message's body the listener reads.
    */
  def isLive(connectionId: String): Boolean = sessions.get(connectionId).isDefined

  private def dispatch(s: QuackSession, f: Frame): IO[Array[Byte]] =
    f.header.msgType match
      case Type.PrepareRequest => s.mutex.lock.surround(prepare(s, f))
      case Type.DataRequest    => forwardToCurrent(s, f, failedOr(s, "No active data stream"))
      case Type.FetchRequest   => forwardToCurrent(s, f, failedOr(s, "Result has been closed"))
      case Type.CancelRequest | Type.Acknowledgement =>
        forwardToCurrent(s, f, encodeSuccess())
      case Type.HeartbeatRequest =>
        // Keep the node's own lease fresh while the client pauses, on every node connection the
        // session holds: the running statement's and an open transaction's (once a statement in
        // the transaction drains, only `txLink` holds the node connection, and the node checks its
        // lease when the next statement arrives). Each link once, by identity. Failures do not
        // matter here.
        val running = s.current.get().filter(_.stopped.isEmpty).map(_.link)
        val links   = (running.toList ++ s.txLink.get().map(_._2).toList)
          .foldLeft(List.empty[QuackNodeLink])((acc, l) =>
            if acc.exists(_ eq l) then acc else acc :+ l
          )
        links.traverse_(_.forward(f).attempt.void).as(encodeSuccess())
      case Type.Disconnect =>
        // A statement still producing is interrupted on its node before its link goes: a
        // DISCONNECT alone does not stop it (GHSA-5px6-7m8w-p99q).
        s.mutex.lock.surround(
          finishCurrent(s, commit = false, stop = true) *> releaseTx(s)
        ) *>
          IO(unbind(s)).as(encodeSuccess())
      case _ => IO.pure(encodeError("Unsupported message type for server"))

  // -------------------------------------------------------------------------------------------
  // CONNECTION_REQUEST
  // -------------------------------------------------------------------------------------------

  private def connect(f: Frame, client: Option[String]): IO[Array[Byte]] =
    decodeConnectionRequest(f) match
      case Left(e) => IO.pure(encodeError(s"malformed CONNECTION_REQUEST: ${e.message}"))
      case Right(hello)
          if hello.minVersion > QuackFrontDoor.ProtocolVersion ||
            hello.maxVersion < QuackFrontDoor.ProtocolVersion =>
        IO.pure(encodeError(QuackFrontDoor.clientVersionMessage(hello)))
      case Right(hello) =>
        QuackCredentials.parse(hello.authString) match
          case Left(reason) => IO.pure(encodeError(s"Authentication failed: $reason"))
          case Right(c)     =>
            def attempt() =
              handshake.authenticate(c.bearer, c.basic, c.pool, c.tenant, c.superuser, client)
            IO.blocking(attempt())
              .flatMap {
                case Left(HandshakeFailure.Unauthenticated(m)) =>
                  // The auth chain's own messages already start with the marker.
                  val msg =
                    if m.startsWith("Authentication failed") then m
                    else s"Authentication failed: $m"
                  IO.pure(encodeError(msg))
                case Left(HandshakeFailure.Unauthorized(m)) => IO.pure(encodeError(m))
                case Left(HandshakeFailure.Unavailable(m))  => IO.pure(encodeError(m))
                case Right(bound)                           =>
                  versionProbe(bound.poolKey, hello).flatMap {
                    case Left(m)              => IO.pure(encodeError(m))
                    case Right(serverVersion) =>
                      sessions.bind(bound, hello).map { s =>
                        events.emit(
                          ManagerEvent.SessionOpened(bound.poolKey.tenant, bound.user, "quack")
                        )
                        logger.info(
                          s"quack session ${s.connectionId.take(8)} bound: user=${bound.user} pool=${bound.poolKey} " +
                            s"client=${hello.clientDuckdbVersion}/${hello.clientPlatform} v${hello.maxVersion}"
                        )
                        encodeConnectionResponse(
                          s.connectionId,
                          ConnectionResponse(
                            serverVersion.getOrElse(s"quack-on-demand $version"),
                            "quack-on-demand",
                            QuackFrontDoor.ProtocolVersion,
                            s.heartbeatSec
                          )
                        )
                      }
                  }
              }

  /** Best-effort handshake-time check that the pool's nodes speak the client's protocol generation:
    * one open/close against a routable node with the client's own hello. A version rejection is
    * reported now, in one sentence; anything else (no routable node, suspended pool, transport
    * trouble) is left to the first statement. Never wakes a suspended pool.
    */
  private def versionProbe(
      poolKey: PoolKey,
      hello: ConnectionRequest
  ): IO[Either[String, Option[String]]] =
    val node = router.supervisor
      .snapshot(poolKey)
      .flatMap(snap => snap.nodes.find(n => snap.loadOf(n.nodeId).routable))
    node match
      case None    => IO.pure(Right(None))
      case Some(n) =>
        QuackNodeLink
          .open(
            transport,
            n,
            hello,
            InvalidIndex,
            QuackNodeLink.NoStatements,
            NodeHold.none,
            QuackNodeLink.AlwaysServes
          )
          .flatMap {
            case Right((link, r)) =>
              link.close().as(Right(Some(r.serverDuckdbVersion).filter(_.nonEmpty)))
            case Left(LinkFailure.Permanent(m))
                if m.toLowerCase(Locale.ROOT).contains("unsupported quack version") =>
              IO.pure(Left(m))
            case Left(_) => IO.pure(Right(None))
          }

  // -------------------------------------------------------------------------------------------
  // PREPARE_REQUEST
  // -------------------------------------------------------------------------------------------

  private def prepare(s: QuackSession, f: Frame): IO[Array[Byte]] =
    decodePrepareRequest(f) match
      case Left(e)     => IO.pure(encodeError(s"malformed PREPARE_REQUEST: ${e.message}"))
      case Right(prep) =>
        s.statementText.set(prep.sql)
        // A new statement supersedes the previous one; an abandoned result is never committed,
        // and one still producing is stopped on its node first, in a client transaction too: the
        // new statement may never get there, refused before it is sent. If it still ran, that
        // aborts the transaction, as the node does when a statement replaces one that still runs.
        finishCurrent(s, commit = false, stop = true) *>
          IO.defer {
            // Before `txAborted` is read (QuackStop).
            val stop = stopOf(s, prep.sql)
            s.txAborted.get() match
              case Some(answer) => fenced(s, f, prep, answer)
              case None         =>
                if AdminSqlParser.claims(prep.sql) then admin(s, f, prep)
                else whileClientStays(s, prep.sql)(relayPrepare(s, f, prep, stop))
          }

  private def stopOf(s: QuackSession, sql: String): QuackStop =
    new QuackStop(
      s,
      opensTx = FlightSqlRouter.transactionControl(sql, router.classifier.classify).holdsBegin,
      unpin = () => router.sessions.invalidatePin(s.connectionId)
    )

  /** `run`, which answers `sql`, cancelled once the client is gone or the manager stops
    * ([[QuackSession.left]]). A lone read only, as on the FlightSQL edge
    * ([[FlightSqlRouter.isLoneRead]]): anything else may commit, and runs to its end. The cancel
    * reaches whatever the router does with the read: a pool's wake, a distributed run, or the node
    * call, which it has the node interrupt.
    */
  private def whileClientStays(s: QuackSession, sql: String)(
      run: IO[Array[Byte]]
  ): IO[Array[Byte]] =
    if !router.isLoneRead(sql) then run
    else IO.race(s.left.get, run).map(_.fold(encodeError, identity))

  /** A statement of a fenced session (`txAborted`), whose client transaction the node no longer
    * holds: a ROLLBACK is served on a fresh link, anything else gets the fence's `answer`.
    */
  private def fenced(
      s: QuackSession,
      f: Frame,
      prep: PrepareRequest,
      answer: String
  ): IO[Array[Byte]] =
    router.classifier.classify(prep.sql) match
      case StatementKind.Rollback =>
        // The fence lifts only once the relayed ROLLBACK succeeded (`relayPrepare`).
        relayPrepare(s, f, prep, stopOf(s, prep.sql), reopenTx = true)
      case StatementKind.Commit =>
        // DuckDB ends a transaction whose COMMIT fails; so does the client, so the fence lifts
        // here too. What `answer` says of the outcome rests on how the fence came about. A COMMIT
        // that finds it up, or whose own session handle failed, was never sent, and the node rolled
        // the transaction back with its connection: nothing was committed. A COMMIT that itself
        // failed on the link was sent and may have run before its answer was lost, so `linkFailed`
        // made `answer` say the outcome is unknown.
        s.txAborted.set(None)
        // No ROLLBACK advice once the COMMIT lifted the fence: nothing would be left to roll back.
        val reply =
          if answer == FlightSqlRouter.PinLostAnswer then FlightSqlRouter.PinLostCommitAnswer
          else answer
        IO.pure(encodeError(reply))
      case _ => IO.pure(encodeError(answer))

  /** `reopenTx`: the client's ROLLBACK in a fenced session. Its transaction connection is gone, and
    * DuckDB refuses a ROLLBACK outside a transaction, so the fresh link is put into one first and
    * the client gets a genuine ROLLBACK response.
    */
  private def relayPrepare(
      s: QuackSession,
      f: Frame,
      prep: PrepareRequest,
      stop: QuackStop,
      reopenTx: Boolean = false
  ): IO[Array[Byte]] =
    val cq = f.header.clientQueryId
    // Catalog reads stay on one node per session: the client joins its schema and table listings
    // on node-local oids (see QuackSession.catalogNode). The pin holds over the node's
    // maxConcurrent cap, and a transient retry onto another node re-pins the session there (the
    // node recorded below is the one that actually served), so a retried first listing still
    // pairs. Residual: when the pinned node turns unroutable, or fails transiently on the SECOND
    // listing, between the two listings, that listing runs elsewhere and the client's catalog
    // comes up without tables until its next refresh (a new ATTACH, or the refresh after a DDL).
    val catalogRead = QuackFrontDoor.readsCatalog(prep.sql)
    // The session's grants as of now: resolved again first when its tenant's policy version moved
    // (SessionGrants), so a revoke reaches this open session on this statement.
    s.bound.grants.currentIO.flatMap {
      case Right(eff) => relayGranted(s, f, prep, stop, reopenTx, cq, catalogRead, eff)
      case Left(fail) =>
        // A ROLLBACK reads and writes no data: a session the grants now refuse can always end the
        // transaction it holds (open, or fenced: the reopened ROLLBACK of `fenced` comes here).
        // Only a lone one: the classifier reads the first statement, so `ROLLBACK; DELETE ...`
        // classifies as a ROLLBACK and would carry the DELETE. And it runs under no grants at all
        // (`rollbackOnly`), never the set of before, so nothing past this check reaches a table.
        val endsTx = !FlightSqlRouter.isMultiStatement(prep.sql) &&
          router.classifier.classify(prep.sql) == StatementKind.Rollback &&
          (s.txLink.get().isDefined || s.txAborted.get().isDefined)
        if endsTx then
          relayGranted(
            s,
            f,
            prep,
            stop,
            reopenTx,
            cq,
            catalogRead,
            s.bound.grants.rollbackOnly
          )
        else grantsRefused(s, prep.sql, fail)
    }

  /** The answer to a statement the session's grants now refuse ([[SessionGrants]]). Inside a client
    * transaction the node transaction is ended first ([[abortTx]]: the node rolls it back), so no
    * later statement, re-granted or not, runs on it or commits it. A refused COMMIT ends the
    * client's transaction too (DuckDB ends a transaction whose COMMIT fails), so it leaves no
    * fence; any other statement, a batch led by a ROLLBACK included, fences the session until its
    * lone ROLLBACK, which the grants never refuse (`relayPrepare`).
    */
  private def grantsRefused(s: QuackSession, sql: String, fail: RouterFailure): IO[Array[Byte]] =
    s.txLink.get() match
      case None =>
        IO.pure(encodeError(fail.reason))
      case Some((_, link)) if router.classifier.classify(sql) == StatementKind.Commit =>
        val answer = QuackFrontDoor.grantsRefusedCommitMessage(fail.reason)
        (abortTx(s, link, answer) *> IO(s.txAborted.set(None))).as(encodeError(answer))
      case Some((_, link)) =>
        val answer = QuackFrontDoor.grantsRefusedTxMessage(fail.reason)
        abortTx(s, link, answer).as(encodeError(answer))

  private def relayGranted(
      s: QuackSession,
      f: Frame,
      prep: PrepareRequest,
      stop: QuackStop,
      reopenTx: Boolean,
      cq: Long,
      catalogRead: Boolean,
      eff: ai.starlake.quack.ondemand.rbac.EffectiveSet
  ): IO[Array[Byte]] =
    val tx     = FlightSqlRouter.transactionControl(prep.sql, router.classifier.classify)
    val failed = new AtomicReference(Option.empty[QuackFrontDoor.BatchFailed])
    // The router's answer is taken over under a mask (`afterPrepare` stores its statement first),
    // with one point left where a cancel may land before then: there the answer itself is closed
    // (its registry entry, its link, and a split run's caller and partials: plan E), not only the
    // link. Once stored, the statement owns that close. `afterPrepare`, and the `finishStatement`
    // it runs for a statement served in full (its deferred COMMIT included), run masked: a cancel
    // then waits for them. The router's call and the answer to a failure stay cancelable.
    IO.uncancelable { poll =>
      poll(
        router.executeWith[PrepareOutcome](
          s.connectionId,
          s.bound.user,
          s.bound.poolKey,
          prep.sql,
          Some(eff),
          relaySend(s, cq, prep, tx, stop, failed, reopenTx),
          source = "quack",
          preferredNode = if catalogRead then s.catalogNode.get() else None,
          softPinOverCapacity = catalogRead,
          // The one edge that relays SEND_DATA on the statement's own node connection, so the
          // one edge where a 2.0 client's scan_data_from_quack_client can ever be fed.
          clientDataScans = true,
          evaluate = Some(evaluateSend(s, cq)),
          // A computed file location inside a client transaction is computed on the
          // transaction's link and fails hard (CONTRACT Addendum 4 items 25-25b).
          failInTransaction = Some(answer => fenceTx(s, answer)),
          purpose = ai.starlake.quack.edge.authz.DecidePurpose.Live,
          recordAs = None,
          callerStop = Some(stop)
        )
      ).flatMap {
        case Left(fail) =>
          // A stopped statement's connection goes before the client is answered.
          releaseStopped(stop) *> poll(IO.defer {
            failed.get() match
              // A stopped batch is not sent again. The fence says what is known of it, whatever a
              // lost link put there meanwhile, and stays up for the ROLLBACK.
              case _ if stop.batchAnswer.isDefined =>
                val answer = stop.batchAnswer
                s.txAborted.set(answer)
                IO.pure(encodeError(answer.getOrElse(fail.reason)))
              // Fenced here and not by `linkFailed`: the client reads the node's own error, and
              // nothing is sent again.
              case Some(QuackFrontDoor.BatchFailed.OnNode(txOpen)) =>
                (if txOpen then fenceTx(s, QuackFrontDoor.TxAbortedMessage)
                 else IO.whenA(reopenTx)(IO(s.txAborted.set(None))))
                  .as(encodeError(fail.reason))
              case Some(QuackFrontDoor.BatchFailed.OnLink(answer)) => IO.pure(encodeError(answer))
              case None                                            =>
                s.txAborted.get() match
                  // The statement failed on its transaction's link (its session handle, or the link
                  // itself) and fenced the session (`linkFailed`): the fence was down when the
                  // statement began, and no other statement was live to be killed meanwhile. It is
                  // answered as the fence answers, so a ROLLBACK runs at once on a fresh link.
                  case Some(answer) if !reopenTx => fenced(s, f, prep, answer)
                  case _                         => IO.pure(encodeError(fail.reason))
          })
        case Right(routed) =>
          if catalogRead then s.catalogNode.set(Some(routed.nodeId))
          // A failed recovery keeps the fence: the client is still inside its dead transaction.
          if reopenTx then s.txAborted.set(None)
          poll(IO.unit).onCancel(IO.blocking(routed.close())) *>
            afterPrepare(
              s,
              cq,
              prep,
              tx,
              stop,
              routed,
              ai.starlake.quack.edge.policy.StatementExcerpt.withheldFor(Some(eff)) ||
                routed.value.systemAnswered
            )
      }
    }
      // A link the node answered on but no statement took (a cancel between the router's Ok and
      // `afterPrepare`) is released here, with its hold on the node.
      .guarantee(IO.defer(s.handoff.getAndSet(None).fold(IO.unit)(_.close())))
      .onCancel(releaseStopped(stop))

  private def releaseStopped(stop: QuackStop): IO[Unit] =
    IO.defer(IO.whenA(stop.failure.isDefined)(stop.release(interrupt = false)))

  private def afterPrepare(
      s: QuackSession,
      cq: Long,
      prep: PrepareRequest,
      tx: FlightSqlRouter.TransactionControl,
      stop: QuackStop,
      routed: Routed[PrepareOutcome],
      excerptWithheld: Boolean
  ): IO[Array[Byte]] =
    val po        = routed.value
    val kind      = router.classifier.classify(prep.sql)
    val statement =
      QuackStatement(
        prep.resultUuid,
        po.link,
        routed.nodeId,
        kind,
        cq,
        routed.close,
        excerptWithheld,
        po.commit,
        routed.retire,
        routed.failed,
        tx,
        Some(stop)
      )
    val moreOpt: Option[Boolean] =
      if messageType(po.response) == Type.PrepareResponse then
        QuackNodeLink.nativeNeedsMore(po.response)
      else Some(false)
    // One step takes the link over from the hand-off: the session holds the statement (and a
    // BEGIN's link as its transaction's) before anything else can be cancelled. A statement served
    // in full is finished at once below, which retires it again.
    IO {
      s.handoff.set(None)
      if tx.holdsBegin then s.txLink.set(Some((routed.nodeId, po.link)))
      // The router read the send's first word alone: it holds a transaction when this session does.
      if tx.present then
        s.txLink.get() match
          case Some((nodeId, _)) =>
            router.sessions.onStatement(s.connectionId, StatementKind.Begin, nodeId)
          case None => router.sessions.invalidatePin(s.connectionId)
      s.current.set(Some(statement))
    } *> IO.defer(statement.stopped match
      // Stopped since the router answered. A write not committed yet, or anything of a
      // transaction, is answered as stopped.
      case Some(answer)
          if po.stamped || tx.holdsBegin || po.txReused ||
            stop.outcomeUnknown.isDefined =>
        // The fence may have run before the BEGIN's link was stored, or before a ROLLBACK's answer
        // lifted it, and the router noted the statement after it.
        IO {
          if tx.holdsBegin then stop.dropBegin(po.link, tx.batch)
          if stop.outcomeUnknown.isDefined then s.txAborted.set(stop.outcomeUnknown)
          router.sessions.invalidatePin(s.connectionId)
        } *> finishStatement(s, statement, commit = false, stop = true).as(encodeError(answer))
      case _ => afterStored(s, tx, statement, moreOpt, po))

  private def afterStored(
      s: QuackSession,
      tx: FlightSqlRouter.TransactionControl,
      statement: QuackStatement,
      moreOpt: Option[Boolean],
      po: PrepareOutcome
  ): IO[Array[Byte]] =
    moreOpt match
      case Some(true)  => IO.pure(po.response)
      case Some(false) =>
        // Every statement of the send ran: its last transaction statement has decided.
        IO(if tx.closes then statement.drainedAt.set(Some(Instant.now()))) *>
          finishStatement(s, statement, commit = true, stop = false).map(
            _.map(encodeError).getOrElse(po.response)
          )
      case None if po.stamped =>
        if stampOnQuack.compareAndSet(true, false) then
          logger.warn(
            "quack front door: cannot read needs_more_fetch off a node PREPARE_RESPONSE (libquackwire " +
              "pin drift?); committing the stamped write now and disabling author stamping on the " +
              "Quack path for this process"
          )
        finishStatement(s, statement, commit = true, stop = false).map(
          _.map(encodeError).getOrElse(po.response)
        )
      case None => IO.pure(po.response)

  // -------------------------------------------------------------------------------------------
  // Node calls
  // -------------------------------------------------------------------------------------------

  /** `atOpen`: `f` is the failure to open the link, before any statement went out on it, so a
    * Transient one is `notSent` and the router may hand the statement to another node. A transport
    * failure once the link is open may come after the statement ran: it is never `notSent`, and the
    * router sends it again only when it is safe to repeat.
    */
  private def toOutcome[A](f: LinkFailure, ms: Long, atOpen: Boolean): NodeOutcome[A] = f match
    case LinkFailure.Transient(m) => NodeOutcome.Transient(m, ms, notSent = atOpen)
    case LinkFailure.Permanent(m) => NodeOutcome.Permanent(m, ms)
    // The statement was not sent, so another node may take it, as on the Arrow path. Not on a
    // client transaction's link, which `linkFailed` answers first.
    case h: LinkFailure.HandleFailed => NodeOutcome.Transient(h.message, ms, notSent = true)

  private def dropLink(link: QuackNodeLink, reused: Boolean): IO[Unit] =
    if reused then IO.unit else link.close()

  /** The outcome of a node call that failed on `link`, which is released unless a client
    * transaction holds it (`reused`). Any failure on such a link means the transaction cannot go on
    * there: a session handle that failed, whatever the cause (in an aborted transaction DuckDB 2.0
    * refuses every statement but ROLLBACK and COMMIT, the handle's CALL included; a key mismatch;
    * an expiry), and a statement that failed in transport, which may have run before its answer was
    * lost. It is ended ([[abortTx]]) and the statement fails Permanent. Handed to the router as a
    * Transient failure, it would not be retried (the router never retries inside a transaction),
    * but the router would drop its pin and its transaction state while the front door kept the
    * session's `txLink`: the next statement could then be routed to another node and run on a fresh
    * link, outside the client's transaction. Permanent also books nothing against the node's health
    * (a node at fault fails its health probe, which runs on a fresh connection of its own).
    * Anywhere else the failure keeps its class. The node's own answer to a statement (its
    * ERROR_RESPONSE) never comes here: the link is kept and the node's answer to the next handle
    * decides.
    *
    * `clientCommit`: the failed send holds the client's COMMIT, whose answer says what is known of
    * its outcome ([[QuackFrontDoor.txEndedMessage]]). Required, with no default: a caller that left
    * it out would report a COMMIT that may have run as aborted.
    */
  private def linkFailed[A](
      s: QuackSession,
      link: QuackNodeLink,
      reused: Boolean,
      fail: LinkFailure,
      elapsed: () => IO[Long],
      clientCommit: Boolean
  ): IO[NodeOutcome[A]] =
    if reused then
      val answer = QuackFrontDoor.txEndedMessage(fail, clientCommit)
      abortTx(s, link, answer) *> elapsed().map(ms => NodeOutcome.Permanent(answer, ms))
    else dropLink(link, reused) *> elapsed().map(ms => toOutcome[A](fail, ms, atOpen = false))

  /** End the client transaction on `link`: DISCONNECT the link, which takes the transaction with it
    * (the node rolls it back), forget it as the session's `txLink`, drop the router's view of the
    * transaction (open, pinned to this node), and fence the session (`txAborted`) with `answer`, so
    * the client, which still believes it is inside a transaction, cannot run on, and above all
    * cannot have a later statement silently auto-commit, until it rolls back.
    */
  private def abortTx(s: QuackSession, link: QuackNodeLink, answer: String): IO[Unit] =
    IO {
      s.txLink.updateAndGet(cur => if cur.exists(_._2 eq link) then None else cur)
      s.txAborted.set(Some(answer))
      router.sessions.invalidatePin(s.connectionId)
    } *> link.close()

  /** The router's close of a relayed statement. A fresh link is DISCONNECTed. A client
    * transaction's link outlives the statement ([[closeEnded]]) unless a stop ended the
    * transaction. A statement still live (an engine run closing its answer) is interrupted first,
    * as a DISCONNECT alone does not stop it while a FETCH waits (GHSA-5px6-7m8w-p99q).
    */
  private def closer(
      s: QuackSession,
      stop: QuackStop,
      link: QuackNodeLink,
      ownsLink: Boolean
  ): () => Unit =
    () =>
      if ownsLink || stop.failure.isDefined then
        val live = s.current
          .get()
          .exists(st => (st.link eq link) && !st.finished.get() && st.drainedAt.get().isEmpty)
        stop.release(interrupt = live).unsafeRunSync()

  /** Whether `node`'s process still serves its node id in the pool: what every link opened on it
    * checks before it sends anything ([[QuackNodeLink]]). False once a crash respawn, a restart or
    * a resume replaced the process under the same id, or once the node left the pool.
    */
  private def stillServes(node: RunningNode): () => Boolean =
    () => router.supervisor.get(node.poolKey).exists(_.nodes.exists(_.sameProcessAs(node)))

  /** A statement of a client transaction whose link was opened on a process that no longer serves
    * the node id the router pinned (a crash respawn, a restart, a resume): it is not sent on it,
    * since the old connection id belongs to a process that is gone. The transaction ends
    * ([[abortTx]]; the link sends only its best-effort DISCONNECT) and the statement is answered as
    * a pin to a node that left the pool; a COMMIT is told nothing was committed
    * ([[FlightSqlRouter.PinLostCommitAnswer]]).
    */
  private def replacedTx[A](s: QuackSession, link: QuackNodeLink): IO[NodeOutcome[A]] =
    abortTx(s, link, FlightSqlRouter.PinLostAnswer)
      .as(NodeOutcome.Permanent(FlightSqlRouter.PinLostAnswer, 0L))

  /** Admission of a front-door statement to `node` ([[NodeHold]]), taken before anything is sent to
    * it. On a fresh link the statement holds the node until the link closes, and a draining node
    * refuses it: None, answered Transient (nothing sent, so the router tries another node, as for
    * the Arrow transport). On the link of the session's client transaction it is admitted even
    * while the node drains: the transaction holds the node already, and the drain waits for it
    * (`drainTimeout`) rather than strand it mid-way.
    */
  private def admit(node: RunningNode, txLink: Boolean): Option[NodeHold] =
    if txLink then Some(NodeHold.none) else router.tracker.tryHold(node.nodeId)

  /** Run `use` with the statement's admission to `node` ([[admit]]), the in-flight bookkeeping of
    * the adapter around it. The hold goes to the link `use` opens with it, released when the link
    * closes. It is released here too, as a backstop, whenever `use` leaves no statement on the
    * link: any outcome but Ok, a raise, a cancel.
    */
  private def admitted[A](node: RunningNode, recordLoad: Boolean, txLink: Boolean)(
      use: NodeHold => IO[NodeOutcome[A]]
  ): IO[NodeOutcome[A]] =
    IO.defer {
      admit(node, txLink) match
        case None =>
          IO.pure(NodeOutcome.Transient(QuackHttpAdapter.draining(node.nodeId), 0L, notSent = true))
        case Some(hold) =>
          router.adapter
            .tracked(node, recordLoad, admitDraining = true)(use(hold))
            .guaranteeCase {
              case Outcome.Succeeded(fa) =>
                fa.flatMap {
                  case NodeOutcome.Ok(_, _, _) => IO.unit
                  case _                       => IO(hold.release())
                }
              case _ => IO(hold.release())
            }
    }

  /** Open (or reuse, inside a client transaction) a node link, run the stamping prelude, then hand
    * the link to `body`. The rule is the Arrow path's (`QuackHttpClient.queryStamped`): a failure
    * of the stamp SQL itself is fail-open, the write proceeds unstamped on a fresh link; a failed
    * session handle never is, the write is not sent, and the failure is Transient on a fresh link
    * and ends the transaction on a reused one ([[linkFailed]]). A handle that cannot be minted
    * would fail open too, but a front door session always has a principal bound, and the write's
    * own mint would then fail Permanent, so nothing would go out. Load bookkeeping goes through the
    * adapter exactly as for the Arrow transport; admission to the node, and the hold a fresh link
    * keeps on it until it closes, are [[admitted]]'s.
    */
  private def onLink[A](s: QuackSession, cq: Long, stop: QuackStop)(
      body: (QuackNodeLink, Boolean, Boolean, () => IO[Long]) => IO[NodeOutcome[A]]
  ): FlightSqlRouter.NodeSend[A] =
    (node, _, prelude, recordLoad, principal, _) =>
      IO.defer {
        val tx    = s.txLink.get()
        val reuse = tx.filter(_._1 == node.nodeId).map(_._2)
        val stale = reuse.filterNot(_.node.sameProcessAs(node))
        // A transaction a stop ended meanwhile: its statement never goes to a fresh link, where
        // it would commit on its own.
        if stop.lostTx(tx.map(_._2)) then
          val why = s.txAborted.get().getOrElse(QuackFrontDoor.TxKilledMessage)
          IO.pure(NodeOutcome.Permanent(why, 0L))
        else if stale.isDefined then replacedTx[A](s, stale.get)
        else
          admitted(node, recordLoad, txLink = reuse.isDefined) { hold =>
            IO.monotonic.flatMap { t0 =>
              val elapsed: () => IO[Long] = () => IO.monotonic.map(t1 => (t1 - t0).toMillis)
              // A reused transaction link was opened by this same session for an earlier statement,
              // whose grants this one's may no longer be (SessionGrants): it mints for this
              // statement's principal from now on.
              val authorize = router.adapter.authorizer(node, principal)
              val openIO: IO[Either[LinkFailure, (QuackNodeLink, Boolean)]] = reuse match
                case Some(l) => IO { l.mintWith(authorize); Right((l, true)) }
                case None    =>
                  QuackNodeLink
                    .open(transport, node, s.hello, cq, authorize, hold, stillServes(node))
                    .map(_.map { case (l, _) => (l, false) })
              openIO.flatMap {
                case Left(fail) =>
                  elapsed().map(ms => toOutcome[A](fail, ms, atOpen = true))
                case Right((link, reused)) =>
                  val stampedPrelude = prelude.filter(_ => stampOnQuack.get())
                  val preludeIO: IO[Either[LinkFailure, Unit]] = stampedPrelude match
                    case None    => IO.pure(Right(()))
                    case Some(p) => link.runDiscard(p, cq)
                  preludeIO.flatMap {
                    case Right(()) =>
                      // A cancel leaves no statement on the link: it is closed, unless the session
                      // already has it to close (`handoff`).
                      body(link, stampedPrelude.isDefined, reused, elapsed).onCancel(
                        IO.defer(
                          if s.handoff.get().exists(_ eq link) then IO.unit
                          else dropLink(link, reused)
                        )
                      )
                    // A failed handle is never fail-open: the write is not sent, whatever the cause.
                    // The statement behind a stamp is a write, never a COMMIT.
                    case Left(fail: LinkFailure.HandleFailed) =>
                      linkFailed[A](s, link, reused, fail, elapsed, clientCommit = false)
                    case Left(fail) =>
                      // The stamp SQL itself failed: fail open like the Arrow path, the write proceeds
                      // unstamped on a fresh link whose own PREPAREs each follow a handle. (A mint
                      // failure would land here as well, but never for a front door session, whose
                      // principal is always bound; and the write's own mint would fail Permanent.)
                      logger.warn(
                        s"stamping prelude failed on ${node.nodeId}; write proceeds unstamped: ${fail.message}"
                      )
                      // The fresh link is admitted again: dropping the first one released its hold.
                      dropLink(link, reused) *> (router.tracker.tryHold(node.nodeId) match
                        case None =>
                          IO.pure(
                            NodeOutcome
                              .Transient(QuackHttpAdapter.draining(node.nodeId), 0L, notSent = true)
                          )
                        case Some(hold2) =>
                          QuackNodeLink
                            .open(transport, node, s.hello, cq, authorize, hold2, stillServes(node))
                            .flatMap {
                              case Left(fail2) =>
                                elapsed().map(ms => toOutcome[A](fail2, ms, atOpen = true))
                              case Right((l2, _)) =>
                                // A raise or a cancel leaves no statement on the fresh link: close it,
                                // which gives its hold back (the backstop in `admitted` holds the
                                // first link's).
                                body(l2, false, false, elapsed).guaranteeCase {
                                  case Outcome.Succeeded(_) => IO.unit
                                  case _                    => l2.close()
                                }
                            })
                  }
              }
            }
          }
      }

  private def relaySend(
      s: QuackSession,
      cq: Long,
      prep: PrepareRequest,
      tx: FlightSqlRouter.TransactionControl,
      stop: QuackStop,
      failed: AtomicReference[Option[QuackFrontDoor.BatchFailed]],
      reopenTx: Boolean
  ): FlightSqlRouter.NodeSend[PrepareOutcome] =
    // A BEGIN, anywhere in the send, hands its fresh link to the transaction (`afterPrepare` stores
    // it in `txLink`), so the statement's own closer must not disconnect it; `closeEnded` does, on
    // COMMIT / ROLLBACK.
    // A lone COMMIT or ROLLBACK ends the transaction. A batch stays stoppable, as what follows its
    // first statement may run for long.
    val endsTx       = tx.closes && !tx.batch
    val clientCommit = router.classifier.classify(prep.sql) == StatementKind.Commit
    (node, wrappedSql, prelude, recordLoad, principal, interrupt) =>
      onLink[PrepareOutcome](s, cq, stop) { (link, stamped, reused, elapsed) =>
        stop.runsOn(link)
        val reopen: IO[Either[LinkFailure, Unit]] =
          if reopenTx then link.runDiscard("BEGIN", cq) else IO.pure(Right(()))
        reopen.flatMap {
          // The reopened BEGIN of a client's ROLLBACK: no COMMIT is in flight.
          case Left(fail) => linkFailed(s, link, reused, fail, elapsed, clientCommit = false)
          // A COMMIT about to go out can no longer be stopped, and a stopped one does not go.
          case Right(()) if endsTx && clientCommit && !stop.take() =>
            dropLink(link, reused) *> elapsed().map(ms =>
              NodeOutcome.Permanent(QuackFrontDoor.TxKilledMessage, ms)
            )
          case Right(()) =>
            link.prepare(prep.copy(sql = wrappedSql), cq, interrupt).flatMap {
              // A stop has fenced the session already, with its own answer.
              case Left(fail) if reused && tx.batch && stop.failure.isEmpty =>
                batchLost(s, link, tx, fail, failed)
                  .flatMap(answer => elapsed().map(ms => NodeOutcome.Permanent(answer, ms)))
              case Left(fail) =>
                if LinkFailure.unsent(fail) then stop.neverSent()
                linkFailed(s, link, reused, fail, elapsed, clientCommit = tx.mayCommit)
              case Right(resp) =>
                if messageType(resp) == Type.ErrorResponse then
                  val error  = decodeErrorText(resp).getOrElse("node error")
                  val settle =
                    if !reused && tx.batch && (tx.opens || reopenTx) then
                      nodeHadOpened(link, cq).flatMap(open =>
                        IO(failed.set(Some(QuackFrontDoor.BatchFailed.OnNode(open))))
                      )
                    // The client's transaction ended before this send, or within it.
                    else if reused && tx.present && QuackFrontDoor.saysNoTransaction(error) then
                      forgetTx(s, link) *> link.close()
                    else IO.unit
                  settle *> dropLink(link, reused) *>
                    elapsed().map(ms => NodeOutcome.Permanent(error, ms))
                else
                  // A fresh link is the session's to release from here until `afterPrepare`
                  // stores its statement (`QuackSession.handoff`).
                  // An answered ROLLBACK has nothing left to stop.
                  IO {
                    if endsTx then stop.take()
                    if !reused then s.handoff.set(Some(link))
                  } *> elapsed().map(ms =>
                    NodeOutcome.Ok(
                      PrepareOutcome(
                        link,
                        resp,
                        stamped,
                        reused,
                        principal.system || principal.stage.isDefined
                      ),
                      ms,
                      closer(s, stop, link, ownsLink = !reused && !tx.holdsBegin)
                    )
                  )
            }
        }
      }(node, wrappedSql, prelude, recordLoad, principal, interrupt)

  /** A send of several statements failed on the link of the client's transaction, which ends there
    * ([[abortTx]]). Only one whose session handle failed may go again, on a fresh link (`fenced`,
    * when a ROLLBACK leads it): any other may have run, or was killed. When rows of it may be kept
    * the client reads that the outcome is unknown, and goes on where the send was to leave it:
    * outside a transaction, or in one that is lost and needs its ROLLBACK. Answers what the client
    * reads, for the history.
    */
  private def batchLost(
      s: QuackSession,
      link: QuackNodeLink,
      tx: FlightSqlRouter.TransactionControl,
      fail: LinkFailure,
      failed: AtomicReference[Option[QuackFrontDoor.BatchFailed]]
  ): IO[String] =
    val mayBeKept = tx.mayCommit && !LinkFailure.unsent(fail)
    val answer    =
      if mayBeKept then QuackFrontDoor.batchOutcomeUnknown(fail.message, fenced = !tx.closes)
      else QuackFrontDoor.txEndedMessage(fail, commit = false)
    abortTx(s, link, answer) *> IO {
      if mayBeKept then s.txAborted.set(Option.when(!tx.closes)(QuackFrontDoor.TxAbortedMessage))
      fail match
        case LinkFailure.HandleFailed(_, _) => ()
        case _ => failed.set(Some(QuackFrontDoor.BatchFailed.OnLink(answer)))
      answer
    }

  /** Whether the send that just failed on `link` left a transaction open there, asked with a
    * ROLLBACK. Only DuckDB's own "no transaction is active" says that it did not.
    */
  private def nodeHadOpened(link: QuackNodeLink, cq: Long): IO[Boolean] =
    link
      .runDiscard("ROLLBACK", cq)
      .map(_.fold(f => !f.message.contains(QuackFrontDoor.NoTransaction), _ => true))

  /** A FETCH of `st` was answered with an error, and its send was to leave a transaction open: the
    * node is asked whether it did, the session follows, and `st` is finished with its link. Under
    * the session's lock, so no statement of the client goes out on the link meanwhile; one that
    * already replaced `st` runs in a transaction this FETCH says nothing of.
    */
  private def settleFailedOpen(s: QuackSession, st: QuackStatement): IO[Unit] =
    val settle = IO.defer {
      // A stop has ended the transaction already, with its own answer.
      if st.stopped.isDefined then IO.unit
      else
        nodeHadOpened(st.link, st.clientQueryId).flatMap {
          case true  => abortTx(s, st.link, QuackFrontDoor.TxAbortedMessage)
          case false => forgetTx(s, st.link) *> st.link.close()
        }
    }
    IO.defer(IO.unlessA(st.finished.get()) {
      s.mutex.lock.surround(
        IO.defer(
          // No stop of its own: the ROLLBACK above goes out on the statement's connection, where
          // a node takes out a statement that still runs before it runs another.
          IO.unlessA(st.finished.get())(
            settle *> finishStatement(s, st, commit = false, stop = false).void
          )
        )
      )
    })

  /** What the client reads when a FETCH of `st` is lost: that the outcome is unknown while rows of
    * a send of several statements may be kept, and that it must send a ROLLBACK first when the
    * session is fenced; else what failed, as for a send that another statement replaced.
    */
  private def lostFetch(s: QuackSession, st: QuackStatement, fail: LinkFailure): String =
    if st.tx.batch && st.tx.mayCommit && (st.stopped.isDefined || !st.finished.get()) then
      QuackFrontDoor.batchOutcomeUnknown(fail.message, fenced = s.txAborted.get().nonEmpty)
    else fail.message

  /** A FETCH of `st` was lost on the link of the client's transaction, and rows of its send may be
    * kept: nothing tells how far the node went. The transaction ends with its link and the client
    * goes on where the send was to leave it, as when its PREPARE is lost ([[batchLost]]). Under the
    * session's lock, and only while `st` is live, as in [[settleFailedOpen]]: a stop has ended the
    * transaction already, and a send that was replaced says nothing of the one that goes on.
    */
  private def loseBatch(s: QuackSession, st: QuackStatement, fail: LinkFailure): IO[Array[Byte]] =
    def unlessLive(end: IO[Array[Byte]]): IO[Array[Byte]] = IO.defer {
      if st.stopped.isDefined then IO.pure(encodeError(st.stopped.getOrElse(fail.message)))
      else if st.finished.get() then IO.pure(st.failure.get().getOrElse(encodeError(fail.message)))
      else end
    }
    unlessLive(s.mutex.lock.surround(unlessLive(IO.defer {
      s.txAborted.set(Option.when(!st.tx.closes)(QuackFrontDoor.TxAbortedMessage))
      val why    = lostFetch(s, st, fail)
      val answer = answerFailed(st, QuackError.Permanent(why), encodeError(why))
      (finishStatement(s, st, commit = false, stop = true) *>
        closeEnded(s, st)).as(answer)
    })))

  /** The client holds no transaction on `link` any more: the session and the router forget it.
    * Whether the session held one there.
    */
  private def forgetTx(s: QuackSession, link: QuackNodeLink): IO[Boolean] = IO {
    val held = s.txLink
      .getAndUpdate(cur => if cur.exists(_._2 eq link) then None else cur)
      .exists(_._2 eq link)
    if held then router.sessions.invalidatePin(s.connectionId)
    held
  }

  /** The router's [[FlightSqlRouter.NodeSend]] that reads a small result back for the manager
    * ([[NodeRows]]): a SUMMARIZE's columns, a computed file location's value. Inside a client
    * transaction it runs on the transaction's link, and is refused when the router routed it to
    * another node (it is never computed outside the transaction); else on a fresh link released at
    * once. Failures on the link are handled as [[relaySend]]'s are. The node's chunks are decoded
    * by the native bridge, as on the Arrow path, never encoded.
    */
  private[quack] def evaluateSend(s: QuackSession, cq: Long): FlightSqlRouter.NodeSend[NodeRows] =
    (node, wrappedSql, _, recordLoad, principal, interrupt) =>
      IO.defer {
        val tx    = s.txLink.get()
        val stale = tx.collect {
          case (id, l) if id == node.nodeId && !l.node.sameProcessAs(node) => l
        }
        if stale.isDefined then replacedTx[NodeRows](s, stale.get)
        else
          admitted(node, recordLoad, txLink = tx.exists(_._1 == node.nodeId)) { hold =>
            IO.monotonic.flatMap { t0 =>
              val elapsed: () => IO[Long] = () => IO.monotonic.map(t1 => (t1 - t0).toMillis)
              val authorize               = router.adapter.authorizer(node, principal)
              val openIO: IO[Either[LinkFailure, (QuackNodeLink, Boolean)]] =
                tx match
                  case Some((id, l)) if id == node.nodeId =>
                    IO { l.mintWith(authorize); Right((l, true)) }
                  case Some((id, _)) =>
                    IO.pure(
                      Left(
                        LinkFailure.Permanent(
                          s"the client transaction's node connection is on $id, not ${node.nodeId}: " +
                            "a statement of the transaction is never computed outside it"
                        )
                      )
                    )
                  case None =>
                    QuackNodeLink
                      .open(transport, node, s.hello, cq, authorize, hold, stillServes(node))
                      .map(_.map { case (l, _) => (l, false) })
              openIO.flatMap {
                case Left(fail) =>
                  elapsed().map(ms => toOutcome[NodeRows](fail, ms, atOpen = true))
                case Right((link, reused)) =>
                  // A kill or a time limit has the node interrupt it (GHSA-5px6-7m8w-p99q). On a
                  // client transaction's link that aborts the transaction on the node, so it is
                  // ended here too, as a killed statement of it is: unless the interrupt came
                  // before anything was sent, which leaves the transaction as it was.
                  def stoppedOnTx(r: Either[LinkFailure, ?]): IO[Unit] =
                    interrupt.fold(IO.unit)(i =>
                      i.tryGet.flatMap { fired =>
                        val unsent = r match
                          case Left(LinkFailure.Transient(m)) =>
                            m == ai.starlake.quack.edge.adapter.NodeInterrupt.Unsent
                          case _ => false
                        IO.whenA(reused && fired.isDefined && !unsent)(
                          abortTx(s, link, QuackFrontDoor.TxKilledMessage)
                        )
                      }
                    )
                  val rows = link
                    .collect(wrappedSql, cq, interrupt = interrupt)
                    .onCancel(dropLink(link, reused))
                  rows.flatTap(stoppedOnTx).flatMap {
                    case Left(fail) =>
                      linkFailed[NodeRows](s, link, reused, fail, elapsed, clientCommit = false)
                    case Right(Left(nodeError)) =>
                      dropLink(link, reused) *> elapsed()
                        .map(ms => NodeOutcome.Permanent(nodeError, ms))
                    case Right(Right(messages)) =>
                      dropLink(link, reused) *> IO.blocking(decoded(messages)).flatMap { rows =>
                        elapsed().map { ms =>
                          rows.fold(
                            why => NodeOutcome.Permanent(why, ms),
                            NodeOutcome.Ok(_, ms, () => ())
                          )
                        }
                      }
                  }
              }
            }
          }
      }

  /** End the client transaction of `s` with `answer` ([[abortTx]]): the router's fence for a
    * computed file location no literal may stand for (CONTRACT Addendum 4 item 25b).
    */
  private def fenceTx(s: QuackSession, answer: String): IO[Unit] =
    s.txLink.get() match
      case Some((_, link)) => abortTx(s, link, answer)
      case None            =>
        IO {
          s.txAborted.set(Some(answer))
          router.sessions.invalidatePin(s.connectionId)
        }

  /** Arrow for the readers of [[decoded]], bounded like what one read keeps
    * ([[QuackNodeLink.MaxCollectBytes]], twice over for the decoded copy), closed with the door.
    */
  private val allocator =
    new org.apache.arrow.memory.RootAllocator(2 * QuackNodeLink.MaxCollectBytes)

  /** The rows of a node's response messages (a PREPARE_RESPONSE, then FETCH_RESPONSEs), through the
    * native bridge.
    */
  private def decoded(messages: List[Array[Byte]]): Either[String, NodeRows] =
    NestedTypes.decoding(messages*) {
      val readers =
        scala.collection.mutable.ListBuffer.empty[org.apache.arrow.vector.ipc.ArrowReader]
      try
        messages.foreach { m =>
          readers += ai.starlake.quack.edge.adapter.QuackArrowImport
            .importStream(allocator, QuackNativeBridge.extractArrowStream(m))
        }
        NodeRows.readAll(readers.toList)
      catch
        case scala.util.control.NonFatal(e) =>
          Left(s"cannot read the node's result: ${Option(e.getMessage).getOrElse(e.toString)}")
      finally readers.foreach(r => scala.util.Try(r.close()))
    }

  private def quoteIdent(s: String): String = "\"" + s.replace("\"", "\"\"") + "\""

  // -------------------------------------------------------------------------------------------
  // Admin dialect: answered by the manager, rendered by a node
  // -------------------------------------------------------------------------------------------

  private def admin(s: QuackSession, f: Frame, prep: PrepareRequest): IO[Array[Byte]] =
    val cq = f.header.clientQueryId
    if AdminSqlParser.isUndrop(prep.sql) && s.txLink.get().isDefined then
      IO.pure(encodeError(ai.starlake.quack.edge.FlightSqlRouter.UndropInTransaction.reason))
    else admin0(s, f, prep, cq)

  private def admin0(
      s: QuackSession,
      f: Frame,
      prep: PrepareRequest,
      cq: Long
  ): IO[Array[Byte]] =
    s.bound.grants.currentIO
      .flatMap {
        case Left(fail) => grantsRefused(s, prep.sql, fail).map(Left(_))
        case Right(eff) =>
          router
            .execute(
              s.connectionId,
              s.bound.user,
              s.bound.poolKey,
              prep.sql,
              Some(eff),
              recordAs = None
            )
            .map(_.left.map(fail => encodeError(fail.reason)))
      }
      .flatMap {
        case Left(answer) => IO.pure(answer)
        case Right(qr)    =>
          IO.blocking {
            try readStrings(qr.rows)
            finally qr.close()
          }.flatMap { case (cols, rows) =>
            val rendered = renderValues(cols, rows)
            pickReadNode(s.bound.poolKey) match
              case None       => IO.pure(encodeError("no routable node to render the result"))
              case Some(node) => renderOn(s, node, prep, cq, rendered)
          }
      }

  /** Render an admin result (`rendered`, a VALUES query) on `node` under the client's PREPARE
    * `prep`, as the system principal, on a link of its own the node is held for. A node picked just
    * before its drain began refuses it: nothing was sent, the client may retry.
    */
  private[quack] def renderOn(
      s: QuackSession,
      node: RunningNode,
      prep: PrepareRequest,
      cq: Long,
      rendered: String
  ): IO[Array[Byte]] =
    router.tracker.tryHold(node.nodeId) match
      case None =>
        IO.pure(encodeError(s"${QuackHttpAdapter.draining(node.nodeId)}; retry"))
      case Some(hold) =>
        QuackNodeLink
          .open(
            transport,
            node,
            s.hello,
            cq,
            router.adapter.authorizer(node, ai.starlake.quack.edge.authz.NodePrincipal.System),
            hold,
            stillServes(node)
          )
          .flatMap {
            case Left(fail)       => IO.pure(encodeError(fail.message))
            case Right((link, _)) =>
              link
                .prepare(prep.copy(sql = rendered), cq)
                .flatMap {
                  case Left(fail)  => link.close().as(encodeError(fail.message))
                  case Right(resp) =>
                    if messageType(resp) != Type.PrepareResponse then link.close().as(resp)
                    else
                      // Same lifecycle as a relayed result: the link stays current while the
                      // node still has chunks to FETCH, and the sweeper, the next statement or
                      // the disconnect releases it.
                      val st = QuackStatement(
                        prep.resultUuid,
                        link,
                        node.nodeId,
                        StatementKind.Select,
                        cq,
                        () => link.close().unsafeRunSync(),
                        // The manager's own rendering, as the system principal.
                        excerptWithheld = false,
                        commit = new OwedCommit(stamped = false)
                      )
                      if QuackNodeLink.nativeNeedsMore(resp).contains(false) then
                        finishStatement(s, st, commit = false, stop = false).as(resp)
                      else IO { s.current.set(Some(st)); resp }
                }
          }

  private def pickReadNode(poolKey: PoolKey): Option[RunningNode] =
    router.supervisor.snapshot(poolKey).flatMap { snap =>
      Router.pick(snap, StatementKind.Select, None) match
        case RoutingDecision.Use(id) => snap.nodes.find(_.nodeId == id)
        case _                       => None
    }

  private def readStrings(
      reader: org.apache.arrow.vector.ipc.ArrowReader
  ): (List[String], List[List[Option[String]]]) =
    val root = reader.getVectorSchemaRoot
    val cols = scala.jdk.CollectionConverters
      .ListHasAsScala(root.getSchema.getFields)
      .asScala
      .map(_.getName)
      .toList
    val rows = scala.collection.mutable.ListBuffer.empty[List[Option[String]]]
    while reader.loadNextBatch() do
      val n = root.getRowCount
      var i = 0
      while i < n do
        rows += scala.jdk.CollectionConverters
          .ListHasAsScala(root.getFieldVectors)
          .asScala
          .map(v => Option(v.getObject(i)).map(_.toString))
          .toList
        i += 1
    (cols, rows.toList)

  private def renderValues(cols: List[String], rows: List[List[Option[String]]]): String =
    if rows.isEmpty then
      "SELECT " + cols
        .map(c => s"NULL::VARCHAR AS ${quoteIdent(c)}")
        .mkString(", ") + " WHERE false"
    else
      val values = rows
        .map(r =>
          "(" + r
            .map(_.map(SqlLiterals.duckdbLiteral).getOrElse("NULL::VARCHAR"))
            .mkString(", ") + ")"
        )
        .mkString(", ")
      s"SELECT * FROM (VALUES $values) AS t(${cols.map(quoteIdent).mkString(", ")})"

  // -------------------------------------------------------------------------------------------
  // Statement lifecycle
  // -------------------------------------------------------------------------------------------

  /** A node's answer to a policy holder's statement, which is the gateway's rewrite: an error goes
    * back without DuckDB's excerpt of the statement (`StatementExcerpt.strip`) and without the
    * offsets into it its extra info may carry (`StatementExcerpt.OffsetKeys`), every other byte as
    * the node sent it. An answer the manager cannot read is never relayed, since it may hold an
    * error the strip never saw: the holder gets a fixed text and the manager's log at ERROR, the
    * default level, gets the answer.
    */
  private def shownToHolder(resp: Array[Byte], st: QuackStatement): Array[Byte] =
    QuackWire.mapErrorMessage(
      resp,
      ai.starlake.quack.edge.policy.StatementExcerpt.strip,
      ai.starlake.quack.edge.policy.StatementExcerpt.OffsetKeys
    ) match
      case Right(out) => out
      case Left(why)  =>
        // One log line, whatever the answer holds: a line break in it cannot start a line of its own.
        val text = ai.starlake.quack.edge.FlightSqlRouter.oneLogLine(
          new String(resp.take(4096), java.nio.charset.StandardCharsets.UTF_8)
        )
        logger.error(
          s"unreadable node answer to a policy holder's statement on ${st.nodeId} " +
            s"(${why.getMessage}; ${resp.length} bytes, the first 4096 as text): $text"
        )
        encodeError(ai.starlake.quack.edge.policy.StatementExcerpt.Unreadable)

  /** An answer as the session's principal reads it: a node's error can name the managed bucket (an
    * httpfs error quotes the object's URL), and the front door relays a FETCH's or SEND_DATA's
    * answer as the node sent it, so an ERROR_RESPONSE's message names the display bucket instead
    * ([[ai.starlake.quack.ondemand.PoolSupervisor.managedBucketMask]]) for anyone but a superuser,
    * but for what the client's statement wrote itself (its echo), so a correct guess reads like a
    * wrong one. Every other byte stays; an error the manager cannot read is not relayed to such a
    * session.
    */
  private def shownToSession(s: QuackSession, resp: Array[Byte]): Array[Byte] =
    val mask = router.supervisor.managedBucketMask
    if mask.isNoop || messageType(resp) != Type.ErrorResponse ||
      s.bound.grants.rollbackOnly.user.isSuperuser
    then resp
    else
      QuackWire.mapErrorMessage(resp, mask.maskError(_, s.statementText.get()), Set.empty) match
        case Right(out) => out
        case Left(why)  =>
          logger.error(
            s"unreadable node error on quack session ${s.connectionId.take(8)}: ${why.getMessage}"
          )
          encodeError(QuackFrontDoor.UnreadableNodeError)

  /** What the client reads for an error that ended `st`'s answer, once the router recorded it
    * ([[Routed.failed]]): the node's refusal of a later statement of the request as a refused
    * PREPARE reads (GHSA-qqfh-fcq4-6fm9), else `relayed`; the first such error, when one came
    * before. Before the statement is finished, which ends its registration.
    */
  private def answerFailed(
      st: QuackStatement,
      error: QuackError,
      relayed: Array[Byte]
  ): Array[Byte] =
    firstFailure(st, st.failed(error).fold(relayed)(refused => encodeError(refused.reason)))

  /** `answer`, kept as what ended `st`'s answer, or the one that did before it. */
  private def firstFailure(st: QuackStatement, answer: Array[Byte]): Array[Byte] =
    st.failure.updateAndGet(_.orElse(Some(answer))).getOrElse(answer)

  /** What a FETCH or a SEND_DATA reads when the session has no statement: the error that ended the
    * last one, else `closed`.
    */
  private def failedOr(s: QuackSession, closed: String): Array[Byte] =
    s.lastFailure.get().getOrElse(encodeError(closed))

  private def errorOf(fail: LinkFailure): QuackError = fail match
    case LinkFailure.Permanent(m) => QuackError.Permanent(m)
    case lost                     => QuackError.Transient(lost.message)

  /** Commits `st` when it is a stamped write whose COMMIT is still owed. The client-facing error
    * when that failed, or when a stop came first.
    */
  private def commitPending(s: QuackSession, st: QuackStatement): IO[Option[String]] =
    IO.uncancelable { poll =>
      // Nothing is claimed for a COMMIT already called off, or a kill would read as too late.
      if st.commit.calledOff then
        IO.pure(
          Some(
            if st.stop.exists(_.failure.isDefined) then QuackFrontDoor.StoppedWriteMessage
            else QuackFrontDoor.CalledOffWriteMessage
          )
        )
      // The COMMIT is claimed from the stop first: a stop that lost leaves the statement registered.
      else if st.commit.notKept && st.stop.exists(!_.take()) then
        IO.pure(Some(QuackFrontDoor.StoppedWriteMessage))
      else if st.commit.take() then
        poll(st.link.runDiscard("COMMIT", st.clientQueryId))
          .map {
            case Left(fail) =>
              Some(st.failed(errorOf(fail)).fold(commitMessage(fail))(_.reason))
            case Right(()) =>
              st.commit.succeeded()
              None
          }
          .guarantee(IO(st.commit.ended()) *> closeFinished(s, st))
      else IO.pure(Option.when(st.commit.calledOff)(QuackFrontDoor.CalledOffWriteMessage))
    }

  /** Ends `st`, through `finish`, with the `error` that a FETCH or a SEND_DATA of it read: the
    * client reads `relayed`, or the router's own words for it. A COMMIT still owed is called off
    * first, so no other FETCH sends it. Once it was sent, the write is that COMMIT's: the FETCH
    * that carries it ends the statement, and this one only relays its error.
    */
  private def endWith(
      s: QuackSession,
      st: QuackStatement,
      error: QuackError,
      relayed: Array[Byte]
  )(finish: IO[Unit]): IO[Array[Byte]] = IO.defer {
    if !st.commit.tryDisarm() then IO.pure(relayed)
    else
      val answer = answerFailed(st, error, relayed)
      finish.as(answer)
  }

  /** The node's answer `sent` to `f`, a FETCH of the client's for `st`. A stamped write commits
    * once the node has nothing left to send, which its PREPARE or a terminal FETCH tells. A DuckDB
    * client that feeds a write its rows (SEND_DATA) gives neither: it reads the one row of the
    * result, the count, and asks for nothing after it, and its DISCONNECT would roll the rows back
    * with no error. So the manager reads that end itself (`st.end`) before the client gets the
    * count, and an end it cannot ask for is an error, never a count of rows that are not kept.
    */
  private def readEndOfFedWrite(
      st: QuackStatement,
      asked: FetchRequest,
      sent: Either[LinkFailure, Array[Byte]]
  ): IO[Either[LinkFailure, Array[Byte]]] =
    val countOfFedWrite = st.fedByClient.get() && st.commit.notKept &&
      sent.exists(resp => messageType(resp) == Type.FetchResponse && !isTerminalFetch(resp))
    if !countOfFedWrite then IO.pure(sent)
    else
      val next = FetchRequest(asked.uuid, asked.batchIndex + 1, asked.batchIndex)
      st.link.fetch(next, st.clientQueryId).map {
        case Right(next) if messageType(next) == Type.FetchResponse =>
          if isTerminalFetch(next) then st.end.set(Some(next))
          sent
        case failed => failed
      }

  /** What `f`, a FETCH of the client's, asks of `st`; else what answers one that asks nothing of
    * it: one that cannot be read, one that names another statement (`closed`: a late FETCH of the
    * one before, or a made-up uuid) or no batch. A node answers each with an error too, while the
    * statement runs on, so none goes to it and `st` stays as it is, within reach of a kill.
    */
  private def askedOf(
      st: QuackStatement,
      f: Frame,
      closed: => Array[Byte]
  ): Either[Array[Byte], FetchRequest] =
    decodeFetchRequest(f) match
      case Left(e) => Left(encodeError(s"malformed FETCH_REQUEST: ${e.message}"))
      case Right(asked) if asked.uuid != st.uuid  => Left(closed)
      case Right(asked) if asked.batchIndex == 0L =>
        Left(encodeError(QuackFrontDoor.NoBatchIndex))
      case Right(asked) => Right(asked)

  private def forwardToCurrent(s: QuackSession, f: Frame, onNone: => Array[Byte]): IO[Array[Byte]] =
    s.current.get() match
      case None                                              => IO.pure(onNone)
      case Some(st) if f.header.msgType == Type.FetchRequest =>
        askedOf(st, f, onNone) match
          case Left(refused)                     => IO.pure(refused)
          case Right(_) if st.stopped.isDefined  => answerStopped(s, st, f)
          case Right(_) if st.end.get().nonEmpty => IO.pure(st.end.get().getOrElse(onNone))
          case Right(asked)                      =>
            val sent = st.link.fetch(asked, f.header.clientQueryId)
            relayed(s, st, f)(sent.flatMap(readEndOfFedWrite(st, asked, _)))
      case Some(st) if st.stopped.isDefined                   => answerStopped(s, st, f)
      case Some(st) if f.header.msgType == Type.CancelRequest =>
        relayed(s, st, f)(st.link.forwardCancel(f))
      case Some(st) => relayed(s, st, f)(st.link.forward(f))

  /** What the client reads for `f`, whose answer by the node of `st` is `sent`. */
  private def relayed(s: QuackSession, st: QuackStatement, f: Frame)(
      sent: IO[Either[LinkFailure, Array[Byte]]]
  ): IO[Array[Byte]] =
    val isFetch = f.header.msgType == Type.FetchRequest
    sent.flatMap {
      // Stopped while the node answered the FETCH, which its cut link can have ended.
      case _ if isFetch && st.stopped.isDefined => answerStopped(s, st, f)
      case Left(fail) if isFetch && !s.txLink.get().exists(_._2 eq st.link) =>
        // The rest of the result is lost. Recorded, the statement is out of reach of a kill and
        // of its time limit, so it is stopped here. Not on a client transaction's link, where
        // that would abort the transaction: there it stays registered, within reach of both.
        endWith(s, st, errorOf(fail), encodeError(lostFetch(s, st, fail)))(
          finishStatement(s, st, commit = false, stop = true).void
        )
      case Left(fail) if isFetch && st.tx.batch && st.tx.mayCommit => loseBatch(s, st, fail)
      case Left(fail)   => IO.pure(encodeError(fail.message))
      case Right(resp0) =>
        val resp = if st.excerptWithheld then shownToHolder(resp0, st) else resp0
        if f.header.msgType == Type.DataRequest && messageType(resp) != Type.ErrorResponse then
          st.fedByClient.set(true)
        if isFetch && messageType(resp) == Type.FetchResponse &&
          (isTerminalFetch(resp) || st.end.get().nonEmpty)
        then
          // The client has the whole result. A pending stamping bracket commits now; the
          // link itself stays open for the drain grace (late fetches from the client's other
          // threads must still reach the node), the sweeper releases it.
          commitPending(s, st).flatMap {
            case Some(err) =>
              val answer = firstFailure(st, encodeError(err))
              finishStatement(s, st, commit = false, stop = false).as(answer)
            // Another FETCH of the client sent the COMMIT, and ends the statement with it.
            case None if st.commit.underWay => IO.pure(resp)
            case None                       =>
              // Served in full: its registration ends (no kill or time limit reaches a
              // statement that ran to its end), and its link stays for the drain grace.
              IO {
                st.drainedAt.compareAndSet(None, Some(Instant.now()))
                st.retire()
              } *> IO.whenA(st.tx.closes)(detachTx(s, st)).as(resp)
          }
        else if messageType(resp) == Type.ErrorResponse then
          val error = decodeErrorText(resp0).getOrElse("node error")
          // A FETCH's error ends the result: release our side too, the statement stopped on its
          // node first, as an error alone does not say that it is. A SEND_DATA is answered with
          // the statement's own error as well, read there for a refusal alone: a client can
          // cause any other (a stream id that names none) while its statement runs on, which
          // must stay within reach of a kill.
          if isFetch || FlightSqlRouter.readsAsRefusal(FlightSqlRouter.plainRefusal(error))
          then
            endWith(s, st, QuackError.Permanent(error), resp)(
              if isFetch && st.tx.opens && st.tx.batch then settleFailedOpen(s, st)
              else finishStatement(s, st, commit = false, stop = true).void
            )
          else IO.pure(resp)
        else IO.pure(resp)
    }

  /** A message for a statement a kill or a time limit stopped: nothing goes to the node. */
  private def answerStopped(s: QuackSession, st: QuackStatement, f: Frame): IO[Array[Byte]] =
    val answer = encodeError(st.stopped.getOrElse(QuackFrontDoor.TxKilledMessage))
    f.header.msgType match
      case Type.FetchRequest =>
        val first = firstFailure(st, answer)
        finishStatement(s, st, commit = false, stop = true).as(first)
      case Type.DataRequest => IO.pure(answer)
      case _                => IO.pure(encodeSuccess())

  /** Finish a statement exactly once: the deferred COMMIT when asked and pending, the router's
    * close-and-deregister, and the transaction link release after COMMIT / ROLLBACK. Returns the
    * client-facing error when the COMMIT failed.
    *
    * `stop`: have the node stop the statement first, if it may still produce. Once finished, a
    * statement is out of reach of a kill and of its time limit, so only one that is over goes
    * without: served in full, its COMMIT refused after that, or a stamped write to commit now. In a
    * client transaction too, where nothing else would end it on the node, and where the next
    * statement would abort a transaction whose statement still runs.
    */
  private def finishStatement(
      s: QuackSession,
      st: QuackStatement,
      commit: Boolean,
      stop: Boolean
  ): IO[Option[String]] = IO.uncancelable(_ => finishStatement0(s, st, commit, stop))

  /** [[finishStatement]], which runs it uncancelable: once retired, a statement is always closed,
    * so its link and the link's hold on the node are never left behind.
    */
  private def finishStatement0(
      s: QuackSession,
      st: QuackStatement,
      commit: Boolean,
      stop: Boolean
  ): IO[Option[String]] = IO.defer {
    // Read before the statement is retired: whether it still produces on its node.
    val producing = !st.finished.get() && st.drainedAt.get().isEmpty &&
      !st.stop.exists(_.isReleased)
    // A stopped statement is interrupted whatever `stop` says: its cancel handle may not have run.
    // A COMMIT already taken is never interrupted: the node would answer it cancelled though it may
    // keep the rows. One still owed is called off here, so no FETCH sends it after the interrupt.
    val interrupt = producing && (stop || st.stopped.isDefined) && st.commit.tryDisarm()
    if !st.finished.compareAndSet(false, true) then IO.pure(None)
    else
      // Before the statement goes, as whoever finds none reads it.
      if s.current.get().exists(_ eq st) then s.lastFailure.set(st.failure.get())
      // Clear only if this statement is still the current one (identity, not Option equality).
      s.current.updateAndGet(cur => if cur.exists(_ eq st) then None else cur)
      val commitIO: IO[Option[String]] = if commit then commitPending(s, st) else IO.pure(None)
      // A DISCONNECT alone does not stop a statement while a FETCH of it waits on the node, so a
      // statement that still produces is interrupted first (GHSA-5px6-7m8w-p99q).
      (IO.whenA(interrupt)(
        st.link.interrupt(ai.starlake.quack.edge.adapter.NodeInterrupt.Within)
      ) *>
        commitIO).flatMap(err => closeFinished(s, st).as(err))
  }

  /** Closes `st` once: when it is finished and no COMMIT of it runs. A COMMIT that a FETCH sent
    * ends on the statement's link and under its registration, so a client that moves on meanwhile
    * finishes the statement and leaves the close to that FETCH.
    */
  private def closeFinished(s: QuackSession, st: QuackStatement): IO[Unit] = IO.defer {
    if st.finished.get() && !st.commit.underWay && st.closed.compareAndSet(false, true) then
      // A COMMIT or ROLLBACK that leads the send ran before the PREPARE was answered; one that
      // follows other statements is known to have run only once the answer is read to its end.
      val ended = st.detached.get() ||
        (st.tx.closes && (st.tx.lastLeads || st.drainedAt.get().nonEmpty))
      IO.blocking(st.close()) *> IO.whenA(ended)(closeEnded(s, st))
    else IO.unit
  }

  private def finishCurrent(
      s: QuackSession,
      commit: Boolean,
      stop: Boolean
  ): IO[Option[String]] =
    s.current.get() match
      case Some(st) => finishStatement(s, st, commit, stop)
      case None     => IO.pure(None)

  /** The transaction of `st`, whose answer was read to its end, is over. Its link stays open for
    * the drain grace, as late fetches must still reach the node.
    */
  private def detachTx(s: QuackSession, st: QuackStatement): IO[Unit] = IO.defer {
    if s.current.get().exists(_ eq st) && s.txLink.get().exists(_._2 eq st.link) then
      st.detached.set(true)
      forgetTx(s, st.link).void
    else IO.unit
  }

  /** Closes the link of the transaction that `st` ended, once, whether the session still holds it
    * or a FETCH let go of it ([[detachTx]]), just now included.
    */
  private def closeEnded(s: QuackSession, st: QuackStatement): IO[Unit] =
    forgetTx(s, st.link).flatMap(held => IO.whenA(held || st.detached.get())(st.link.close()))

  private def releaseTx(s: QuackSession): IO[Unit] =
    s.txLink.getAndSet(None) match
      case Some((_, link)) => link.close()
      case None            => IO.unit

  /** What the client reads of a stamped write's failed COMMIT. One lost in transport went out after
    * its session handle, so the rows may be kept: a client told that it failed would load them
    * twice.
    */
  private def commitMessage(fail: LinkFailure): String = fail match
    case LinkFailure.Transient(cause) => FlightSqlRouter.outcomeUnknown(cause).reason
    case other if other.message.toLowerCase(Locale.ROOT).contains("conflict") =>
      "concurrent write conflict committing the transaction; retry the statement"
    case other => s"commit failed: ${other.message}"

  /** Forget the session on both tables: the front door's and the router's, which `executeWith`
    * opened under the same connection id on the first statement.
    */
  private def unbind(s: QuackSession): Unit =
    sessions.unbind(s.connectionId)
    router.sessions.close(s.connectionId)

  /** How many sessions talk to their nodes at once to be ended ([[locked]]). */
  private val ending =
    Semaphore.in[SyncIO, IO](QuackFrontDoor.MaxConcurrentEnds).unsafeRunSync()

  /** `work` on `s`'s node connections, once no statement holds the session's lock. */
  private def locked(s: QuackSession)(work: IO[?]): IO[Unit] =
    s.mutex.lock.surround(ending.permit.surround(work.void))

  /** End `s`: its statement interrupted and finished, its client transaction gone with its link. It
    * waits for the PREPARE that holds the session's lock, if any, and never for a COMMIT a FETCH
    * sent, which ends by itself.
    */
  private def end(s: QuackSession): IO[Unit] =
    locked(s)(
      finishCurrent(s, commit = false, stop = true) *> releaseTx(s)
    ) *>
      IO(unbind(s))

  /** `work` for `s` on a fiber of its own, waited for at most [[QuackFrontDoor.EndWait]]. Past that
    * the fiber goes on alone, so a session still busy (a write that runs, a node that does not
    * answer) holds back no other, and is ended as soon as it can be. While it goes on, another
    * `work` for `s` is left to a later pass.
    */
  private def apart(s: QuackSession)(work: IO[Unit]): IO[Unit] =
    IO.uncancelable { poll =>
      IO(s.releasing.compareAndSet(false, true)).flatMap {
        case false => IO.unit
        case true  =>
          work
            .handleError(e =>
              logger.warn(s"quack session ${s.connectionId.take(8)}: ending it failed", e)
            )
            .guarantee(IO(s.releasing.set(false)))
            .start
            .flatMap(f => poll(f.join.void.timeoutTo(QuackFrontDoor.EndWait, IO.unit)))
      }
    }

  /** End `s`, past its lease or its TTL. Past its lease the client is gone, so a read that still
    * runs is stopped first ([[QuackSession.left]]). Past its TTL alone the client may be there,
    * waiting for its statement: that one runs to its end, and the session ends after it.
    */
  private def expire(s: QuackSession, now: Instant): IO[Unit] =
    IO.whenA(s.leaseExpired(now))(s.left.complete(QuackFrontDoor.LeaseExpired).void) *>
      apart(s)(end(s))

  /** End every session past its lease or TTL ([[expire]]), and release every statement drained
    * longer ago than the grace period, each on a fiber of its own ([[apart]]). Run periodically by
    * the listener. Deferred so the session table is read when the IO runs, not when the listener
    * builds its tick.
    */
  def sweep(now: Instant): IO[Unit] = IO.defer {
    val (gone, live) = sessions.all.partition(_.expired(now))
    val drained      = live.flatMap(s => s.current.get().filter(drainedBy(now)).map(st => (s, st)))
    (gone.map(expire(_, now)) ++ drained.map { (s, st) =>
      apart(s)(locked(s)(finishStatement(s, st, commit = false, stop = false)))
    }).parSequence_
  }

  /** Whether `st` was read to its end longer before `now` than the drain grace. */
  private def drainedBy(now: Instant)(st: QuackStatement): Boolean =
    st.drainedAt.get().exists(t => !now.isBefore(t.plusSeconds(QuackFrontDoor.DrainGraceSec)))

  /** Manager shutdown: release every node connection. A lone read that runs is stopped; any other
    * statement is waited for, as it may commit, beside the other sessions' end. Deferred like
    * [[sweep]]: the listener holds this IO from boot, and it must see the sessions that exist when
    * it runs.
    */
  def closeAll(): IO[Unit] =
    IO.defer(
      sessions.all.parTraverse_(s =>
        s.left.complete(QuackFrontDoor.ManagerStopping) *> end(s).attempt
      )
    ) *> IO(scala.util.Try(allocator.close())).void

  def sessionCount: Int = sessions.size

object QuackFrontDoor:

  /** The fence's answer after a send that failed with its transaction open. Fixed: the node's own
    * error can quote the statement.
    */
  val TxAbortedMessage: String =
    "TransactionContext Error: Current transaction is aborted (please ROLLBACK)"

  /** What DuckDB's refusal of a COMMIT or a ROLLBACK outside a transaction holds. */
  private val NoTransaction = "no transaction is active"

  /** Whether `error`, the node's answer to a client's statement, is that refusal: by its type as
    * well, which comes first, as any other error may quote these words from the client's data.
    */
  private def saysNoTransaction(error: String): Boolean =
    error.startsWith("TransactionContext Error: ") && error.contains(NoTransaction)

  /** What the client reads of a send of several statements lost in transport (`cause`) when rows of
    * it may be kept, and that it must send a ROLLBACK first when the session is `fenced`.
    */
  private def batchOutcomeUnknown(cause: String, fenced: Boolean): String =
    FlightSqlRouter.outcomeUnknown(cause).reason + (if fenced then "; ROLLBACK to continue" else "")

  /** How a send of several statements failed, when that decides what becomes of the client's
    * transaction: answered with an error on a link of its own, which it left with a transaction
    * open or not (`OnNode`), or on the link of the client's transaction, where the client reads
    * `answer` and nothing is sent again (`OnLink`).
    */
  private enum BatchFailed:
    case OnNode(txOpen: Boolean)
    case OnLink(answer: String)

  /** The one Quack protocol version the front door speaks: DuckDB 2.0 clients only. */
  val ProtocolVersion: Long = 3L

  /** The answer to a client whose heartbeat lease lapsed, a node's own words for it. */
  val LeaseExpired: String = "Connection heartbeat lease expired"

  /** The answer to a read the manager's stop ended. */
  val ManagerStopping: String = "the manager is stopping; reconnect"

  /** How many sessions the front door ends at once: each sends its nodes a few short requests. */
  val MaxConcurrentEnds: Int = 32

  /** How long a sweep, or a client's message on an expired session, waits for a session to end. A
    * node has 2 s for the interrupt and 2 s for the DISCONNECT
    * ([[ai.starlake.quack.edge.adapter.NodeInterrupt.Within]]).
    */
  val EndWait: scala.concurrent.duration.FiniteDuration =
    scala.concurrent.duration.DurationInt(5).seconds

  /** What a session that is not a superuser's reads in place of a node error the manager cannot
    * read, which may name the managed bucket.
    */
  val UnreadableNodeError: String =
    "the node answered an error the manager cannot read: see its log"

  def clientVersionMessage(hello: QuackWire.ConnectionRequest): String =
    s"quack-on-demand requires a DuckDB 2.0 client (Quack protocol $ProtocolVersion); this " +
      s"client (${hello.clientDuckdbVersion}) speaks ${hello.minVersion}..${hello.maxVersion}"

  /** True when `sql` names one of DuckDB's catalog table functions (`duckdb_schemas()`,
    * `duckdb_tables()`, ...), whose `oid` columns are allocated per DuckDB process and therefore
    * differ from node to node. The DuckDB client's ATTACH-time (and post-DDL) catalog sync is two
    * such statements joined on those oids; routed to two different nodes they match nothing and the
    * attached catalog shows every schema but no table.
    *
    * Read from the shared [[ai.starlake.sql.SqlLexer]] tokens, so string literals and comments
    * never count, while a quoted name (`"duckdb_tables"()`), a qualified one
    * (`main.duckdb_tables()`), a comment before the parenthesis and the parenless table form DuckDB
    * also resolves to the function (`FROM duckdb_tables`) all do: any `duckdb_*` word or quoted
    * identifier that is the last segment of a name. A false positive (a column so named) costs only
    * node affinity.
    */
  def readsCatalog(sql: String): Boolean =
    if sql == null || sql.isEmpty then false
    else
      val view = ai.starlake.sql.SqlLexer.engineView(sql)
      val toks = ai.starlake.sql.SqlLexer.tokens(view).filterNot(_.isTrivia)
      def name(t: ai.starlake.sql.SqlLexer.Token): Option[String] =
        val text = view.substring(t.start, t.end)
        t.kind match
          case ai.starlake.sql.SqlLexer.Kind.Word                             => Some(text)
          case ai.starlake.sql.SqlLexer.Kind.Literal if text.startsWith("\"") =>
            Some(text.drop(1).stripSuffix("\"").replace("\"\"", "\""))
          case _ => None
      // The lexer reads a lone `.` as a Number token, so test the character, not the kind.
      def qualifies(i: Int): Boolean = toks.lift(i + 1).exists(n => view.charAt(n.start) == '.')
      toks.indices.exists { i =>
        name(toks(i)).exists(_.toLowerCase(Locale.ROOT).startsWith("duckdb_")) && !qualifies(i)
      }

  /** Answer to a statement inside a client transaction that the session's grants now refuse
    * (`reason`), and to every statement after it until ROLLBACK: the transaction was ended.
    */
  def grantsRefusedTxMessage(reason: String): String =
    s"transaction aborted: $reason; ROLLBACK to continue"

  /** Answer to a client's COMMIT that the session's grants now refuse (`reason`): it was never
    * sent, so nothing was committed, and the transaction's link was released. The release (a
    * DISCONNECT, on which the node rolls the transaction back) is best effort, so the answer does
    * not claim the rollback itself: a node that missed it ends the transaction with the connection.
    */
  def grantsRefusedCommitMessage(reason: String): String =
    s"$reason; the transaction was ended, nothing was committed"

  /** Answer to every statement a client sends inside a transaction an admin kill or a statement's
    * time limit tore down.
    */
  val TxKilledMessage: String =
    "transaction aborted: a statement was killed by an administrator or ran past its time " +
      "limit; ROLLBACK to continue"

  /** What the client reads of a stamped write that a kill or its time limit stopped before its
    * COMMIT.
    */
  val StoppedWriteMessage: String =
    "the statement was killed by an administrator or ran past its time limit: its rows were not kept"

  /** The same when the client ended it: another statement, a disconnect, or a FETCH that failed. */
  val CalledOffWriteMessage: String =
    "the statement was ended before its COMMIT: its rows were not kept"

  /** Answer to a statement that failed (`f`) on its client transaction's link, and to every
    * statement after it until ROLLBACK. When the node says the transaction is aborted (DuckDB 2.0
    * then refuses every statement but ROLLBACK and COMMIT, the handle's CALL included), its own
    * error, the one DuckDB would have answered the statement with; otherwise what failed, and the
    * way out. Any failure that is not a handle's is worded to hold for a statement lost in
    * transport and for a handle that could not be minted (no principal to vouch for) alike: in both
    * a statement could not run on the connection.
    *
    * `commit`: the statement is the client's COMMIT. Its session handle goes out first, so when
    * that failed (`HandleFailed`) the COMMIT was never sent: the answer is the aborted
    * transaction's, as above. Any other failure may have come after the COMMIT went out, and it may
    * have run before its answer was lost: the client is told the outcome is unknown, not that
    * nothing was committed, and not to ROLLBACK (its transaction is over either way). (A handle
    * that could not be minted sent nothing either, but it is a `Permanent` like any other and is
    * not told apart here; a front door session always has a principal, so it does not occur, and
    * unknown is the safe side to err on.)
    */
  def txEndedMessage(f: LinkFailure, commit: Boolean): String = f match
    case h: LinkFailure.HandleFailed
        if h.refused && h.detail.contains("Current transaction is aborted") =>
      h.detail
    case h: LinkFailure.HandleFailed =>
      s"transaction aborted: ${LinkFailure.handleCause(h.refused)} (${h.detail}); " +
        "ROLLBACK to continue"
    case other if commit =>
      s"the transaction's outcome is unknown: its node connection failed during COMMIT " +
        s"(${other.message}); check the data before retrying"
    case other =>
      s"transaction aborted: a statement could not run on the transaction's node connection " +
        s"(${other.message}); ROLLBACK to continue"

  /** Seconds a fully served statement keeps its node link for late fetches before the sweeper
    * releases it.
    */
  val DrainGraceSec: Long = 5L

  /** What a FETCH that names no batch is answered, as a node words it. */
  val NoBatchIndex = "FETCH_REQUEST is missing its batch index"
