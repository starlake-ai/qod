package ai.starlake.quack.edge

import ai.starlake.quack.model.PoolKey
import ai.starlake.quack.ondemand.auth.PatRecheck
import ai.starlake.quack.ondemand.rbac.EffectiveSet

import java.time.Instant
import java.util.concurrent.atomic.AtomicReference
import scala.collection.concurrent.TrieMap

/** Thread-safe map of `peerIdentity → Entry`, populated by the auth handler during Handshake and
  * read by the producer during `getStream`.
  *
  * Every authenticated entry carries the session's [[SessionGrants]]: the
  * [[ai.starlake.quack.ondemand.rbac.EffectiveSet]] the handshake resolved, resolved again on the
  * first statement after the tenant's policy version moved, so a statement reads no join against
  * qodstate_role_permission / qodstate_user_role until a grant changed. Superusers carry an empty
  * effective set, resolved again when the replica's policy generation moves (a demotion, a disable
  * or a delete of their row refuses them there); the node allows their statements without a
  * decision (`effectiveSet.user.isSuperuser` makes the minted principal a superuser).
  *
  * Sessions carry an `expiresAt`. Once past, every accessor pretends the entry doesn't exist and
  * the auth handler falls through to a full handshake -- which re-validates the original
  * Basic/Bearer credentials against the configured providers. This bounds the "revoked JWT still
  * works" window to `sessionTtlSec`.
  */
object ConnectionContext:

  /** Snapshot of a bound session. Immutable so the router can pass it around freely without TrieMap
    * re-lookups.
    */
  final case class Entry(
      poolKey: PoolKey,
      connectionId: String,
      user: String,
      grants: Option[SessionGrants],
      expiresAt: Instant,
      /** The personal access token the session was opened with, if any: the session re-reads it
        * through this lease before a statement ([[statementEntry]]).
        */
      patLease: Option[PatLease],
      /** The workload mapping the session was opened through, if any. */
      workloadMappingId: Option[String],
      /** The client opened the session with `schema-probe=false`: a read's schema is left to its
        * stream, and only a GetSchema call runs a probe for it.
        */
      skipSchemaProbe: Boolean
  ):
    /** The personal access token the session was opened with, if any. */
    def patId: Option[String] = patLease.map(_.patId)

    /** When the session ends: its handshake bound, or for a token session the deadline its last
      * read of the token left (never later than the handshake bound).
      */
    def deadline: Instant = patLease.fold(expiresAt)(_.deadline)

    def expired(now: Instant = Instant.now()): Boolean = !now.isBefore(deadline)

    /** Whether a claimed admin statement (CREATE USER, GRANT, ...) may run as the SQL admin
      * dialect: only on a password or session handshake. A token's or a workload's session sends it
      * to the node like any statement.
      */
    def adminDialect: Boolean = patId.isEmpty && workloadMappingId.isEmpty

    /** The effective set the session's next statement runs under ([[SessionGrants.current]]); None
      * when no handshake state is attached. Left: the session's grants now refuse it, or could not
      * be resolved again. May block on the control plane.
      */
    def effectiveSet(): Either[RouterFailure, Option[EffectiveSet]] =
      grants match
        case None    => Right(None)
        case Some(g) => g.current().map(Some(_))

  private val byPeer = TrieMap.empty[String, Entry]

  /** Called with the connection id of every entry this table drops, however it is dropped (lazy
    * expiry on access, [[evictExpired]], [[unbind]]). The Flight edge installs the router's session
    * close here, so the router's per-connection state does not outlive the handshake.
    */
  private val evictHook = new AtomicReference[String => Unit](_ => ())

  def onEvict(f: String => Unit): Unit = evictHook.set(f)

  private def drop(peer: String): Unit =
    byPeer.remove(peer).foreach(e => evictHook.get()(e.connectionId))

  /** Default 1 hour. Overridable via `EdgeConfig.sessionTtlSec` at the binding site -- kept here as
    * a fallback for tests that build entries directly.
    */
  private val DefaultTtlSec: Long = 3600

  /** The token a session is opened with, and how to read it again (`PatStore.recheck`). */
  final case class BoundPat(
      id: String,
      read: String => PatRecheck,
      clock: () => Instant = () => Instant.now()
  )

  /** `grants` is required: the FlightSQL handshake binds the [[SessionGrants]] it resolved, which
    * follow the tenant's policy version; None binds a session without handshake state, whose
    * statements bind no principal, so no session handle is minted and no node runs them.
    * `workloadMappingId` is required too: a caller that forgot it would bind a workload's session
    * that the SQL admin dialect accepts ([[Entry.adminDialect]]). `pat` is required for the same
    * reason, and because a token session bound without it would never read its token again: it
    * names the personal access token the session was opened with: the session carries a
    * [[PatLease]] over it, whose first read is the handshake's own, and [[statementEntry]] reads
    * the token again before a statement at most every
    * [[ai.starlake.quack.ondemand.auth.PatLifetime.RecheckSec]] seconds, so the session ends when
    * its token stops (revoked, past its effective expiry, a lowered maximum).
    */
  def bind(
      peer: String,
      key: PoolKey,
      connectionId: String,
      user: String,
      grants: Option[SessionGrants],
      ttlSec: Long = DefaultTtlSec,
      pat: Option[BoundPat],
      notAfter: Option[Instant] = None,
      workloadMappingId: Option[String],
      skipSchemaProbe: Boolean = false
  ): Unit =
    val ttlEnd = Instant.now().plusSeconds(ttlSec)
    val exp    = notAfter.filter(_.isBefore(ttlEnd)).getOrElse(ttlEnd)
    // The handshake read the token (verify): it counts as the lease's first read.
    val lease = pat.map(p => new PatLease(p.id, p.read, exp, p.clock(), p.clock))
    byPeer.put(
      peer,
      Entry(key, connectionId, user, grants, exp, lease, workloadMappingId, skipSchemaProbe)
    ); ()

  /** Return the entry if present AND not expired. Expired entries are evicted lazily on access so a
    * long-idle peerId doesn't accumulate.
    */
  def entry(peer: String): Option[Entry] =
    byPeer.get(peer).filter { e =>
      if e.expired() then { drop(peer); false }
      else true
    }

  /** The session bound to `peer`, for a statement: [[entry]], and for a session opened with a
    * personal access token its lease's [[PatLease.check]]. Right(None): no session, or its token is
    * revoked or past its effective expiry, in which case the session is dropped, so the statement
    * is refused like an expired session's. Left(Unavailable): the token could not be read; the
    * statement is retryable and the session stays.
    */
  def statementEntry(peer: String): Either[RouterFailure, Option[Entry]] =
    entry(peer) match
      case None    => Right(None)
      case Some(e) =>
        e.patLease.map(_.check()) match
          case None | Some(PatRecheck.Live(_)) => Right(Some(e))
          case Some(PatRecheck.Stopped)        =>
            drop(peer)
            Right(None)
          case Some(PatRecheck.Unavailable) =>
            Left(
              RouterFailure.Unavailable(
                "cannot check this session's personal access token right now; retry"
              )
            )

  /** Drop every expired entry now, whether or not its peer ever comes back. Returns how many were
    * dropped. Run periodically by the Flight edge, since a client that simply went away never
    * triggers the lazy eviction in [[entry]].
    */
  def evictExpired(now: Instant = Instant.now()): Int =
    val gone = byPeer.iterator.collect { case (peer, e) if e.expired(now) => peer }.toList
    gone.foreach(drop)
    gone.size

  /** Drop every session opened with one of `patIds` (a revoked token): its next call has to
    * authenticate again, and is refused. Returns how many were dropped.
    */
  def dropByPats(patIds: Set[String]): Int =
    val gone = byPeer.iterator.collect {
      case (peer, e) if e.patId.exists(patIds.contains) => peer
    }.toList
    gone.foreach(drop)
    gone.size

  def poolFor(peer: String): Option[PoolKey]        = entry(peer).map(_.poolKey)
  def connectionIdFor(peer: String): Option[String] = entry(peer).map(_.connectionId)
  def userFor(peer: String): Option[String]         = entry(peer).map(_.user)

  def unbind(peer: String): Unit = drop(peer)

  /** Test-only reset to drop every entry. Production never calls this -- session lifecycle is
    * governed by the per-entry TTL.
    */
  def clear(): Unit = byPeer.clear()
