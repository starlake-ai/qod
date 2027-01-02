package ai.starlake.quack.edge

import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.AtomicReference
import scala.collection.concurrent.TrieMap

/** One currently-executing statement, as shown to administrators. */
final case class ActiveStatement(
    id: String,
    user: String,
    tenant: String,
    pool: String,
    nodeId: String,
    sql: String,
    startedAt: Instant,
    /** The acting personal-access-token id, when the statement was issued with a PAT bearer. `None`
      * for session-authenticated callers. This is what lets a token revocation find and kill the
      * statements it authorized -- see killByPats.
      */
    patId: Option[String] = None,
    /** False for a statement kept out of [[ActiveStatementRegistry.list]] (a schema probe): it is
      * killed, expired and revoked like any other, and its end is not recorded in history.
      */
    listed: Boolean = true,
    /** The pool's tenant-db (`PoolKey.tenantDb`), which the stored history keeps with a stop. */
    tenantDb: Option[String] = None
)

/** Per-replica registry of currently-executing statements.
  *
  * In-memory by design: entries matter only while a statement runs, and the statement-history ring
  * buffer is already per-replica under HA. Kill reaches the owning replica via the qod_kill NOTIFY
  * channel, not via shared state. The cancel handle is the statement's current phase's: while it is
  * decided or run by the engine it ends that phase, while its node call is in flight it has the
  * node interrupt the statement (a CANCEL_REQUEST), and once the node answered it closes the
  * stream, the node interrupting a statement still running (GHSA-5px6-7m8w-p99q).
  *
  * A stop has two halves. The fence runs inside [[kill]] and [[takeOverdue]], before they return,
  * and never blocks: it marks the answer stopped and disarms a stamped write's COMMIT. The cancel
  * handle talks to the node and may run later. A fence that answers false (the COMMIT was already
  * taken) leaves the statement registered: it is neither killed nor timed out. A `guard` given to
  * [[register]] is a fence that stays whatever handle is attached later.
  *
  * An entry may hold its statement's deadline: [[takeOverdue]] (a sweep `Main` runs every second)
  * removes the entries past theirs and hands their handles to the sweep, which runs each as
  * [[kill]] does, and remembers that they timed out ([[timedOut]]) so the router answers a timeout
  * rather than a kill.
  */
final class ActiveStatementRegistry(sqlPreviewChars: Int = 500):

  private final case class Handle(
      fence: () => Boolean,
      cancel: () => Unit,
      committed: () => Boolean = () => false
  )

  private final case class Entry(
      info: ActiveStatement,
      handle: AtomicReference[Handle],
      guard: () => Boolean,
      deadline: Option[Instant]
  )

  private val entries = TrieMap.empty[String, Entry]

  /** The entries [[expire]] removed, by id, with when: read by [[timedOut]], dropped by
    * [[deregister]] or, for a statement that never deregisters, by the sweep after
    * [[ActiveStatementRegistry.TimedOutRetention]].
    */
  private val expired = TrieMap.empty[String, Instant]

  /** Register a statement about to be sent to a node; returns its minted id. `deadline` is when
    * [[expire]] kills it, none for a statement with no limit. An entry not `listed` (a schema
    * probe, a preview read) stays out of [[list]] but is killed, expired and revoked like any
    * other. `guard`, handed the statement's id, runs before every stop's own fence, must not block
    * either, and answers false to leave the statement registered.
    */
  def register(
      user: String,
      tenant: String,
      pool: String,
      nodeId: String,
      sql: String,
      patId: Option[String] = None,
      now: Instant = Instant.now(),
      deadline: Option[Instant] = None,
      listed: Boolean = true,
      tenantDb: Option[String] = None,
      guard: String => Boolean = _ => true
  ): String =
    val id      = UUID.randomUUID().toString
    val preview = if sql.length <= sqlPreviewChars then sql else sql.take(sqlPreviewChars) + "…"
    val info    =
      ActiveStatement(id, user, tenant, pool, nodeId, preview, now, patId, listed, tenantDb)
    val handle = Handle(() => true, () => ())
    entries.put(id, Entry(info, new AtomicReference(handle), () => guard(id), deadline))
    id

  /** Swap in the real cancel handle once the node starts streaming, with its `fence`, which must
    * not block, and `committed`, true once the statement's COMMIT succeeded.
    */
  def attachCancel(
      id: String,
      cancel: () => Unit,
      fence: () => Boolean = () => true,
      committed: () => Boolean = () => false
  ): Unit =
    // Locked on the entry, as `take` is: a stop never fences the old handle while the statement
    // goes on under the new one.
    entries.get(id).foreach(e => e.synchronized(e.handle.set(Handle(fence, cancel, committed))))

  /** Fences `id` and removes it, with its cancel handle; None when it is gone or its guard or fence
    * says to leave it.
    */
  private def take(id: String): Option[(ActiveStatement, () => Unit)] =
    entries.get(id).flatMap { e =>
      e.synchronized {
        val handle = e.handle.get()
        if entries.contains(id) && e.guard() && handle.fence() then
          entries.remove(id)
          Some((e.info, handle.cancel))
        else None
      }
    }

  /** Removes `id`. Locked on the entry, as [[take]] is: a statement its fence stopped is always
    * returned by the stop, even when the client that saw the stop ends it at the same moment.
    */
  private def remove(id: String): Option[ActiveStatement] =
    entries.get(id).flatMap(e => e.synchronized(entries.remove(id))).map(_.info)

  def deregister(id: String): Unit =
    remove(id)
    expired.remove(id)
    ()

  /** True while `id` is registered: neither killed nor deregistered. */
  def isRegistered(id: String): Boolean = entries.contains(id)

  /** Asked of a statement [[kill]] left registered, whose COMMIT was therefore taken: true while
    * that COMMIT has not succeeded. Never waits for it.
    */
  def isCommitting(id: String): Boolean = entries.get(id).exists(e => !e.handle.get().committed())

  /** Removes `id` for a client that left before its answer's end, and returns it to be recorded.
    * None when a kill, its deadline or its own end removed it first.
    */
  def leave(id: String): Option[ActiveStatement] = remove(id)

  def list(): List[ActiveStatement] =
    entries.values.map(_.info).filter(_.listed).toList.sortBy(_.startedAt).reverse

  /** Best-effort kill: fence the statement, drop the entry, invoke the cancel handle, return it.
    * None, and nothing done, when it is gone or its COMMIT was already taken. Handle exceptions are
    * swallowed; teardown may race natural completion. `runStop` runs the handle, which can wait for
    * the node: by default here, before this returns.
    */
  def kill(
      id: String,
      runStop: (() => Unit) => Unit = ActiveStatementRegistry.quietly
  ): Option[ActiveStatement] =
    take(id).map { (info, stop) =>
      runStop(stop)
      info
    }

  /** Kill every live statement issued with one of `patIds`: same remove-then-cancel best-effort
    * semantics as [[kill]], applied to the whole match set. Statements with no patId (session
    * callers) never match. Returns the killed entries so the caller can record them.
    */
  def killByPats(
      patIds: Set[String],
      runStop: (() => Unit) => Unit = ActiveStatementRegistry.quietly
  ): List[ActiveStatement] =
    entries.values.toList
      .filter(_.info.patId.exists(patIds.contains))
      .flatMap(e => kill(e.info.id, runStop))

  /** Kill every entry whose deadline is at or before `now`, as [[kill]] does, recording each as
    * timed out ([[timedOut]]); returns them. Every entry is recorded and removed before any handle
    * runs, and the handles then run one after the other: the sweep runs them each on its own
    * ([[takeOverdue]]).
    */
  def expire(now: Instant = Instant.now()): List[ActiveStatement] =
    takeOverdue(now).map { (info, stop) =>
      ActiveStatementRegistry.quietly(stop)
      info
    }

  /** Every entry whose deadline is at or before `now`, fenced, recorded as timed out ([[timedOut]])
    * and removed, with its cancel handle, which it does not run: the caller runs each, so that one
    * handle that blocks (a node that does not answer its interrupt) delays no other statement's
    * stop. Also forgets timed-out records older than [[ActiveStatementRegistry.TimedOutRetention]].
    */
  def takeOverdue(now: Instant = Instant.now()): List[(ActiveStatement, () => Unit)] =
    val forgetBefore = now.minus(ActiveStatementRegistry.TimedOutRetention)
    expired.filterInPlace((_, at) => !at.isBefore(forgetBefore))
    entries.values.toList
      .filter(_.deadline.exists(d => !d.isAfter(now)))
      .flatMap(e => takeExpired(e.info.id, now))

  /** Expires `id` at once, as [[expire]] does, when its deadline is at or before `now`; true when
    * it did. The router asks it right before it sends a statement: nothing is sent once the
    * statement's deadline passed, whenever the sweep comes.
    */
  def expireIfOverdue(id: String, now: Instant = Instant.now()): Boolean =
    entries.get(id).exists(_.deadline.exists(d => !d.isAfter(now))) &&
      takeExpired(id, now).map((_, stop) => ActiveStatementRegistry.quietly(stop)).isDefined

  /** Removes `id` as timed out, with its cancel handle. The record goes first, so the statement
    * reads "timed out" as soon as it can see it is no longer registered, and stays when a second
    * expiry of the same entry finds it gone (the sweep and the router's check before a send can
    * meet): [[deregister]] or the retention drops it, never that second expiry, which would make
    * the timed-out statement read as killed. An entry a kill or the statement's own end removed
    * before is not recorded.
    */
  private def takeExpired(id: String, now: Instant): Option[(ActiveStatement, () => Unit)] =
    if !entries.contains(id) then None
    else
      expired.put(id, now)
      val taken = take(id)
      // Left by its fence: still registered, so not timed out.
      if taken.isEmpty && entries.contains(id) then expired.remove(id)
      taken

  /** True when [[expire]] removed `id` and nothing deregistered it since. */
  def timedOut(id: String): Boolean = expired.contains(id)

object ActiveStatementRegistry:

  /** How long a timed-out record outlives its entry when the statement never deregisters it. */
  val TimedOutRetention: java.time.Duration = java.time.Duration.ofHours(1)

  /** Runs a cancel handle; its exceptions are swallowed, as teardown may race completion. */
  def quietly(stop: () => Unit): Unit =
    try stop()
    catch case _: Throwable => ()
